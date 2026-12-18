"""Subprocess JSON-RPC helper executed inside colab-bridge's Python runtime.

Works identically with sibling `tools/colab-bridge` or portable `vendor/colab-bridge`
without coupling desktop UI dependencies to google-colab-cli.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict


def _setup_sys_path() -> Path:
    src_override = (os.environ.get("COLAB_BRIDGE_SRC") or "").strip()
    bridge_home = Path(os.environ.get("COLAB_BRIDGE_HOME", "")).resolve()
    src_dir = Path(src_override).resolve() if src_override else (bridge_home / "src")
    if not src_dir.is_dir():
        raise FileNotFoundError(f"colab-bridge src directory not found: {src_dir}")
    if str(src_dir) not in sys.path:
        sys.path.insert(0, str(src_dir))
    return bridge_home


def _patch_bridge_storage_retries(storage_mod: Any) -> None:
    """Retry transient Windows WinError 5/32 locks in colab-bridge's atomic_write_bytes."""
    orig: Callable[[Path, bytes], None] | None = getattr(storage_mod, "atomic_write_bytes", None)
    if orig is None or getattr(orig, "_studio_win_retry_patched", False):
        return

    def _retrying_atomic_write_bytes(path: Path, payload: bytes) -> None:
        delay = 0.04
        for attempt in range(8):
            try:
                orig(path, payload)
                return
            except PermissionError:
                if attempt >= 7:
                    raise
                time.sleep(delay)
                delay = min(0.5, delay * 1.5)

    setattr(_retrying_atomic_write_bytes, "_studio_win_retry_patched", True)
    storage_mod.atomic_write_bytes = _retrying_atomic_write_bytes


def _parse_env_ws_proxy() -> Dict[str, Any]:
    raw = (
        os.environ.get("HTTPS_PROXY")
        or os.environ.get("https_proxy")
        or os.environ.get("HTTP_PROXY")
        or os.environ.get("http_proxy")
        or ""
    ).strip()
    if not raw:
        return {}
    from urllib.parse import unquote, urlparse

    url_s = raw if "://" in raw else f"http://{raw}"
    parsed = urlparse(url_s)
    if not parsed.hostname or not parsed.port:
        return {}
    scheme = (parsed.scheme or "http").lower()
    if scheme in {"http", "https"}:
        ptype = "http"
    elif scheme in {"socks5h", "socks5", "socks4", "socks4a"}:
        ptype = scheme
    else:
        ptype = "http"
    opts: Dict[str, Any] = {
        "http_proxy_host": parsed.hostname,
        "http_proxy_port": int(parsed.port),
        "proxy_type": ptype,
    }
    if parsed.username is not None:
        opts["http_proxy_auth"] = (unquote(parsed.username), unquote(parsed.password or ""))
    no_raw = (os.environ.get("NO_PROXY") or os.environ.get("no_proxy") or "").strip()
    if no_raw:
        no_list = [item.strip() for item in no_raw.split(",") if item.strip()]
        if no_list:
            opts["http_no_proxy"] = no_list
    return opts


def _patch_websocket_env_proxy(ws_mod: Any = None) -> bool:
    proxy_opts = _parse_env_ws_proxy()
    if not proxy_opts:
        return False
    if ws_mod is None:
        try:
            import websocket as ws_mod  # type: ignore[no-redef]
        except Exception:
            return False

    def _inject(kwargs: Dict[str, Any]) -> Dict[str, Any]:
        if kwargs.get("http_proxy_host"):
            return kwargs
        merged = dict(kwargs)
        for k, v in proxy_opts.items():
            merged.setdefault(k, v)
        return merged

    ws_app = getattr(ws_mod, "WebSocketApp", None)
    orig_rf = getattr(ws_app, "run_forever", None) if ws_app is not None else None
    if callable(orig_rf) and not getattr(orig_rf, "_studio_ws_proxy_patched", False):
        def _patched_run_forever(self_app: Any, *args: Any, **kwargs: Any) -> Any:
            return orig_rf(self_app, *args, **_inject(kwargs))
        setattr(_patched_run_forever, "_studio_ws_proxy_patched", True)
        ws_app.run_forever = _patched_run_forever

    ws_cls = getattr(ws_mod, "WebSocket", None)
    orig_conn = getattr(ws_cls, "connect", None) if ws_cls is not None else None
    if callable(orig_conn) and not getattr(orig_conn, "_studio_ws_proxy_patched", False):
        def _patched_connect(self_ws: Any, url: str, **options: Any) -> Any:
            return orig_conn(self_ws, url, **_inject(options))
        setattr(_patched_connect, "_studio_ws_proxy_patched", True)
        ws_cls.connect = _patched_connect

    orig_create = getattr(ws_mod, "create_connection", None)
    if callable(orig_create) and not getattr(orig_create, "_studio_ws_proxy_patched", False):
        def _patched_create_connection(url: str, *args: Any, **options: Any) -> Any:
            return orig_create(url, *args, **_inject(options))
        setattr(_patched_create_connection, "_studio_ws_proxy_patched", True)
        ws_mod.create_connection = _patched_create_connection

    return True


def _build_local_service(bridge_home: Path) -> Any:
    _patch_websocket_env_proxy()
    import storage as _bridge_storage
    _patch_bridge_storage_retries(_bridge_storage)

    from auth_manager import AuthManager
    from colab_service import ColabService
    from router import AccountRouter
    from storage import BridgePaths, StateRepository, TokenStore, load_config, setup_logging

    paths = BridgePaths(home=bridge_home)
    paths.ensure_dirs()
    setup_logging(paths.logs_dir, log_to_stderr=False)
    config = load_config(paths)
    repo = StateRepository(paths)
    token_store = TokenStore(paths.tokens_dir)
    auth_manager = AuthManager(paths, repo, token_store, config)
    router = AccountRouter()
    return ColabService(paths, repo, token_store, config, auth_manager, router)


def _dispatch_with_service(svc: Any, action: str, params: Dict[str, Any]) -> Any:
    if action == "__ping__":
        return {"ok": True, "pid": os.getpid()}

    if action in {"create_runtime", "exec_code", "exec_file"}:
        os.environ["COLAB_CLI_ASSIGN_RETRIES"] = str(int(params.get("assign_retries", 1)))
        os.environ.setdefault("COLAB_CLI_RETRY_BACKOFF", "5")

    if action == "get_access_token":
        acc_name = str(params.get("account") or "").strip()
        if not acc_name:
            raise ValueError("get_access_token requires account")
        creds = svc.auth_manager.get_credentials(acc_name)
        tok = str(getattr(creds, "token", "") or "").strip()
        if not tok:
            raise RuntimeError(f"账号 {acc_name} 缺少有效 Google OAuth 令牌")
        expiry_obj = getattr(creds, "expiry", None)
        expiry_iso = expiry_obj.isoformat() if hasattr(expiry_obj, "isoformat") else ""
        return {"ok": True, "account": acc_name, "token": tok, "expiry": expiry_iso}

    if action == "list_accounts":
        return svc.list_accounts(refresh_usage=bool(params.get("refresh_usage", False)))

    if action == "list_runtimes":
        return svc.sync_and_list_runtimes(
            account=params.get("account") or None,
            sync_remote=bool(params.get("sync_remote", True)),
        )

    if action == "adopt_runtime":
        import uuid as _uuid
        from colab_service import _accelerator_to_str, _shape_value_to_label, _variant_to_str
        from models import SessionRecord, utc_now_iso

        acct = str(params.get("account") or "").strip()
        sess_name = str(params.get("session_name") or f"colab-adopt-{_uuid.uuid4().hex[:6]}").strip()
        target_gpu = str(params.get("gpu") or "T4").strip().upper()
        if not acct:
            return {"ok": True, "adopted": False}

        client = svc._client_factory(acct)
        assignments = client.list_assignments()
        local_sessions = svc.repo.list_sessions(acct)
        by_ep = {s.endpoint: s for s in local_sessions}

        for remote in assignments:
            acc_val = _accelerator_to_str(remote.accelerator)
            hw = "CPU" if acc_val == "NONE" else acc_val.upper()
            if target_gpu and target_gpu not in hw and hw != "GPU":
                continue
            proxy = remote.runtime_proxy_info
            exp_at = proxy.expires_at().isoformat() if hasattr(proxy, "expires_at") else None
            if remote.endpoint in by_ep:
                existing = by_ep[remote.endpoint]
                existing.url = proxy.url
                existing.token = proxy.token
                existing.token_expires_at = exp_at
                svc.repo.upsert_session(existing)
                return {
                    "ok": True,
                    "adopted": True,
                    "account": acct,
                    "session_name": existing.session_name,
                    "endpoint": existing.endpoint,
                    "hardware": hw,
                }
            chosen = sess_name
            if svc.repo.get_session(acct, chosen) is not None:
                chosen = f"{sess_name}-{_uuid.uuid4().hex[:4]}"
            now_iso = utc_now_iso()
            rec = SessionRecord(
                account=acct,
                session_name=chosen,
                endpoint=remote.endpoint,
                notebook_hash=str(_uuid.uuid4()),
                url=proxy.url,
                token=proxy.token,
                token_expires_at=exp_at,
                accelerator=acc_val,
                variant=_variant_to_str(remote.variant),
                machine_shape=_shape_value_to_label(getattr(remote, "machine_shape", 0)),
                created_at=now_iso,
                last_used_at=now_iso,
            )
            svc.repo.upsert_session(rec)
            return {
                "ok": True,
                "adopted": True,
                "account": acct,
                "session_name": rec.session_name,
                "endpoint": rec.endpoint,
                "hardware": hw,
            }
        return {"ok": True, "adopted": False}

    if action == "create_runtime":
        return svc.create_runtime(
            account=params.get("account") or None,
            session_name=params.get("session_name") or None,
            gpu=params.get("gpu") or None,
            tpu=params.get("tpu") or None,
            high_mem=bool(params.get("high_mem", False)),
            fallback_gpus=params.get("fallback_gpus") or None,
        )

    if action == "stop_runtime":
        return svc.stop_runtime(
            account=params.get("account") or None,
            session_name=params.get("session_name") or None,
            stop_all_for_account=bool(params.get("stop_all_for_account", False)),
        )

    if action == "remove_account":
        acct = str(params.get("account") or "").strip()
        if not acct:
            raise ValueError("remove_account requires account")
        return svc.auth_manager.remove_account(acct)

    if action == "upload_file":
        return svc.upload_file(
            local_path=str(params["local_path"]),
            remote_path=str(params["remote_path"]),
            account=str(params["account"]),
            session_name=params.get("session_name") or None,
        )

    if action == "download_file":
        return svc.download_file(
            remote_path=str(params["remote_path"]),
            local_path=str(params["local_path"]),
            account=params.get("account") or None,
            session_name=params.get("session_name") or None,
        )

    if action == "exec_code":
        return svc.exec_code(
            code=str(params["code"]),
            account=params.get("account") or None,
            session_name=params.get("session_name") or None,
            gpu=params.get("gpu") or None,
            high_mem=bool(params.get("high_mem", False)),
            auto_create=bool(params.get("auto_create", True)),
            timeout_sec=float(params.get("timeout_sec", 120.0)),
            env=params.get("env") or None,
            save_images=False,
        )

    if action == "exec_file":
        return svc.exec_file(
            local_path=str(params["local_path"]),
            account=params.get("account") or None,
            session_name=params.get("session_name") or None,
            gpu=params.get("gpu") or None,
            high_mem=bool(params.get("high_mem", False)),
            auto_create=bool(params.get("auto_create", True)),
            timeout_sec=float(params.get("timeout_sec", 180.0)),
            env=params.get("env") or None,
            save_images=False,
        )

    if action == "login_start":
        return svc.auth_manager.start_login(
            account_hint=params.get("account_hint") or None,
            label=params.get("label") or None,
            open_browser=bool(params.get("open_browser", True)),
        )

    if action == "login_finish":
        return svc.auth_manager.finish_login(
            flow_id=str(params["flow_id"]),
            code=str(params["code"]),
            account=params.get("account") or None,
            label=params.get("label") or None,
        )

    if action == "probe_account_eligibility":
        from pydantic import BaseModel, ConfigDict

        class _RawCcu(BaseModel):
            model_config = ConfigDict(extra="allow")

        acct_name = str(params.get("account") or "").strip()
        gpu_want = str(params.get("gpu") or "T4").strip().upper() or "T4"
        if not acct_name:
            raise ValueError("probe_account_eligibility requires account")
        cli = svc._client_factory(acct_name)
        raw_obj = cli._issue_request(f"{cli.colab_domain}/tun/m/ccu-info", schema=_RawCcu)
        raw_d = raw_obj.model_dump() if hasattr(raw_obj, "model_dump") else {}
        elig_gpus = [str(g).upper() for g in (raw_d.get("eligibleGpus") or [])]
        inelig_gpus = [str(g).upper() for g in (raw_d.get("ineligibleGpus") or [])]
        assign_cnt = int(raw_d.get("assignmentsCount") or 0)
        bal = float(raw_d.get("currentBalance") or 0.0)
        return {
            "ok": True,
            "account": acct_name,
            "gpu": gpu_want,
            "eligible_gpus": elig_gpus,
            "ineligible_gpus": inelig_gpus,
            "gpu_eligible": (gpu_want in elig_gpus) if (elig_gpus or inelig_gpus) else True,
            "assignments_count": assign_cnt,
            "ccu_balance": bal,
        }

    raise ValueError(f"Unsupported bridge RPC action: {action!r}")


def _dispatch(action: str, params: Dict[str, Any]) -> Any:
    bridge_home = _setup_sys_path()
    svc = _build_local_service(bridge_home)
    return _dispatch_with_service(svc, action, params)


def _serve_forever() -> int:
    """Persistent NDJSON RPC loop keeping ColabService & imports warm across calls."""
    proto_fd = os.dup(1)
    proto_out = os.fdopen(proto_fd, "w", encoding="utf-8", buffering=1)
    # Redirect any stray library print() away from protocol stdout
    sys.stdout = sys.stderr

    svc: Any = None

    def _get_service() -> Any:
        nonlocal svc
        if svc is None:
            bridge_home = _setup_sys_path()
            svc = _build_local_service(bridge_home)
        return svc

    try:
        for raw_bytes in sys.stdin.buffer:
            line = raw_bytes.decode("utf-8-sig", errors="replace").strip()
            if not line:
                continue
            req_id: Any = None
            try:
                req = json.loads(line)
                req_id = req.get("id")
                action = str(req.get("action") or "").strip()
                params = req.get("params") if isinstance(req.get("params"), dict) else {}
                if action == "__shutdown__":
                    proto_out.write(json.dumps({"id": req_id, "ok": True, "data": {"shutdown": True}}, ensure_ascii=False) + "\n")
                    proto_out.flush()
                    return 0
                if action == "__ping__":
                    data: Any = {"ok": True, "pid": os.getpid()}
                else:
                    data = _dispatch_with_service(_get_service(), action, params)
                resp = {"id": req_id, "ok": True, "data": data}
            except Exception as exc:
                code = getattr(exc, "code", type(exc).__name__)
                details = getattr(exc, "details", None)
                resp = {"id": req_id, "ok": False, "error": str(exc), "code": str(code)}
                if details is not None:
                    resp["details"] = details
            proto_out.write(json.dumps(resp, ensure_ascii=False) + "\n")
            proto_out.flush()
        return 0
    finally:
        try:
            proto_out.close()
        except Exception:
            pass


def main() -> int:
    if "--serve" in sys.argv[1:]:
        return _serve_forever()
    raw = sys.stdin.buffer.read().decode("utf-8-sig").strip()
    if not raw:
        sys.stdout.write(json.dumps({"ok": False, "error": "Empty RPC request", "code": "EMPTY_REQUEST"}))
        return 1
    try:
        req = json.loads(raw)
        action = str(req.get("action") or "").strip()
        params = req.get("params") if isinstance(req.get("params"), dict) else {}
        data = _dispatch(action, params)
        sys.stdout.write(json.dumps({"ok": True, "data": data}, ensure_ascii=False))
        return 0
    except Exception as exc:
        code = getattr(exc, "code", type(exc).__name__)
        details = getattr(exc, "details", None)
        payload = {"ok": False, "error": str(exc), "code": str(code)}
        if details is not None:
            payload["details"] = details
        sys.stdout.write(json.dumps(payload, ensure_ascii=False))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
