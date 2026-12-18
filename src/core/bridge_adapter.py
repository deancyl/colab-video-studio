"""Dual-mode adapter communicating with sibling `colab-bridge`, portable `vendor/colab-bridge`, or Official Colab MCP."""

from __future__ import annotations

import atexit
import contextlib
import json
import os
import queue
import subprocess
import sys
import threading
import time
import uuid
import weakref
from collections import deque
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

try:
    from .colab_mcp_client import (
        ColabMCPError,
        DEFAULT_COLAB_MCP_ENDPOINT,
        OfficialColabMCPClient,
    )
    from .storage_utils import safe_decode
except (ImportError, ValueError):
    from core.colab_mcp_client import (  # type: ignore
        ColabMCPError,
        DEFAULT_COLAB_MCP_ENDPOINT,
        OfficialColabMCPClient,
    )
    from core.storage_utils import safe_decode  # type: ignore

CREATE_NO_WINDOW = 0x08000000 if os.name == "nt" else 0
_WIN_ACCESS_RETRY_DELAYS: tuple[float, ...] = (0.15, 0.35, 0.75, 1.5)
_IDEMPOTENT_READ_ACTIONS = frozenset({
    "__ping__",
    "list_accounts",
    "list_runtimes",
    "probe_account_eligibility",
    "adopt_runtime",
    "stop_runtime",
    "download_file",
    "upload_file",
})


class _PersistentBridgeWorker:
    """Single long-lived `bridge_worker_cli.py --serve` subprocess communicating via NDJSON."""

    def __init__(self, python_exe: str, worker_cli: str, env: Dict[str, str], config_key: Tuple[str, ...]) -> None:
        self.config_key = config_key
        self.last_used_mono = time.monotonic()
        self._closed = False
        self._proc = subprocess.Popen(
            [python_exe, worker_cli, "--serve"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env=env,
            creationflags=CREATE_NO_WINDOW,
        )
        self._resp_q: "queue.Queue[Optional[str]]" = queue.Queue()
        self._reader = threading.Thread(target=self._read_loop, daemon=True)
        self._reader.start()

    def _read_loop(self) -> None:
        stdout = self._proc.stdout
        if stdout is None:
            self._resp_q.put(None)
            return
        try:
            for raw in stdout:
                line = safe_decode(raw).strip()
                if line:
                    self._resp_q.put(line)
        except Exception:
            pass
        finally:
            self._resp_q.put(None)

    def is_alive(self) -> bool:
        return (not self._closed) and (self._proc.poll() is None)

    def call(self, action: str, params: Dict[str, Any], timeout_sec: float) -> Dict[str, Any]:
        if not self.is_alive() or self._proc.stdin is None:
            raise BridgeAdapterError("常驻 bridge worker 已退出", code="RPC_PROCESS_ERROR")
        req_id = uuid.uuid4().hex[:12]
        line = json.dumps({"id": req_id, "action": action, "params": params}, ensure_ascii=False) + "\n"
        try:
            self._proc.stdin.write(line.encode("utf-8"))
            self._proc.stdin.flush()
        except OSError as exc:
            self.kill()
            raise BridgeAdapterError(f"写入常驻 bridge worker 失败: {exc}", code="RPC_PROCESS_ERROR") from exc

        deadline = time.monotonic() + max(0.5, float(timeout_sec))
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                self.kill()
                raise BridgeAdapterError(f"Colab 请求 '{action}' 超时（>{timeout_sec:.0f}s）", code="RPC_TIMEOUT")
            try:
                raw_resp = self._resp_q.get(timeout=rem)
            except queue.Empty as exc:
                self.kill()
                raise BridgeAdapterError(f"Colab 请求 '{action}' 超时（>{timeout_sec:.0f}s）", code="RPC_TIMEOUT") from exc
            if raw_resp is None:
                rc = self._proc.poll()
                self.kill()
                raise BridgeAdapterError(f"常驻 bridge worker 意外退出 (rc={rc})", code="RPC_PROCESS_ERROR")
            try:
                parsed = json.loads(raw_resp)
            except json.JSONDecodeError:
                continue
            if not isinstance(parsed, dict):
                continue
            resp_id = parsed.get("id")
            if resp_id is not None and resp_id != req_id:
                continue
            self.last_used_mono = time.monotonic()
            return parsed

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(Exception):
            if self._proc.poll() is None and self._proc.stdin is not None:
                self._proc.stdin.write(b'{"id":"shutdown","action":"__shutdown__","params":{}}\n')
                self._proc.stdin.flush()
                self._proc.stdin.close()
        with contextlib.suppress(Exception):
            self._proc.wait(timeout=1.5)
        self.kill()

    def kill(self) -> None:
        self._closed = True
        with contextlib.suppress(Exception):
            if self._proc.stdin:
                self._proc.stdin.close()
        with contextlib.suppress(Exception):
            if self._proc.poll() is None:
                self._proc.terminate()
                try:
                    self._proc.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    self._proc.kill()
                    self._proc.wait(timeout=1.0)
        with contextlib.suppress(Exception):
            if self._proc.stdout:
                self._proc.stdout.close()


class _PersistentBridgeWorkerPool:
    """Thread-safe pool of reusable persistent bridge workers supporting concurrent multi-account calls."""

    def __init__(self, max_workers: int = 4, idle_ttl_sec: float = 300.0) -> None:
        self.max_workers = max(1, int(max_workers))
        self.idle_ttl_sec = max(10.0, float(idle_ttl_sec))
        self._cond = threading.Condition()
        self._idle: deque[_PersistentBridgeWorker] = deque()
        self._in_use: set[_PersistentBridgeWorker] = set()
        self._closed = False

    def active_count(self) -> int:
        with self._cond:
            return len(self._idle) + len(self._in_use)

    def _evict_stale_locked(self, config_key: Tuple[str, ...]) -> List[_PersistentBridgeWorker]:
        now = time.monotonic()
        kept: deque[_PersistentBridgeWorker] = deque()
        to_close: List[_PersistentBridgeWorker] = []
        while self._idle:
            w = self._idle.popleft()
            if (not w.is_alive()) or (w.config_key != config_key) or ((now - w.last_used_mono) > self.idle_ttl_sec):
                to_close.append(w)
            else:
                kept.append(w)
        self._idle = kept
        return to_close

    def borrow(
        self,
        python_exe: str,
        worker_cli: str,
        env: Dict[str, str],
        config_key: Tuple[str, ...],
        timeout_sec: float,
    ) -> _PersistentBridgeWorker:
        deadline = time.monotonic() + max(1.0, float(timeout_sec))
        while True:
            stale: List[_PersistentBridgeWorker] = []
            spawn_new = False
            with self._cond:
                if self._closed:
                    raise BridgeAdapterError("Bridge worker pool 已关闭", code="RPC_PROCESS_ERROR")
                stale = self._evict_stale_locked(config_key)
                if self._idle:
                    w = self._idle.pop()
                    self._in_use.add(w)
                    picked = w
                elif len(self._in_use) < self.max_workers:
                    spawn_new = True
                    picked = None
                else:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        raise BridgeAdapterError("等待空闲常驻 bridge worker 超时", code="RPC_TIMEOUT")
                    self._cond.wait(timeout=min(0.25, rem))
                    picked = None

            for old_w in stale:
                old_w.close()

            if picked is not None:
                return picked
            if spawn_new:
                new_w = _PersistentBridgeWorker(python_exe, worker_cli, env, config_key)
                with self._cond:
                    if self._closed:
                        new_w.close()
                        raise BridgeAdapterError("Bridge worker pool 已关闭", code="RPC_PROCESS_ERROR")
                    self._in_use.add(new_w)
                return new_w

    def release(self, worker: _PersistentBridgeWorker, *, healthy: bool) -> None:
        should_close = False
        with self._cond:
            self._in_use.discard(worker)
            if healthy and (not self._closed) and worker.is_alive() and len(self._idle) < self.max_workers:
                self._idle.append(worker)
            else:
                should_close = True
            self._cond.notify_all()
        if should_close:
            worker.close()

    def close(self) -> None:
        with self._cond:
            self._closed = True
            all_workers = list(self._idle) + list(self._in_use)
            self._idle.clear()
            self._in_use.clear()
            self._cond.notify_all()
        for w in all_workers:
            w.close()


def _is_transient_windows_access_error(text: str, code: str = "") -> bool:
    low = f"{code} {text}".lower()
    return any(
        tok in low
        for tok in (
            "winerror 5",
            "winerror 32",
            "permissionerror",
            "permission denied",
            "拒绝访问",
            "另一个程序正在使用此文件",
        )
    )


def _is_transport_pool_error(text: str, code: str = "") -> bool:
    """Detect broken keep-alive / SSL / proxy transport errors that warrant evicting a persistent worker."""
    low = f"{code} {text}".lower()
    return any(
        tok in low
        for tok in (
            "ssleoferror",
            "sslerror",
            "unexpected_eof_while_reading",
            "connectionreseterror",
            "connection reset",
            "remotedisconnected",
            "connection aborted",
            "broken pipe",
            "chunkedencodingerror",
            "protocolerror",
            "incompleteread",
            "proxyerror",
            "proxy error",
            "cannot connect to proxy",
            "read timed out",
            "connecttimeout",
            "readtimeout",
            "max retries exceeded",
            "httpsconnectionpool",
        )
    )


def _is_idempotent_rpc_retry_safe(action: str, params: Optional[Dict[str, Any]]) -> bool:
    if action in _IDEMPOTENT_READ_ACTIONS:
        return True
    if action in {"exec_code", "exec_file"} and not bool((params or {}).get("auto_create", True)):
        return True
    return False


class BridgeAdapterError(RuntimeError):
    def __init__(self, message: str, code: str = "BRIDGE_ERROR", details: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.details = details


def _venv_python(root: Path) -> Optional[Path]:
    for cand in (
        root / ".venv" / "Scripts" / "python.exe",
        root / ".venv" / "bin" / "python",
    ):
        if cand.is_file():
            return cand
    return None


class ColabBridgeAdapter:
    """Calls Colab Bridge via isolated JSON-RPC subprocess (sibling workspace or portable vendor)."""

    def __init__(
        self,
        base_dir: Path,
        bridge_dir_override: str = "",
        http_proxy: str = "",
        colab_backend: str = "bridge",
        colab_mcp_endpoint: str = DEFAULT_COLAB_MCP_ENDPOINT,
        colab_mcp_quota_project: str = "",
        account_quota_projects: Optional[Dict[str, str]] = None,
        mcp_client_factory: Optional[Callable[[str, str], OfficialColabMCPClient]] = None,
        persistent_worker: bool = True,
        max_persistent_workers: int = 4,
    ) -> None:
        self.base_dir = Path(base_dir).resolve()
        self.bridge_dir_override = (bridge_dir_override or "").strip()
        self.http_proxy = (http_proxy or "").strip()
        self.colab_backend = (colab_backend or "bridge").strip().lower() or "bridge"
        self.colab_mcp_endpoint = (colab_mcp_endpoint or DEFAULT_COLAB_MCP_ENDPOINT).strip()
        self.colab_mcp_quota_project = (colab_mcp_quota_project or "").strip()
        self._account_quota_projects: Dict[str, str] = {
            str(k): str(v).strip()
            for k, v in (account_quota_projects or {}).items()
            if str(k).strip() and str(v or "").strip()
        }
        self._mcp_client_factory = mcp_client_factory
        self._mcp_lock = threading.Lock()
        self._mcp_sessions: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self._mcp_token_cache: Dict[str, Tuple[str, float]] = {}
        self._mcp_specs_cache: Dict[str, Tuple[List[Dict[str, Any]], float]] = {}
        self.worker_cli = Path(__file__).resolve().parent / "bridge_worker_cli.py"
        self.persistent_worker = bool(persistent_worker)
        self._worker_pool = _PersistentBridgeWorkerPool(max_workers=max_persistent_workers)
        weak_self = weakref.ref(self)

        def _atexit_cleanup() -> None:
            inst = weak_self()
            if inst is not None:
                with contextlib.suppress(Exception):
                    inst.close()

        atexit.register(_atexit_cleanup)

    def close(self) -> None:
        """Gracefully terminate all persistent bridge worker subprocesses."""
        self._worker_pool.close()

    def update_quota_projects(self, mapping: Dict[str, str]) -> None:
        with self._mcp_lock:
            for k, v in (mapping or {}).items():
                ks = str(k or "").strip()
                vs = str(v or "").strip()
                if ks and vs:
                    self._account_quota_projects[ks] = vs

    def _resolve_mcp_quota_project(self, account: Optional[str]) -> str:
        acc = str(account or "").strip()
        with self._mcp_lock:
            if acc and self._account_quota_projects.get(acc):
                return self._account_quota_projects[acc]
        return self.colab_mcp_quota_project

    def _should_use_official_mcp(self, account: Optional[str]) -> bool:
        if self.colab_backend not in {"official_mcp", "hybrid"}:
            return False
        acc = str(account or "").strip()
        return bool(acc and self._resolve_mcp_quota_project(acc))

    def get_mcp_status_summary(self) -> Dict[str, Any]:
        with self._mcp_lock:
            active_sessions = [
                {
                    "account": k[0],
                    "session_name": k[1],
                    "runtime_name": str(v.get("runtime_name") or ""),
                    "gpu": str(v.get("gpu") or ""),
                }
                for k, v in self._mcp_sessions.items()
            ]
            qp_count = len(self._account_quota_projects) + (1 if self.colab_mcp_quota_project else 0)
        return {
            "backend": self.colab_backend,
            "official_mcp_enabled": self.colab_backend in {"official_mcp", "hybrid"},
            "quota_project_ready": bool(qp_count > 0),
            "active_sessions_count": len(active_sessions),
            "active_sessions": active_sessions,
        }

    @staticmethod
    def _is_mcp_fallback_error(exc: ColabMCPError) -> bool:
        code = str(getattr(exc, "code", "") or "").upper()
        msg = str(exc).lower()
        if code in {"PERMISSION_DENIED", "UNAUTHENTICATED", "API_NOT_ENABLED", "SERVICE_DISABLED"}:
            return True
        return (
            "has not been used in project" in msg
            or "service_disabled" in msg
            or ("colaboratory.googleapis.com" in msg and "disabled" in msg)
        )

    def _get_mcp_access_token(self, account: str, *, force_refresh: bool = False) -> str:
        now = time.time()
        with self._mcp_lock:
            cached = self._mcp_token_cache.get(account)
            if not force_refresh and cached and cached[0] and now < cached[1]:
                return cached[0]
        res = self._call("get_access_token", {"account": account}, timeout_sec=30.0)
        tok = str((res or {}).get("token") or "").strip()
        if not tok:
            raise ColabMCPError(f"无法获取账号 {account} 的 Google OAuth 令牌", code="UNAUTHENTICATED")
        with self._mcp_lock:
            self._mcp_token_cache[account] = (tok, now + 2400.0)
        return tok

    def _get_mcp_client(self, account: str) -> OfficialColabMCPClient:
        qp = self._resolve_mcp_quota_project(account)
        if self._mcp_client_factory is not None:
            return self._mcp_client_factory(account, qp)
        return OfficialColabMCPClient(
            endpoint=self.colab_mcp_endpoint,
            token_provider=lambda: self._get_mcp_access_token(account),
            quota_project=qp,
            http_proxy=self.http_proxy,
            timeout_sec=120.0,
        )

    def _resolve_mcp_runtime_spec(
        self,
        client: OfficialColabMCPClient,
        account: str,
        gpu: Optional[str],
        high_mem: bool,
    ) -> str:
        gpu_norm = str(gpu or "").strip().upper()
        want_cpu = (not gpu_norm) or (gpu_norm in {"CPU", "NONE"})
        now = time.time()
        specs: List[Dict[str, Any]] = []
        with self._mcp_lock:
            cached = self._mcp_specs_cache.get(account)
            if cached and now < cached[1]:
                specs = list(cached[0])
        if not specs:
            try:
                specs = client.list_runtime_specs()
                with self._mcp_lock:
                    self._mcp_specs_cache[account] = (list(specs), now + 600.0)
            except Exception:
                specs = []

        best_name = ""
        best_score = -1
        for sp in specs:
            if not isinstance(sp, dict):
                continue
            sp_name = str(sp.get("name") or "").strip()
            if not sp_name:
                continue
            blob = json.dumps(sp, ensure_ascii=False).upper()
            is_high = ("HIGH_RAM" in blob) or ("HIGH_MEM" in blob) or ("HIGHMEM" in blob) or bool(sp.get("highMem"))
            if want_cpu:
                if any(tok in blob for tok in ("NVIDIA", "T4", "L4", "A100", "H100", "G4", "TPU", "V2", "V5")):
                    continue
                score = 10 + (5 if (is_high == bool(high_mem)) else 0)
            else:
                if gpu_norm not in blob:
                    continue
                score = 20 + (5 if (is_high == bool(high_mem)) else 0)
            if score > best_score:
                best_score = score
                best_name = sp_name

        if best_name:
            return best_name
        if want_cpu:
            return "runtimeSpecs/cpu-highmem" if high_mem else "runtimeSpecs/cpu"
        suffix = "-highmem" if high_mem else ""
        return f"runtimeSpecs/{gpu_norm.lower()}{suffix}"

    def _mcp_ensure_session(
        self,
        *,
        account: str,
        session_name: str,
        gpu: Optional[str] = None,
        high_mem: bool = False,
        auto_create: bool = True,
    ) -> Dict[str, Any]:
        key = (account, session_name)
        with self._mcp_lock:
            existing = self._mcp_sessions.get(key)
            if existing and existing.get("runtime_name") and existing.get("mcp_session"):
                return dict(existing)
        if not auto_create:
            raise BridgeAdapterError(
                f"未找到账号 {account} 会话 {session_name} 的官方 MCP 运行时",
                code="RUNTIME_NOT_FOUND",
            )
        client = self._get_mcp_client(account)
        spec_name = self._resolve_mcp_runtime_spec(client, account, gpu, high_mem)
        rt = client.create_runtime(spec_name)
        rt_name = str(rt.get("name") or "").strip()
        if not rt_name:
            raise ColabMCPError("create_runtime 未返回有效的 runtime name", code="INTERNAL")
        try:
            sess = client.create_session(rt_name)
            mcp_sess_name = str(sess.get("name") or "").strip()
            if not mcp_sess_name:
                raise ColabMCPError("create_session 未返回有效的 session name", code="INTERNAL")
        except Exception:
            try:
                client.delete_runtime(rt_name, allow_missing=True)
            except Exception:
                pass
            raise
        conn_info = rt.get("connectionInfo") if isinstance(rt.get("connectionInfo"), dict) else {}
        entry = {
            "account": account,
            "session_name": session_name,
            "runtime_name": rt_name,
            "mcp_session": mcp_sess_name,
            "runtime_spec": spec_name,
            "gpu": str(gpu or "CPU"),
            "high_mem": bool(high_mem),
            "connection_info": conn_info,
            "conn_fetched_at": time.time() if conn_info else 0.0,
            "created_at": time.time(),
        }
        with self._mcp_lock:
            self._mcp_sessions[key] = entry
        return dict(entry)

    def _mcp_get_connection_info(
        self,
        account: str,
        session_name: str,
        *,
        force_refresh: bool = False,
    ) -> Dict[str, Any]:
        key = (account, session_name)
        with self._mcp_lock:
            entry = self._mcp_sessions.get(key)
        if not entry or not entry.get("runtime_name"):
            raise BridgeAdapterError(
                f"未找到账号 {account} 会话 {session_name} 的官方 MCP 运行时",
                code="RUNTIME_NOT_FOUND",
            )
        now = time.time()
        conn = entry.get("connection_info") if isinstance(entry.get("connection_info"), dict) else {}
        fetched_at = float(entry.get("conn_fetched_at") or 0.0)
        if not force_refresh and conn.get("url") and conn.get("token") and (now - fetched_at) < 2700.0:
            return dict(conn)
        client = self._get_mcp_client(account)
        rt = client.get_runtime(str(entry["runtime_name"]))
        new_conn = rt.get("connectionInfo") if isinstance(rt.get("connectionInfo"), dict) else {}
        if not new_conn.get("url") or not new_conn.get("token"):
            raise ColabMCPError("get_runtime 未返回有效的 connectionInfo", code="INTERNAL")
        with self._mcp_lock:
            if key in self._mcp_sessions:
                self._mcp_sessions[key]["connection_info"] = dict(new_conn)
                self._mcp_sessions[key]["conn_fetched_at"] = now
        return dict(new_conn)

    def resolve_runtime_paths(self) -> Dict[str, Any]:
        if self.bridge_dir_override:
            cfg_root = Path(self.bridge_dir_override).resolve()
            py_exe = _venv_python(cfg_root)
            src_dir = cfg_root / "src"
            if py_exe and src_dir.is_dir():
                return {
                    "ok": True,
                    "mode": "workspace_configured",
                    "python": py_exe,
                    "src_dir": src_dir,
                    "home_dir": cfg_root,
                }

        sibling = (self.base_dir.parent / "colab-bridge").resolve()
        sib_py = _venv_python(sibling)
        sib_src = sibling / "src"
        if sib_py and sib_src.is_dir():
            return {
                "ok": True,
                "mode": "workspace_shared",
                "python": sib_py,
                "src_dir": sib_src,
                "home_dir": sibling,
            }

        vendor_src = (self.base_dir / "vendor" / "colab-bridge" / "src").resolve()
        local_py = _venv_python(self.base_dir) or Path(sys.executable)
        if vendor_src.is_dir() and local_py.is_file():
            standalone_home = (self.base_dir / "data" / "standalone-bridge").resolve()
            return {
                "ok": True,
                "mode": "portable_standalone",
                "python": local_py,
                "src_dir": vendor_src,
                "home_dir": standalone_home,
            }

        return {
            "ok": False,
            "mode": "unconfigured",
            "python": None,
            "src_dir": None,
            "home_dir": None,
        }

    def health_check(self) -> Dict[str, Any]:
        resolved = self.resolve_runtime_paths()
        ok = bool(resolved["ok"] and self.worker_cli.is_file())
        return {
            "ok": ok,
            "mode": resolved["mode"],
            "bridge_home": str(resolved["home_dir"]) if resolved["home_dir"] else "",
            "bridge_python": str(resolved["python"]) if resolved["python"] else "",
            "worker_cli_exists": self.worker_cli.is_file(),
        }

    def _call(self, action: str, params: Optional[Dict[str, Any]] = None, timeout_sec: float = 180.0) -> Any:
        resolved = self.resolve_runtime_paths()
        if not resolved["ok"]:
            raise BridgeAdapterError(
                "未找到 Colab 连接环境（colab-bridge 或便携内置组件）。请先运行 install.ps1 完成初始化。",
                code="BRIDGE_NOT_CONFIGURED",
            )
        if not self.worker_cli.is_file():
            raise BridgeAdapterError(f"bridge_worker_cli.py missing: {self.worker_cli}", code="WORKER_MISSING")

        env = os.environ.copy()
        env["COLAB_BRIDGE_SRC"] = str(resolved["src_dir"])
        env["COLAB_BRIDGE_HOME"] = str(resolved["home_dir"])
        env["PYTHONIOENCODING"] = "utf-8"
        env["PYTHONUNBUFFERED"] = "1"
        proxy_url = self.http_proxy or os.environ.get("COLAB_STUDIO_HTTP_PROXY", "").strip()
        if proxy_url:
            env["HTTP_PROXY"] = proxy_url
            env["HTTPS_PROXY"] = proxy_url
            env["http_proxy"] = proxy_url
            env["https_proxy"] = proxy_url
            existing_no = env.get("NO_PROXY") or env.get("no_proxy") or ""
            no_parts = [p.strip() for p in existing_no.split(",") if p.strip()]
            for item in ("127.0.0.1", "localhost"):
                if item not in no_parts:
                    no_parts.append(item)
            no_val = ",".join(no_parts)
            env["NO_PROXY"] = no_val
            env["no_proxy"] = no_val

        if self.persistent_worker:
            config_key = (str(resolved["python"]), str(resolved["src_dir"]), str(resolved["home_dir"]), proxy_url)
            delays_p = (0.0,) + _WIN_ACCESS_RETRY_DELAYS
            last_p_err: Optional[BridgeAdapterError] = None
            for attempt_idx, delay in enumerate(delays_p):
                if delay > 0:
                    time.sleep(delay)
                worker: Optional[_PersistentBridgeWorker] = None
                healthy = False
                is_transport_err = False
                try:
                    worker = self._worker_pool.borrow(
                        str(resolved["python"]),
                        str(self.worker_cli),
                        env,
                        config_key,
                        timeout_sec,
                    )
                    parsed = worker.call(action, params or {}, timeout_sec)
                    if not parsed.get("ok"):
                        is_transport_err = _is_transport_pool_error(
                            str(parsed.get("error") or ""),
                            str(parsed.get("code") or ""),
                        )
                    healthy = not is_transport_err
                except BridgeAdapterError as exc:
                    last_p_err = exc
                    if (
                        exc.code == "RPC_PROCESS_ERROR"
                        and attempt_idx < len(delays_p) - 1
                        and _is_idempotent_rpc_retry_safe(action, params)
                    ):
                        continue
                    raise
                finally:
                    if worker is not None:
                        self._worker_pool.release(worker, healthy=healthy)

                if parsed.get("ok"):
                    return parsed.get("data")
                err_msg = str(parsed.get("error") or f"RPC '{action}' failed")
                err_code = str(parsed.get("code") or "RPC_FAILED")
                last_p_err = BridgeAdapterError(err_msg, code=err_code, details=parsed.get("details"))
                if (
                    attempt_idx < len(delays_p) - 1
                    and _is_idempotent_rpc_retry_safe(action, params)
                    and (_is_transient_windows_access_error(err_msg, err_code) or is_transport_err)
                ):
                    continue
                raise last_p_err
            if last_p_err is not None:
                raise last_p_err

        req_bytes = json.dumps({"action": action, "params": params or {}}, ensure_ascii=False).encode("utf-8")
        delays = (0.0,) + _WIN_ACCESS_RETRY_DELAYS
        last_parsed_err: Optional[BridgeAdapterError] = None
        proc: Optional[subprocess.CompletedProcess[bytes]] = None
        stdout_text = ""
        stderr_text = ""

        for attempt_idx, delay in enumerate(delays):
            if delay > 0:
                time.sleep(delay)
            try:
                proc = subprocess.run(
                    [str(resolved["python"]), str(self.worker_cli)],
                    input=req_bytes,
                    capture_output=True,
                    env=env,
                    timeout=timeout_sec,
                    creationflags=CREATE_NO_WINDOW,
                )
            except subprocess.TimeoutExpired as exc:
                raise BridgeAdapterError(
                    f"Colab 请求 '{action}' 超时（>{timeout_sec:.0f}s）",
                    code="RPC_TIMEOUT",
                ) from exc
            except OSError as exc:
                is_win_lock = isinstance(exc, PermissionError) or getattr(exc, "winerror", None) in {5, 32}
                if is_win_lock and attempt_idx < len(delays) - 1:
                    continue
                raise

            stdout_text = safe_decode(proc.stdout).strip()
            stderr_text = safe_decode(proc.stderr).strip()

            parsed: Optional[Dict[str, Any]] = None
            if stdout_text:
                for line in reversed(stdout_text.splitlines()):
                    line_s = line.strip()
                    if line_s.startswith("{") and line_s.endswith("}"):
                        try:
                            cand = json.loads(line_s)
                            if isinstance(cand, dict) and "ok" in cand:
                                parsed = cand
                                break
                        except json.JSONDecodeError:
                            pass
                if parsed is None:
                    try:
                        cand = json.loads(stdout_text)
                        if isinstance(cand, dict):
                            parsed = cand
                    except json.JSONDecodeError:
                        parsed = None

            if isinstance(parsed, dict) and parsed.get("ok"):
                return parsed.get("data")

            if isinstance(parsed, dict) and not parsed.get("ok"):
                err_msg = str(parsed.get("error") or stderr_text or f"RPC '{action}' failed")
                err_code = str(parsed.get("code") or "RPC_FAILED")
                last_parsed_err = BridgeAdapterError(err_msg, code=err_code, details=parsed.get("details"))
                if (
                    attempt_idx < len(delays) - 1
                    and _is_idempotent_rpc_retry_safe(action, params)
                    and _is_transient_windows_access_error(err_msg, err_code)
                ):
                    continue
                raise last_parsed_err

            if (
                attempt_idx < len(delays) - 1
                and _is_idempotent_rpc_retry_safe(action, params)
                and _is_transient_windows_access_error(stderr_text or stdout_text, "")
            ):
                continue
            break

        if last_parsed_err is not None:
            raise last_parsed_err
        rc = proc.returncode if proc is not None else -1
        raise BridgeAdapterError(
            stderr_text or stdout_text or f"colab-bridge RPC '{action}' exited with code {rc}",
            code="RPC_PROCESS_ERROR",
        )

    def list_accounts(self, refresh_usage: bool = False) -> Dict[str, Any]:
        res = self._call(
            "list_accounts",
            {"refresh_usage": refresh_usage},
            timeout_sec=95.0 if refresh_usage else 60.0,
        )
        return res if isinstance(res, dict) else {"accounts": []}

    def remove_account(self, account: str) -> Dict[str, Any]:
        res = self._call("remove_account", {"account": account}, timeout_sec=30.0)
        return res if isinstance(res, dict) else {"ok": True, "account": account}

    def list_runtimes(self, account: Optional[str] = None, sync_remote: bool = True) -> Dict[str, Any]:
        if account and self._should_use_official_mcp(account):
            try:
                client = self._get_mcp_client(account)
                mcp_rts = client.list_runtimes() if sync_remote else []
                with self._mcp_lock:
                    tracked = {
                        str(v.get("runtime_name") or ""): k[1]
                        for k, v in self._mcp_sessions.items()
                        if k[0] == account
                    }
                normalized: List[Dict[str, Any]] = []
                for rt in mcp_rts:
                    if not isinstance(rt, dict):
                        continue
                    rname = str(rt.get("name") or "")
                    normalized.append(
                        {
                            "account": account,
                            "session_name": tracked.get(rname, rname.rsplit("/", 1)[-1]),
                            "runtime_name": rname,
                            "state": str(rt.get("state") or "ACTIVE"),
                            "backend": "official_mcp",
                            "raw": rt,
                        }
                    )
                return {"ok": True, "runtimes": normalized, "backend": "official_mcp"}
            except ColabMCPError as exc:
                if not self._is_mcp_fallback_error(exc):
                    raise BridgeAdapterError(str(exc), code=exc.code, details=exc.details) from exc

        res = self._call(
            "list_runtimes",
            {"account": account, "sync_remote": sync_remote},
            timeout_sec=95.0 if sync_remote else 60.0,
        )
        return res if isinstance(res, dict) else {"runtimes": []}

    def create_runtime(
        self,
        *,
        account: str,
        session_name: str,
        gpu: Optional[str] = None,
        high_mem: bool = False,
        fallback_gpus: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        if self._should_use_official_mcp(account):
            candidates: List[Optional[str]] = [gpu]
            for fb in (fallback_gpus or []):
                if fb and fb not in candidates:
                    candidates.append(fb)
            last_mcp_exc: Optional[ColabMCPError] = None
            for idx, cand_gpu in enumerate(candidates):
                try:
                    entry = self._mcp_ensure_session(
                        account=account,
                        session_name=session_name,
                        gpu=cand_gpu,
                        high_mem=high_mem,
                        auto_create=True,
                    )
                    out = {
                        "ok": True,
                        "account": account,
                        "session_name": session_name,
                        "runtime_name": entry["runtime_name"],
                        "mcp_session": entry["mcp_session"],
                        "gpu": entry["gpu"],
                        "high_mem": entry["high_mem"],
                        "backend": "official_mcp",
                    }
                    if idx > 0:
                        out["hardware_fallback"] = {"from": gpu, "to": cand_gpu}
                    return out
                except ColabMCPError as exc:
                    last_mcp_exc = exc
                    if idx < len(candidates) - 1 and exc.code in {"UNAVAILABLE", "DEADLINE_EXCEEDED", "FAILED_PRECONDITION"}:
                        continue
                    if not self._is_mcp_fallback_error(exc):
                        raise BridgeAdapterError(str(exc), code=exc.code, details=exc.details) from exc
                    break

        res = self._call(
            "create_runtime",
            {
                "account": account,
                "session_name": session_name,
                "gpu": gpu,
                "high_mem": high_mem,
                "fallback_gpus": list(fallback_gpus) if fallback_gpus else None,
            },
            timeout_sec=180.0,
        )
        return res if isinstance(res, dict) else {}

    def stop_runtime(
        self,
        *,
        account: str,
        session_name: Optional[str] = None,
        stop_all_for_account: bool = False,
    ) -> Dict[str, Any]:
        if self._should_use_official_mcp(account):
            try:
                client = self._get_mcp_client(account)
                stopped: List[str] = []
                if stop_all_for_account:
                    with self._mcp_lock:
                        names = {
                            str(v.get("runtime_name") or "")
                            for k, v in self._mcp_sessions.items()
                            if k[0] == account
                        }
                    try:
                        for rt in client.list_runtimes():
                            rname = str((rt or {}).get("name") or "")
                            if rname:
                                names.add(rname)
                    except Exception:
                        pass
                    for rname in sorted(n for n in names if n):
                        client.delete_runtime(rname, allow_missing=True)
                        stopped.append(rname)
                        with self._mcp_lock:
                            for k, v in list(self._mcp_sessions.items()):
                                if k[0] == account and str(v.get("runtime_name") or "") == rname:
                                    self._mcp_sessions.pop(k, None)
                    return {"ok": True, "account": account, "stopped": stopped, "backend": "official_mcp"}
                if session_name:
                    key = (account, session_name)
                    with self._mcp_lock:
                        entry = self._mcp_sessions.get(key)
                    if entry and entry.get("runtime_name"):
                        rname = str(entry["runtime_name"])
                        client.delete_runtime(rname, allow_missing=True)
                        with self._mcp_lock:
                            cur = self._mcp_sessions.get(key)
                            if cur and str(cur.get("runtime_name") or "") == rname:
                                self._mcp_sessions.pop(key, None)
                        stopped.append(rname)
                        return {
                            "ok": True,
                            "account": account,
                            "session_name": session_name,
                            "stopped": stopped,
                            "backend": "official_mcp",
                        }
            except ColabMCPError as exc:
                if not self._is_mcp_fallback_error(exc):
                    raise BridgeAdapterError(str(exc), code=exc.code, details=exc.details) from exc

        res = self._call(
            "stop_runtime",
            {
                "account": account,
                "session_name": session_name,
                "stop_all_for_account": stop_all_for_account,
            },
            timeout_sec=60.0,
        )
        return res if isinstance(res, dict) else {}

    def upload_file(
        self,
        *,
        account: str,
        session_name: str,
        local_path: str,
        remote_path: str,
        timeout_sec: float = 180.0,
    ) -> Dict[str, Any]:
        if self._should_use_official_mcp(account):
            with self._mcp_lock:
                has_mcp = (account, session_name) in self._mcp_sessions
            if has_mcp:
                try:
                    client = self._get_mcp_client(account)
                    conn = self._mcp_get_connection_info(account, session_name)
                    out = client.upload_file(conn, Path(local_path).resolve(), remote_path.lstrip("/"))
                    out["backend"] = "official_mcp"
                    return out
                except ColabMCPError as exc:
                    if not self._is_mcp_fallback_error(exc):
                        raise BridgeAdapterError(str(exc), code=exc.code, details=exc.details) from exc

        res = self._call(
            "upload_file",
            {
                "account": account,
                "session_name": session_name,
                "local_path": str(Path(local_path).resolve()),
                "remote_path": remote_path.lstrip("/"),
            },
            timeout_sec=timeout_sec,
        )
        return res if isinstance(res, dict) else {}

    def download_file(
        self,
        *,
        account: str,
        session_name: str,
        remote_path: str,
        local_path: str,
        timeout_sec: float = 240.0,
    ) -> Dict[str, Any]:
        if self._should_use_official_mcp(account):
            with self._mcp_lock:
                has_mcp = (account, session_name) in self._mcp_sessions
            if has_mcp:
                try:
                    client = self._get_mcp_client(account)
                    conn = self._mcp_get_connection_info(account, session_name)
                    out = client.download_file(conn, remote_path.lstrip("/"), Path(local_path).resolve(), timeout_sec=timeout_sec)
                    out["backend"] = "official_mcp"
                    return out
                except ColabMCPError as exc:
                    if not self._is_mcp_fallback_error(exc):
                        raise BridgeAdapterError(str(exc), code=exc.code, details=exc.details) from exc

        res = self._call(
            "download_file",
            {
                "account": account,
                "session_name": session_name,
                "remote_path": remote_path.lstrip("/"),
                "local_path": str(Path(local_path).resolve()),
            },
            timeout_sec=timeout_sec,
        )
        return res if isinstance(res, dict) else {}

    def exec_code(
        self,
        *,
        account: str,
        session_name: str,
        code: str,
        gpu: Optional[str] = None,
        high_mem: bool = False,
        auto_create: bool = True,
        timeout_sec: float = 60.0,
        env: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        if self._should_use_official_mcp(account) and not env:
            try:
                entry = self._mcp_ensure_session(
                    account=account,
                    session_name=session_name,
                    gpu=gpu,
                    high_mem=high_mem,
                    auto_create=auto_create,
                )
                client = self._get_mcp_client(account)
                out = client.execute_code(
                    code=code,
                    session=str(entry["mcp_session"]),
                    timeout_sec=max(30.0, float(timeout_sec)),
                )
                exec_err = out.get("executionError")
                err_text = ""
                if isinstance(exec_err, dict):
                    err_text = str(exec_err.get("value") or exec_err.get("name") or json.dumps(exec_err, ensure_ascii=False))
                elif exec_err:
                    err_text = str(exec_err)
                return {
                    "ok": not bool(err_text),
                    "stdout": str(out.get("stdout") or ""),
                    "stderr": str(out.get("stderr") or ""),
                    "result": str(out.get("result") or ""),
                    "error": err_text,
                    "output_truncated": bool(out.get("outputTruncated", False)),
                    "backend": "official_mcp",
                    "runtime_name": entry["runtime_name"],
                }
            except ColabMCPError as exc:
                if not self._is_mcp_fallback_error(exc):
                    raise BridgeAdapterError(str(exc), code=exc.code, details=exc.details) from exc

        res = self._call(
            "exec_code",
            {
                "account": account,
                "session_name": session_name,
                "code": code,
                "gpu": gpu,
                "high_mem": high_mem,
                "auto_create": auto_create,
                "timeout_sec": timeout_sec,
                "env": env or None,
            },
            timeout_sec=timeout_sec + 20.0,
        )
        return res if isinstance(res, dict) else {}

    def exec_file(
        self,
        *,
        account: str,
        session_name: str,
        local_path: str,
        gpu: Optional[str] = None,
        high_mem: bool = False,
        auto_create: bool = False,
        timeout_sec: float = 180.0,
        env: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        res = self._call(
            "exec_file",
            {
                "account": account,
                "session_name": session_name,
                "local_path": str(Path(local_path).resolve()),
                "gpu": gpu,
                "high_mem": high_mem,
                "auto_create": auto_create,
                "timeout_sec": timeout_sec,
                "env": env or None,
            },
            timeout_sec=timeout_sec + 25.0,
        )
        return res if isinstance(res, dict) else {}

    def adopt_runtime(
        self,
        *,
        account: str,
        session_name: str,
        gpu: str = "T4",
    ) -> Dict[str, Any]:
        res = self._call(
            "adopt_runtime",
            {"account": account, "session_name": session_name, "gpu": gpu},
            timeout_sec=45.0,
        )
        return res if isinstance(res, dict) else {"adopted": False}

    def probe_account_eligibility(self, account: str, gpu: str = "T4") -> Dict[str, Any]:
        res = self._call(
            "probe_account_eligibility",
            {"account": account, "gpu": gpu},
            timeout_sec=20.0,
        )
        return res if isinstance(res, dict) else {"ok": False, "gpu_eligible": True, "assignments_count": 0}

    def login_start(self, account_hint: Optional[str] = None, label: Optional[str] = None) -> Dict[str, Any]:
        res = self._call(
            "login_start",
            {"account_hint": account_hint, "label": label, "open_browser": True},
            timeout_sec=30.0,
        )
        return res if isinstance(res, dict) else {}

    def login_finish(
        self,
        flow_id: str,
        code: str,
        account: Optional[str] = None,
        label: Optional[str] = None,
    ) -> Dict[str, Any]:
        res = self._call(
            "login_finish",
            {"flow_id": flow_id, "code": code, "account": account, "label": label},
            timeout_sec=60.0,
        )
        return res if isinstance(res, dict) else {}
