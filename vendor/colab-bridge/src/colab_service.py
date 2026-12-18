"""Core multi-account Colab runtime, execution, concurrency, and file transfer service."""

from __future__ import annotations

import base64
import concurrent.futures
import contextlib
import logging
import os
import queue
import random
import re
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import html2text
import nbformat
import requests
from colab_cli.client import (
    Client,
    ColabRequestError,
    Prod,
    Shape,
    TooManyAssignmentsError,
    shape_display_label,
)
from colab_cli.contents import ContentsClient
from colab_cli.runtime import ColabRuntime
from colab_cli.utils import get_status_code
from nbformat.v4 import new_output

try:
    from .auth_manager import AuthManager
    from .colab_v1beta import ColabV1BetaClient, ColabV1BetaError, V1BetaSpecKey
    from .models import (
        AccountAuthError,
        AccountNotFoundError,
        AccountRecord,
        BridgeConfig,
        ColabBridgeError,
        ExecutionResult,
        PendingAssignRecord,
        SessionNotFoundError,
        SessionRecord,
        parse_iso_datetime,
        utc_now_iso,
    )
    from .router import (
        HIGH_COST_GPUS,
        AccountRouter,
        classify_error_for_failover,
        compute_cooldown_expiry,
        hardware_bucket_for_accelerator,
        normalize_hardware,
    )
    from .storage import (
        BridgePaths,
        StateRepository,
        TokenStore,
        atomic_write_bytes,
        atomic_write_json,
        safe_join_under,
        sanitize_filename,
        validate_account_name,
    )
except (ImportError, ValueError):
    from auth_manager import AuthManager
    from colab_v1beta import ColabV1BetaClient, ColabV1BetaError, V1BetaSpecKey
    from models import (
        AccountAuthError,
        AccountNotFoundError,
        AccountRecord,
        BridgeConfig,
        ColabBridgeError,
        ExecutionResult,
        PendingAssignRecord,
        SessionNotFoundError,
        SessionRecord,
        parse_iso_datetime,
        utc_now_iso,
    )
    from router import (
        HIGH_COST_GPUS,
        AccountRouter,
        classify_error_for_failover,
        compute_cooldown_expiry,
        hardware_bucket_for_accelerator,
        normalize_hardware,
    )
    from storage import (
        BridgePaths,
        StateRepository,
        TokenStore,
        atomic_write_bytes,
        atomic_write_json,
        safe_join_under,
        sanitize_filename,
        validate_account_name,
    )


logger = logging.getLogger("colab_bridge.service")

ANSI_ESCAPE_RE = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")
ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _strip_ansi(text: str) -> str:
    return ANSI_ESCAPE_RE.sub("", text or "")


def _build_env_prelude(env: Optional[Dict[str, str]]) -> str:
    if not env:
        return ""
    lines = ["import os"]
    for key, value in env.items():
        if not ENV_KEY_RE.fullmatch(str(key)):
            raise ColabBridgeError(
                f"Invalid environment variable name: {key!r}",
                code="INVALID_ENV_KEY",
            )
        lines.append(f"os.environ[{str(key)!r}] = {str(value)!r}")
    return "\n".join(lines) + "\n"


def _find_future_insert_offset(code: str) -> int:
    """Return index in splitlines(keepends=True) right after top-level __future__ imports."""
    lines = code.splitlines(keepends=True)
    idx = 0
    total = len(lines)
    doc_seen = False
    last_future_end = 0

    while idx < total:
        stripped = lines[idx].strip()
        if not stripped or stripped.startswith("#"):
            idx += 1
            continue

        if not doc_seen and stripped.startswith(('"""', "'''")):
            quote = stripped[:3]
            rest = stripped[3:]
            if rest.endswith(quote) and len(rest) >= 3:
                idx += 1
            else:
                idx += 1
                while idx < total:
                    if quote in lines[idx]:
                        idx += 1
                        break
                    idx += 1
            doc_seen = True
            continue

        doc_seen = True
        if stripped.startswith("from __future__ import"):
            idx += 1
            if "(" in stripped and ")" not in stripped:
                while idx < total:
                    if ")" in lines[idx]:
                        idx += 1
                        break
                    idx += 1
            last_future_end = idx
            continue

        break

    return last_future_end


def _inject_env_prelude(code: str, env: Optional[Dict[str, str]]) -> str:
    """Inject os.environ prelude after any top-level `from __future__` imports."""
    prelude = _build_env_prelude(env)
    if not prelude:
        return code
    insert_line = _find_future_insert_offset(code)
    if insert_line <= 0:
        return f"{prelude}{code}"
    lines = code.splitlines(keepends=True)
    head = "".join(lines[:insert_line])
    if head and not head.endswith("\n"):
        head += "\n"
    tail = "".join(lines[insert_line:])
    return f"{head}{prelude}{tail}"


def _render_display_text(data: Dict[str, Any]) -> Optional[str]:
    if not isinstance(data, dict):
        return None
    if "text/markdown" in data:
        val = data["text/markdown"]
        return "".join(val) if isinstance(val, list) else str(val)
    if "text/plain" in data:
        val = data["text/plain"]
        return "".join(val) if isinstance(val, list) else str(val)
    if "text/html" in data:
        val = data["text/html"]
        html_str = "".join(val) if isinstance(val, list) else str(val)
        converter = html2text.HTML2Text()
        converter.ignore_links = False
        return converter.handle(html_str).strip()
    return None


def _shape_value_to_label(machine_shape: Any) -> str:
    if machine_shape in (Shape.HIGH_RAM, "HIGH_RAM", "High-RAM", 1):
        return "High-RAM"
    return shape_display_label(machine_shape)


def _variant_to_str(variant: Any) -> str:
    if hasattr(variant, "name"):
        return str(variant.name)
    return str(variant)


def _accelerator_to_str(accelerator: Any) -> str:
    if hasattr(accelerator, "value"):
        return str(accelerator.value)
    return str(accelerator)


def _save_outputs_to_notebook_cell(outputs: List[Dict[str, Any]], cell: Any) -> None:
    if not hasattr(cell, "outputs"):
        cell.outputs = []
    else:
        cell.outputs.clear()
    for out in outputs:
        otype = out.get("output_type")
        if otype == "stream":
            cell.outputs.append(
                new_output(
                    output_type="stream",
                    name=out.get("name", "stdout"),
                    text=out.get("text", ""),
                )
            )
        elif "data" in out:
            cell.outputs.append(
                new_output(
                    output_type=otype or "display_data",
                    data=out["data"],
                    metadata=out.get("metadata", {}),
                )
            )
        elif otype == "error":
            cell.outputs.append(
                new_output(
                    output_type="error",
                    ename=out.get("ename", "Error"),
                    evalue=out.get("evalue", ""),
                    traceback=out.get("traceback", []),
                )
            )


class _SessionTarget:
    """Minimal adapter satisfying colab_cli.contents.ContentsClient(session_state)."""

    def __init__(self, url: str, token: str) -> None:
        self.url = url
        self.token = token


_TRANSIENT_TRANSPORT_TOKENS = (
    "proxyerror",
    "unable to connect to proxy",
    "remotedisconnected",
    "connection aborted",
    "connection reset by peer",
    "connection broken",
    "connecttimeout",
    "newconnectionerror",
    "max retries exceeded with url",
)


def _is_transient_transport_error(exc: Exception) -> bool:
    """Identify transient proxy/socket connection failures safe to retry after pool reset.

    Explicitly excludes Colab HTTP business errors (ColabRequestError / 412 / 503) and
    bare ReadTimeout / TimeoutError (which may have already succeeded server-side).
    """
    if isinstance(exc, (ColabRequestError, TooManyAssignmentsError, ColabBridgeError, AccountAuthError)):
        return False
    if isinstance(
        exc,
        (
            requests.exceptions.ProxyError,
            requests.exceptions.ConnectionError,
            requests.exceptions.ConnectTimeout,
            requests.exceptions.ChunkedEncodingError,
            ConnectionResetError,
            BrokenPipeError,
        ),
    ):
        return True
    msg = str(exc).lower()
    return any(tok in msg for tok in _TRANSIENT_TRANSPORT_TOKENS)


def _close_client_safely(client: Any) -> None:
    """Close underlying HTTP connection pool on a Colab Client so stale proxy sockets are dropped."""
    for attr in ("session", "_session"):
        sess = getattr(client, attr, None)
        close_fn = getattr(sess, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()


class _JupyterKernelApi:
    """Lightweight Jupyter REST helper for orphan busy-kernel detection and interrupt."""

    def __init__(self, timeout_sec: float = 5.0) -> None:
        self.timeout_sec = timeout_sec

    @staticmethod
    def _headers(token: str) -> Dict[str, str]:
        return {
            "X-Colab-Client-Agent": "colab-cli",
            "X-Colab-Runtime-Proxy-Token": token,
        }

    def get_kernel_state(self, url: str, token: str, kernel_id: str) -> Optional[str]:
        endpoint = f"{url.rstrip('/')}/api/kernels/{kernel_id}"
        try:
            with requests.Session() as sess:
                resp = sess.get(endpoint, headers=self._headers(token), timeout=self.timeout_sec)
            if resp.status_code == 404:
                return "not_found"
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, dict):
                    state = data.get("execution_state")
                    return str(state) if state else None
        except Exception as exc:
            logger.debug("Kernel state check skipped for %s: %s", kernel_id, exc)
        return None

    def interrupt_kernel(self, url: str, token: str, kernel_id: str) -> None:
        endpoint = f"{url.rstrip('/')}/api/kernels/{kernel_id}/interrupt"
        with requests.Session() as sess:
            sess.post(endpoint, headers=self._headers(token), timeout=self.timeout_sec)


class ColabService:
    """High-level orchestrator for multi-account Google Colab execution & storage."""

    def __init__(
        self,
        paths: BridgePaths,
        repo: StateRepository,
        token_store: TokenStore,
        config: BridgeConfig,
        auth_manager: AuthManager,
        router: Optional[AccountRouter] = None,
        *,
        client_factory: Optional[Callable[[str], Any]] = None,
        runtime_factory: Optional[Callable[..., Any]] = None,
        contents_factory: Optional[Callable[[SessionRecord], Any]] = None,
        kernel_api_factory: Optional[Callable[[], Any]] = None,
        v1beta_client_factory: Optional[Callable[[str, str], Any]] = None,
    ) -> None:
        self.paths = paths
        self.repo = repo
        self.token_store = token_store
        self.config = config
        self.auth_manager = auth_manager
        self.router = router or AccountRouter()
        self._client_factory = client_factory or self._default_client_factory
        self._v1beta_client_factory = v1beta_client_factory or self._default_v1beta_client_factory
        self._runtime_factory = runtime_factory or self._default_runtime_factory
        self._contents_factory = contents_factory or self._default_contents_factory
        # Only enable live HTTP kernel REST checks by default when using real ColabRuntime
        self._kernel_api_factory = (
            kernel_api_factory
            if kernel_api_factory is not None
            else (_JupyterKernelApi if runtime_factory is None else None)
        )
        self._sleep: Callable[[float], None] = time.sleep

        self._lock = threading.RLock()
        self._session_locks: Dict[Tuple[str, str], threading.RLock] = {}
        self._busy_counts: Dict[str, int] = {}
        self._watchdog_stop = threading.Event()
        self._watchdog_thread: Optional[threading.Thread] = None

        # Bound colab_cli.Client.assign retry backoff well below the 180s MCP timeout.
        os.environ.setdefault("COLAB_CLI_ASSIGN_RETRIES", "1")
        os.environ.setdefault("COLAB_CLI_RETRY_BACKOFF", "5")

    def start_watchdog(self) -> None:
        """Start daemon watchdog thread that reaps idle Pro runtimes safely."""
        with self._lock:
            if self.config.pro_idle_ttl_sec <= 0:
                return
            if self._watchdog_thread is not None and self._watchdog_thread.is_alive():
                return
            self._watchdog_stop.clear()
            interval = max(10, int(self.config.watchdog_interval_sec))

            def _loop() -> None:
                while not self._watchdog_stop.wait(interval):
                    with contextlib.suppress(Exception):
                        self.reap_idle_pro_sessions()

            self._watchdog_thread = threading.Thread(
                target=_loop,
                name="colab-bridge-pro-watchdog",
                daemon=True,
            )
            self._watchdog_thread.start()

    def stop_watchdog(self, timeout: float = 2.0) -> None:
        """Stop the idle Pro runtime watchdog cleanly."""
        with self._lock:
            thread = self._watchdog_thread
            self._watchdog_stop.set()
            self._watchdog_thread = None
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)

    def reconcile_pending_assigns(
        self,
        *,
        now: Optional[datetime] = None,
        min_age_sec: float = 90.0,
    ) -> List[Dict[str, Any]]:
        """Reconcile stale pre-registered assigns against Colab so interrupted Pro assigns don't leak CCUs."""
        cur_now = now or datetime.now(timezone.utc)
        busy = self._busy_accounts_snapshot()
        reconciled: List[Dict[str, Any]] = []

        for pending in self.repo.list_pending_assigns():
            if pending.account in busy:
                continue
            created_dt = parse_iso_datetime(pending.created_at)
            if created_dt is not None and (cur_now - created_dt).total_seconds() < min_age_sec:
                continue
            try:
                client = self._client_factory(pending.account)
                list_fn = getattr(client, "list_assignments", None)
                if not callable(list_fn):
                    continue
                assignments = list_fn() or []
            except Exception as exc:
                logger.debug("Pending assign reconcile skipped for '%s': %s", pending.account, exc)
                continue

            local_by_ep = {s.endpoint: s for s in self.repo.list_sessions(pending.account)}
            target_acc = (pending.accelerator or "NONE").upper()
            target_rt_id = (pending.runtime_id or "").strip()
            matched = None
            if target_rt_id:
                for item in assignments:
                    if item.endpoint in local_by_ep:
                        continue
                    ep = str(getattr(item, "endpoint", "") or "")
                    if ep == target_rt_id or ep.endswith(f"/{target_rt_id}"):
                        matched = item
                        break
            if matched is None:
                for item in assignments:
                    if item.endpoint in local_by_ep:
                        continue
                    if _accelerator_to_str(getattr(item, "accelerator", "")).upper() == target_acc:
                        matched = item
                        break

            if matched is not None:
                proxy = matched.runtime_proxy_info
                exp_at = proxy.expires_at().isoformat() if hasattr(proxy, "expires_at") else None
                sess_name = pending.session_name
                if self.repo.get_session(pending.account, sess_name) is not None:
                    sess_name = f"s-{uuid.uuid4().hex[:8]}"
                record = SessionRecord(
                    account=pending.account,
                    session_name=sess_name,
                    endpoint=matched.endpoint,
                    notebook_hash=pending.notebook_hash or str(uuid.uuid4()),
                    url=proxy.url,
                    token=proxy.token,
                    token_expires_at=exp_at,
                    accelerator=_accelerator_to_str(getattr(matched, "accelerator", pending.accelerator)),
                    variant=_variant_to_str(getattr(matched, "variant", pending.variant)),
                    machine_shape=_shape_value_to_label(getattr(matched, "machine_shape", 0)),
                    created_at=pending.created_at,
                    last_used_at=pending.created_at,
                )
                self.repo.upsert_session(record)
                reconciled.append(
                    {
                        "account": pending.account,
                        "session_name": sess_name,
                        "endpoint": matched.endpoint,
                        "action": "adopted_orphan",
                    }
                )
            else:
                reconciled.append(
                    {
                        "account": pending.account,
                        "session_name": pending.session_name,
                        "action": "cleared_absent",
                    }
                )
            self.repo.remove_pending_assign(pending.account, pending.session_name)

        return reconciled

    def reap_idle_pro_sessions(self, *, now: Optional[datetime] = None) -> List[Dict[str, Any]]:
        """Unassign idle Pro sessions exceeding pro_idle_ttl_sec; never touches Free accounts."""
        ttl = int(self.config.pro_idle_ttl_sec)
        if ttl <= 0:
            return []
        cur_now = now or datetime.now(timezone.utc)
        with contextlib.suppress(Exception):
            self.reconcile_pending_assigns(now=cur_now)
        busy = self._busy_accounts_snapshot()
        reaped: List[Dict[str, Any]] = []

        for s in self.repo.list_sessions():
            acc = self.repo.get_account(s.account)
            if acc is None or acc.effective_tier != "pro":
                continue
            if s.account in busy:
                continue
            last_dt = parse_iso_datetime(s.last_used_at) or parse_iso_datetime(s.created_at)
            if last_dt is None:
                continue
            idle_sec = (cur_now - last_dt).total_seconds()
            if idle_sec < ttl:
                continue
            logger.warning(
                "Watchdog reaping idle Pro session '%s' on '%s' (idle %.1fs >= %ss)",
                s.session_name,
                s.account,
                idle_sec,
                ttl,
            )
            try:
                stopped = self.stop_runtime(account=s.account, session_name=s.session_name)
                reaped.append(
                    {
                        "account": s.account,
                        "session_name": s.session_name,
                        "idle_sec": round(idle_sec, 1),
                        "stopped": stopped.get("stopped", []),
                    }
                )
            except Exception as exc:
                logger.warning(
                    "Watchdog failed to stop idle Pro session '%s' on '%s': %s",
                    s.session_name,
                    s.account,
                    exc,
                )
        return reaped

    def _default_client_factory(self, account: str) -> Client:
        session = self.auth_manager.get_authorized_session(account)
        return Client(Prod(), session, logger=logger)

    def _default_v1beta_client_factory(self, account: str, quota_project: str) -> ColabV1BetaClient:
        session = self.auth_manager.get_authorized_session(account)
        return ColabV1BetaClient(session, quota_project=quota_project, sleep=self._sleep)

    def _get_v1beta_client(self, account: str) -> Optional[Any]:
        backend = (self.config.api_backend or "auto").strip().lower()
        if backend == "legacy":
            return None
        qp = (self.config.v1beta_quota_projects or {}).get(account.lower())
        if not qp:
            if backend == "v1beta":
                raise ColabBridgeError(
                    f"Account '{account}' has no v1beta_quota_projects entry configured for api_backend='v1beta'.",
                    code="V1BETA_QUOTA_PROJECT_MISSING",
                    details={"account": account},
                )
            return None
        return self._v1beta_client_factory(account, qp)

    def _call_client_with_transport_retry(
        self,
        account: str,
        fn: Callable[[Any], Any],
        *,
        max_retries: int = 2,
        base_delay: float = 1.0,
        op_name: str = "colab_api",
    ) -> Any:
        """Invoke a Colab client RPC with stale-pool teardown & backoff retry on proxy/socket drops."""
        attempt = 0
        while True:
            client = self._client_factory(account)
            try:
                return fn(client)
            except Exception as exc:
                _close_client_safely(client)
                if attempt >= max_retries or not _is_transient_transport_error(exc):
                    raise
                delay = min(15.0, base_delay * (2**attempt)) + random.uniform(0.0, 0.5)
                logger.warning(
                    "Transient transport error during %s on '%s' (attempt %d/%d): %s; rebuilding client in %.2fs",
                    op_name,
                    account,
                    attempt + 1,
                    max_retries + 1,
                    exc,
                    delay,
                )
                self._sleep(delay)
                attempt += 1

    @staticmethod
    def _default_runtime_factory(
        *,
        url: str,
        token: str,
        session_name: str,
        kernel_id: Optional[str],
        session_id: Optional[str],
        on_kernel_started: Optional[Callable[[str], None]],
        on_session_started: Optional[Callable[[str], None]],
    ) -> ColabRuntime:
        return ColabRuntime(
            url=url,
            token=token,
            session_name=session_name,
            kernel_id=kernel_id,
            session_id=session_id,
            on_kernel_started=on_kernel_started,
            on_session_started=on_session_started,
        )

    @staticmethod
    def _default_contents_factory(session: SessionRecord) -> ContentsClient:
        return ContentsClient(_SessionTarget(session.url, session.token))

    def _get_session_lock(self, account: str, session_name: str) -> threading.RLock:
        key = (account, session_name)
        with self._lock:
            lock = self._session_locks.get(key)
            if lock is None:
                lock = threading.RLock()
                self._session_locks[key] = lock
            return lock

    def _busy_accounts_snapshot(self) -> set[str]:
        with self._lock:
            return {acc for acc, cnt in self._busy_counts.items() if cnt > 0}

    @contextlib.contextmanager
    def _mark_account_busy(self, account: str):
        with self._lock:
            self._busy_counts[account] = self._busy_counts.get(account, 0) + 1
        try:
            yield
        finally:
            with self._lock:
                cur = self._busy_counts.get(account, 1) - 1
                if cur <= 0:
                    self._busy_counts.pop(account, None)
                else:
                    self._busy_counts[account] = cur

    # ------------------------------------------------------------------
    # Account Management & Usage
    # ------------------------------------------------------------------

    def list_accounts(self, refresh_usage: bool = False) -> Dict[str, Any]:
        self.repo.clear_expired_cooldowns()
        accounts = self.repo.list_accounts()
        default_acc = self.repo.get_default_account()
        sessions = self.repo.list_sessions()
        sessions_by_acc: Dict[str, int] = {}
        for s in sessions:
            sessions_by_acc[s.account] = sessions_by_acc.get(s.account, 0) + 1

        items: List[Dict[str, Any]] = []
        low_ccu_warnings: List[str] = []
        now = datetime.now(timezone.utc)
        threshold = float(self.config.pro_low_ccu_threshold)
        for acc in accounts:
            if refresh_usage:
                with contextlib.suppress(Exception):
                    self.get_usage(account=acc.account)
                    acc = self.repo.get_account(acc.account) or acc
            active_cd = {
                k: v
                for k, v in acc.cooldowns.items()
                if (dt := parse_iso_datetime(v)) is not None and dt > now
            }
            is_low_ccu = bool(
                acc.effective_tier == "pro"
                and acc.ccu_balance is not None
                and acc.ccu_balance < threshold
            )
            if is_low_ccu:
                low_ccu_warnings.append(
                    f"Pro account '{acc.account}' CCU balance ({acc.ccu_balance:.2f}) is below threshold ({threshold:.1f})."
                )
            items.append(
                {
                    "account": acc.account,
                    "email": acc.email,
                    "display_name": acc.display_name,
                    "label": acc.label,
                    "tier": acc.effective_tier,
                    "ccu_balance": acc.ccu_balance,
                    "consumption_rate_hourly": acc.consumption_rate_hourly,
                    "assignments_count": acc.assignments_count,
                    "local_sessions": sessions_by_acc.get(acc.account, 0),
                    "has_token": self.token_store.exists(acc.account),
                    "is_default": acc.account == default_acc,
                    "low_ccu_warning": is_low_ccu,
                    "cooldowns": active_cd,
                    "last_used_at": acc.last_used_at,
                }
            )
        return {
            "ok": True,
            "default_account": default_acc,
            "count": len(items),
            "low_ccu_threshold": threshold,
            "low_ccu_warnings": low_ccu_warnings,
            "accounts": items,
        }

    def set_default_account(self, account: str) -> Dict[str, Any]:
        account = validate_account_name(account)
        self.repo.set_default_account(account)
        return {"ok": True, "default_account": account}

    def get_usage(self, account: Optional[str] = None) -> Dict[str, Any]:
        accounts = self.repo.list_accounts()
        if account:
            account = validate_account_name(account)
            targets = [a for a in accounts if a.account == account]
            if not targets:
                raise AccountNotFoundError(account)
        else:
            targets = accounts
            if not targets:
                return {"ok": True, "accounts": [], "count": 0}

        results: List[Dict[str, Any]] = []
        for acc in targets:
            try:
                client = self._client_factory(acc.account)
                info = client.get_consumption_user_info()
                balance = float(info.paid_compute_units_balance)
                rate = float(info.consumption_rate_hourly)
                count = int(info.assignments_count)
                acc.ccu_balance = balance
                acc.consumption_rate_hourly = rate
                acc.assignments_count = count
                acc.tier = "pro" if balance > 0 else "free"
                acc.last_usage_checked_at = utc_now_iso()
                self.repo.upsert_account(acc, set_default_if_none=False)
                entry: Dict[str, Any] = {
                    "ok": True,
                    "account": acc.account,
                    "email": acc.email,
                    "tier": acc.effective_tier,
                    "ccu_balance": balance,
                    "consumption_rate_hourly": rate,
                    "assignments_count": count,
                }
                elig_probe = self.probe_account_eligibility(acc.account)
                if elig_probe.get("ok"):
                    entry["eligible_gpus"] = elig_probe.get("eligible_gpus", [])
                    entry["ineligible_gpus"] = elig_probe.get("ineligible_gpus", [])
                results.append(entry)
            except Exception as exc:
                results.append(
                    {
                        "ok": False,
                        "account": acc.account,
                        "email": acc.email,
                        "error": str(exc),
                    }
                )

        if account:
            return results[0]
        return {"ok": True, "count": len(results), "accounts": results}

    def probe_account_eligibility(
        self,
        account: str,
        *,
        gpu: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Zero-side-effect read-only preflight via GET /tun/m/ccu-info before /assign."""
        account = validate_account_name(account)
        gpu_want = (gpu or "").strip().upper()
        try:
            client = self._client_factory(account)
        except Exception as exc:
            return {"ok": False, "supported": False, "account": account, "error": str(exc)}

        issue_fn = getattr(client, "_issue_request", None)
        domain = getattr(client, "colab_domain", None)
        if not callable(issue_fn) or not domain:
            return {"ok": False, "supported": False, "account": account}

        try:
            from pydantic import BaseModel, ConfigDict

            class _RawCcuInfo(BaseModel):
                model_config = ConfigDict(extra="allow")

            raw_obj = issue_fn(f"{domain}/tun/m/ccu-info", schema=_RawCcuInfo)
            raw_d = raw_obj.model_dump() if hasattr(raw_obj, "model_dump") else {}
            elig_gpus = [str(g).upper() for g in (raw_d.get("eligibleGpus") or []) if g]
            inelig_gpus = [str(g).upper() for g in (raw_d.get("ineligibleGpus") or []) if g]
            assign_cnt = int(raw_d.get("assignmentsCount") or 0)
            bal = float(raw_d.get("currentBalance") or raw_d.get("paidComputeUnitsBalance") or 0.0)
            if not gpu_want or gpu_want in {"CPU", "NONE", "NULL"}:
                gpu_eligible = True
            elif elig_gpus or inelig_gpus:
                gpu_eligible = (gpu_want in elig_gpus) and (gpu_want not in inelig_gpus)
            else:
                gpu_eligible = True

            acc_rec = self.repo.get_account(account)
            if acc_rec is not None:
                acc_rec.assignments_count = assign_cnt
                if bal > 0:
                    acc_rec.ccu_balance = bal
                    acc_rec.tier = "pro"
                self.repo.upsert_account(acc_rec, set_default_if_none=False)

            return {
                "ok": True,
                "supported": True,
                "account": account,
                "gpu": gpu_want or "CPU",
                "eligible_gpus": elig_gpus,
                "ineligible_gpus": inelig_gpus,
                "gpu_eligible": gpu_eligible,
                "assignments_count": assign_cnt,
                "ccu_balance": bal,
            }
        except Exception as exc:
            return {"ok": False, "supported": True, "account": account, "error": str(exc)}

    def adopt_runtime(
        self,
        account: str,
        *,
        session_name: Optional[str] = None,
        gpu: Optional[str] = None,
        tpu: Optional[str] = None,
        high_mem: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Adopt an already-active remote Colab runtime (prevents timeout self-412 & Pro orphans)."""
        account = validate_account_name(account)
        acc_rec = self.repo.get_account(account)
        if acc_rec is None:
            return None
        try:
            client = self._client_factory(account)
        except Exception:
            return None
        list_fn = getattr(client, "list_assignments", None)
        if not callable(list_fn):
            return None

        hw_label, _, accelerator, shape = normalize_hardware(gpu=gpu, tpu=tpu, high_mem=high_mem)
        try:
            assignments = list_fn()
        except Exception:
            return None
        if not assignments:
            return None

        target_acc_str = "NONE" if hw_label == "CPU" else hw_label.upper()
        matched = None
        local_by_ep = {s.endpoint: s for s in self.repo.list_sessions(account)}
        for item in assignments:
            item_acc = _accelerator_to_str(getattr(item, "accelerator", "")).upper()
            if item_acc == target_acc_str:
                matched = item
                if item.endpoint not in local_by_ep:
                    break
        if matched is None:
            return None

        chosen_session = session_name
        existing_local = local_by_ep.get(matched.endpoint)
        if existing_local is not None:
            chosen_session = existing_local.session_name
        elif not chosen_session or self.repo.get_session(account, chosen_session) is not None:
            chosen_session = f"s-{uuid.uuid4().hex[:8]}"

        proxy = matched.runtime_proxy_info
        exp_at = proxy.expires_at().isoformat() if hasattr(proxy, "expires_at") else None
        resp_acc = _accelerator_to_str(getattr(matched, "accelerator", accelerator))
        resp_var = _variant_to_str(getattr(matched, "variant", ""))
        shape_label = _shape_value_to_label(getattr(matched, "machine_shape", shape or 0))
        now_iso = utc_now_iso()
        record = SessionRecord(
            account=account,
            session_name=chosen_session,
            endpoint=matched.endpoint,
            notebook_hash=existing_local.notebook_hash if existing_local else str(uuid.uuid4()),
            url=proxy.url,
            token=proxy.token,
            token_expires_at=exp_at,
            accelerator=resp_acc,
            variant=resp_var,
            machine_shape=shape_label,
            created_at=existing_local.created_at if existing_local else now_iso,
            last_used_at=now_iso,
        )
        self.repo.upsert_session(record)
        self._refresh_account_assignments_count(account, len(assignments))
        return {
            "ok": True,
            "adopted": True,
            "account": record.account,
            "session_name": record.session_name,
            "endpoint": record.endpoint,
            "hardware": "CPU" if record.accelerator == "NONE" else record.accelerator,
            "variant": record.variant,
            "machine_shape": record.machine_shape,
            "url": record.url,
            "token_expires_at": record.token_expires_at,
            "cost_guard": {
                "tier": acc_rec.effective_tier,
                "teardown_recommended": acc_rec.effective_tier == "pro",
                "idle_ttl_sec": self.config.pro_idle_ttl_sec if acc_rec.effective_tier == "pro" else None,
            },
            "failover_history": [],
        }

    @staticmethod
    def _is_adoptable_assign_error(exc: Exception) -> bool:
        if isinstance(exc, TimeoutError):
            return True
        if isinstance(exc, ColabV1BetaError):
            details.update(exc.to_details())
            r = (exc.reason or "").upper()
            if r == "NO_RUNTIMES":
                code = "NO_RUNTIMES"
            elif r == "QUOTA_EXCEEDED_USAGE_TIME" or exc.status == "RESOURCE_EXHAUSTED":
                code = "QUOTA_EXCEEDED"
            elif r == "TOO_MANY_ACTIVE_RUNTIMES":
                code = "TOO_MANY_ASSIGNMENTS"
            elif r == "DENYLISTED":
                code = "ACCOUNT_DENYLISTED"
            elif r in ("ACCESS_TOKEN_SCOPE_INSUFFICIENT",) or exc.status == "UNAUTHENTICATED":
                code = "NEED_AUTH"
            elif r in ("SERVICE_DISABLED", "USER_PROJECT_DENIED"):
                code = "V1BETA_SERVICE_DISABLED"
            else:
                code = "COLAB_API_ERROR"
            return ColabBridgeError(str(exc), code=code, details=details)
        if isinstance(exc, ColabRequestError):
            status = get_status_code(exc)
            if status in (502, 503, 504):
                return True
        msg = str(exc).lower()
        return any(tok in msg for tok in ("timed out", "timeout", "rpc_timeout", "502", "503", "504", "connection"))

    def snipe_runtime(
        self,
        *,
        account: Optional[str] = None,
        session_name: Optional[str] = None,
        gpu: Optional[str] = None,
        tpu: Optional[str] = None,
        high_mem: bool = False,
        auto_failover: bool = True,
        fallback_gpus: Optional[List[str]] = None,
        max_rounds: int = 4,
        retry_schedule_sec: Optional[Sequence[float]] = None,
        wait_timeout_sec: int = 0,
        wait_interval_sec: float = 60.0,
    ) -> Dict[str, Any]:
        """Battle-tested multi-round GPU sniping modeled on 30d8b257; Pro accounts default to L4."""
        eff_gpu = gpu
        if not eff_gpu and not tpu:
            if account:
                acc_rec = self.repo.get_account(validate_account_name(account))
                if acc_rec is not None and acc_rec.effective_tier == "pro":
                    eff_gpu = "L4"
            elif self.config.routing_policy == "pro_first":
                eff_gpu = "L4"
            else:
                eff_gpu = "T4"
        return self.create_runtime(
            account=account,
            session_name=session_name,
            gpu=eff_gpu,
            tpu=tpu,
            high_mem=high_mem,
            auto_failover=auto_failover,
            fallback_gpus=fallback_gpus,
            snipe_rounds=max(1, int(max_rounds)),
            retry_schedule_sec=retry_schedule_sec,
            wait_timeout_sec=wait_timeout_sec,
            wait_interval_sec=wait_interval_sec,
        )

    # ------------------------------------------------------------------
    # Runtime Lifecycle & Sync
    # ------------------------------------------------------------------

    def _record_account_cooldown(self, account: str, kind: str, bucket: str) -> str:
        exp = compute_cooldown_expiry(kind, self.config.cooldown_seconds)
        self.repo.record_cooldown(account, bucket, exp)
        return exp

    def _refresh_account_assignments_count(self, account: str, count: int) -> None:
        acc = self.repo.get_account(account)
        if acc is not None:
            acc.assignments_count = count
            self.repo.upsert_account(acc, set_default_if_none=False)

    def create_runtime(
        self,
        *,
        account: Optional[str] = None,
        session_name: Optional[str] = None,
        gpu: Optional[str] = None,
        tpu: Optional[str] = None,
        high_mem: bool = False,
        auto_failover: bool = True,
        fallback_gpus: Optional[List[str]] = None,
        snipe_rounds: int = 1,
        retry_schedule_sec: Optional[Sequence[float]] = None,
        probe_eligibility: bool = True,
        adopt_existing: bool = True,
        wait_timeout_sec: int = 0,
        wait_interval_sec: float = 60.0,
    ) -> Dict[str, Any]:
        rounds_cap = max(1, int(snipe_rounds))
        wait_budget = max(0.0, float(wait_timeout_sec or 0))
        wait_step = max(0.005, float(wait_interval_sec or 60.0))
        started_ts = time.monotonic()
        deadline_ts = started_ts + wait_budget if wait_budget > 0 else 0.0
        default_sched = (
            (15.0, 25.0, 45.0, 75.0, 90.0)
            if (gpu or "").strip().upper() in {"L4", "G4", "A100", "H100"}
            else (4.0, 6.0, 9.0, 12.0)
        )
        sched = tuple(float(x) for x in (retry_schedule_sec if retry_schedule_sec is not None else default_sched))

        last_outer_err: Optional[Exception] = None
        r_idx = 0
        while True:
            r_idx += 1
            now_ts = time.monotonic()
            has_more_rounds = (now_ts < deadline_ts) if wait_budget > 0 else (r_idx < rounds_cap)
            try:
                res = self._create_runtime_once(
                    account=account,
                    session_name=session_name,
                    gpu=gpu,
                    tpu=tpu,
                    high_mem=high_mem,
                    auto_failover=auto_failover,
                    fallback_gpus=fallback_gpus,
                    probe_eligibility=probe_eligibility,
                    adopt_existing=adopt_existing,
                    record_rate_limit_cooldown=(not has_more_rounds),
                )
                if rounds_cap > 1 or wait_budget > 0:
                    res["snipe_rounds_used"] = r_idx
                if wait_budget > 0:
                    res["waited_sec"] = round(time.monotonic() - started_ts, 2)
                return res
            except ColabBridgeError as exc:
                last_outer_err = exc
                if (not has_more_rounds) or exc.code in {
                    "ACCOUNT_NOT_FOUND",
                    "SESSION_EXISTS",
                    "INVALID_HARDWARE_REQUEST",
                    "LOW_CCU_PROTECTION",
                    "NEED_AUTH",
                    "ACCOUNT_DENYLISTED",
                    "V1BETA_SERVICE_DISABLED",
                    "V1BETA_QUOTA_PROJECT_MISSING",
                }:
                    raise
                if wait_budget > 0:
                    remaining = deadline_ts - time.monotonic()
                    if remaining <= 0:
                        raise
                    sleep_sec = min(remaining, max(0.005, wait_step * random.uniform(0.9, 1.1)))
                else:
                    base_wait = sched[min(r_idx - 1, len(sched) - 1)] if sched else 4.0
                    sleep_sec = max(0.005, base_wait * random.uniform(0.85, 1.15))
                time.sleep(sleep_sec)
        assert last_outer_err is not None
        raise last_outer_err

    def _create_runtime_once(
        self,
        *,
        account: Optional[str] = None,
        session_name: Optional[str] = None,
        gpu: Optional[str] = None,
        tpu: Optional[str] = None,
        high_mem: bool = False,
        auto_failover: bool = True,
        fallback_gpus: Optional[List[str]] = None,
        probe_eligibility: bool = True,
        adopt_existing: bool = True,
        record_rate_limit_cooldown: bool = True,
    ) -> Dict[str, Any]:
        if fallback_gpus and not tpu:
            gpu_chain: List[Optional[str]] = []
            for item in [gpu, *fallback_gpus]:
                norm_item = (item or "").strip().upper() or None
                if norm_item not in gpu_chain:
                    gpu_chain.append(norm_item)
            if len(gpu_chain) > 1:
                fallback_attempts: List[Dict[str, Any]] = []
                last_err: Optional[Exception] = None
                for pos, target_gpu in enumerate(gpu_chain):
                    try:
                        res = self._create_runtime_single_hw(
                            account=account,
                            session_name=session_name,
                            gpu=target_gpu,
                            tpu=None,
                            high_mem=high_mem,
                            auto_failover=auto_failover,
                            probe_eligibility=probe_eligibility,
                            adopt_existing=adopt_existing,
                            record_rate_limit_cooldown=record_rate_limit_cooldown,
                        )
                        if pos > 0:
                            res["hardware_fallback"] = {
                                "requested_gpu": gpu_chain[0],
                                "selected_gpu": target_gpu or "CPU",
                                "attempts": fallback_attempts,
                            }
                        return res
                    except ColabBridgeError as exc:
                        last_err = exc
                        # Do not mask hard client/auth/capacity-slot errors with GPU downgrade.
                        if exc.code in {
                            "NEED_AUTH",
                            "ACCOUNT_NOT_FOUND",
                            "SESSION_EXISTS",
                            "INVALID_HARDWARE_REQUEST",
                            "TOO_MANY_ASSIGNMENTS",
                        }:
                            raise
                        fallback_attempts.append(
                            {
                                "gpu": target_gpu or "CPU",
                                "code": exc.code,
                                "message": exc.message,
                            }
                        )
                        if pos == len(gpu_chain) - 1:
                            raise
                if last_err is not None:
                    raise last_err

        return self._create_runtime_single_hw(
            account=account,
            session_name=session_name,
            gpu=gpu,
            tpu=tpu,
            high_mem=high_mem,
            auto_failover=auto_failover,
            probe_eligibility=probe_eligibility,
            adopt_existing=adopt_existing,
            record_rate_limit_cooldown=record_rate_limit_cooldown,
        )

    def _create_runtime_single_hw(
        self,
        *,
        account: Optional[str] = None,
        session_name: Optional[str] = None,
        gpu: Optional[str] = None,
        tpu: Optional[str] = None,
        high_mem: bool = False,
        auto_failover: bool = True,
        probe_eligibility: bool = True,
        adopt_existing: bool = True,
        record_rate_limit_cooldown: bool = True,
    ) -> Dict[str, Any]:
        self.repo.clear_expired_cooldowns()
        hw_label, variant, accelerator, shape = normalize_hardware(gpu=gpu, tpu=tpu, high_mem=high_mem)
        bucket = hardware_bucket_for_accelerator(accelerator.value)

        explicit_acc = validate_account_name(account) if account else None
        accounts = self.repo.list_accounts()
        default_acc = self.repo.get_default_account()

        candidates = self.router.select_candidates(
            accounts,
            explicit_account=explicit_acc,
            default_account=default_acc,
            hardware_bucket=bucket,
            high_mem=high_mem,
            busy_accounts=self._busy_accounts_snapshot(),
            policy=self.config.routing_policy,
            pro_low_ccu_threshold=self.config.pro_low_ccu_threshold,
        )

        threshold = float(self.config.pro_low_ccu_threshold)
        if explicit_acc is None and bucket in HIGH_COST_GPUS and self.config.heavy_gpu_block_on_low_ccu:
            pro_cands = [c for c in candidates if c.effective_tier == "pro"]
            if pro_cands and all(
                c.ccu_balance is not None and c.ccu_balance < threshold for c in pro_cands
            ):
                raise ColabBridgeError(
                    (
                        f"Auto-routing blocked for high-cost GPU '{bucket}': all Pro accounts are below "
                        f"low-CCU threshold ({threshold:.1f}). Explicitly pass account or downgrade to L4/T4."
                    ),
                    code="LOW_CCU_PROTECTION",
                    details={"hardware": bucket, "threshold": threshold},
                )

        failover_history: List[Dict[str, Any]] = []
        last_error: Optional[Exception] = None

        for idx, cand in enumerate(candidates):
            chosen_session = session_name or f"s-{uuid.uuid4().hex[:8]}"
            if explicit_acc is not None:
                existing = self.repo.get_session(cand.account, chosen_session)
                if existing is not None and session_name:
                    raise ColabBridgeError(
                        f"Session '{chosen_session}' already exists on account '{cand.account}'.",
                        code="SESSION_EXISTS",
                        details={"account": cand.account, "session_name": chosen_session},
                    )
            else:
                while self.repo.get_session(cand.account, chosen_session) is not None:
                    chosen_session = f"s-{uuid.uuid4().hex[:8]}"

            v1beta_client = self._get_v1beta_client(cand.account)
            v1beta_active = v1beta_client is not None
            v1beta_spec = V1BetaSpecKey.from_colab_bridge(hw_label, high_mem=high_mem) if v1beta_active else None

            if probe_eligibility and hw_label != "CPU":
                v1beta_checked = False
                if v1beta_active and v1beta_spec is not None:
                    try:
                        specs = v1beta_client.list_specs()
                        match_spec = next(
                            (
                                s
                                for s in specs
                                if s.key.accelerator.upper() == v1beta_spec.accelerator.upper()
                                and s.key.shape == v1beta_spec.shape
                            ),
                            None,
                        )
                        v1beta_checked = True
                        if match_spec is not None and not match_spec.eligible:
                            inelig_exc = ColabBridgeError(
                                f"Account '{cand.account}' is currently ineligible for {hw_label} per v1beta runtimespecs.",
                                code="GPU_INELIGIBLE",
                                details={"account": cand.account, "hardware": hw_label, "backend": "v1beta"},
                            )
                            last_error = inelig_exc
                            exp_iso = (
                                self._record_account_cooldown(cand.account, "rate_limit", bucket)
                                if record_rate_limit_cooldown
                                else utc_now_iso()
                            )
                            failover_history.append(
                                {
                                    "account": cand.account,
                                    "reason": "gpu_ineligible",
                                    "cooldown_bucket": bucket,
                                    "cooldown_until": exp_iso,
                                    "message": inelig_exc.message,
                                }
                            )
                            if explicit_acc is not None or not auto_failover or idx == len(candidates) - 1:
                                raise inelig_exc
                            continue
                    except ColabV1BetaError as vb_exc:
                        if (
                            (self.config.api_backend or "auto") == "auto"
                            and vb_exc.reason in ("SERVICE_DISABLED", "USER_PROJECT_DENIED")
                        ):
                            logger.info(
                                "v1beta runtimespecs disabled for '%s' (%s); falling back to legacy colab_cli backend.",
                                cand.account,
                                vb_exc.reason,
                            )
                            v1beta_active = False
                        else:
                            raise self._wrap_error(vb_exc, account=cand.account, failover_history=failover_history) from vb_exc

                if not v1beta_checked:
                    probe = self.probe_account_eligibility(cand.account, gpu=hw_label)
                    if probe.get("ok"):
                        if not probe.get("gpu_eligible", True):
                            inelig_exc = ColabBridgeError(
                                f"Account '{cand.account}' is currently ineligible for {hw_label} per ccu-info.",
                                code="GPU_INELIGIBLE",
                                details={"account": cand.account, "hardware": hw_label, "probe": probe},
                            )
                            last_error = inelig_exc
                            exp_iso = (
                                self._record_account_cooldown(cand.account, "rate_limit", bucket)
                                if record_rate_limit_cooldown
                                else utc_now_iso()
                            )
                            failover_history.append(
                                {
                                    "account": cand.account,
                                    "reason": "gpu_ineligible",
                                    "cooldown_bucket": bucket,
                                    "cooldown_until": exp_iso,
                                    "message": inelig_exc.message,
                                }
                            )
                            if explicit_acc is not None or not auto_failover or idx == len(candidates) - 1:
                                raise inelig_exc
                            continue
                        if int(probe.get("assignments_count") or 0) > 0 and adopt_existing:
                            adopted = self.adopt_runtime(
                                cand.account,
                                session_name=chosen_session,
                                gpu=gpu,
                                tpu=tpu,
                                high_mem=high_mem,
                            )
                            if adopted is not None:
                                adopted["failover_history"] = failover_history
                                return adopted

            notebook_hash = uuid.uuid4()
            req_id = str(uuid.uuid4())
            rt_id = f"cb-{uuid.uuid4().hex[:10]}" if v1beta_active else None
            pending_rec = PendingAssignRecord(
                account=cand.account,
                session_name=chosen_session,
                notebook_hash=str(notebook_hash),
                accelerator="NONE" if hw_label == "CPU" else hw_label,
                variant=_variant_to_str(variant),
                machine_shape=_shape_value_to_label(shape if shape is not None else 0),
                created_at=utc_now_iso(),
                request_id=req_id,
                runtime_id=rt_id,
            )
            self.repo.upsert_pending_assign(pending_rec)
            used_backend = "legacy"
            try:
                if v1beta_active and v1beta_spec is not None:
                    try:
                        v1_rt = v1beta_client.create_runtime(
                            v1beta_spec,
                            runtime_id=rt_id,
                            request_id=req_id,
                        )
                        used_backend = "v1beta"
                        endpoint_val = v1_rt.endpoint
                        proxy_url = v1_rt.url
                        proxy_token = v1_rt.token
                        exp_at = v1_rt.expire_time.isoformat() if v1_rt.expire_time else None
                        resp_acc = v1_rt.accelerator
                        resp_var = v1_rt.variant
                        shape_label = v1_rt.machine_shape
                    except ColabV1BetaError as vb_exc:
                        if (
                            (self.config.api_backend or "auto") == "auto"
                            and vb_exc.reason in ("SERVICE_DISABLED", "USER_PROJECT_DENIED")
                        ):
                            logger.info(
                                "v1beta create_runtime disabled for '%s' (%s); falling back to legacy colab_cli.",
                                cand.account,
                                vb_exc.reason,
                            )
                            v1beta_active = False
                        else:
                            raise

                if not v1beta_active:
                    resp = self._call_client_with_transport_retry(
                        cand.account,
                        lambda c: c.assign(
                            notebook_hash,
                            variant=variant,
                            accelerator=accelerator,
                            shape=shape,
                        ),
                        max_retries=2,
                        base_delay=1.0,
                        op_name="assign",
                    )
                    proxy = resp.runtime_proxy_info
                    endpoint_val = resp.endpoint
                    proxy_url = proxy.url
                    proxy_token = proxy.token
                    exp_at = proxy.expires_at().isoformat() if hasattr(proxy, "expires_at") else None
                    resp_acc = _accelerator_to_str(getattr(resp, "accelerator", accelerator))
                    resp_var = _variant_to_str(getattr(resp, "variant", variant))
                    shape_label = _shape_value_to_label(shape if shape is not None else getattr(resp, "machine_shape", 0))

                now_iso = utc_now_iso()
                record = SessionRecord(
                    account=cand.account,
                    session_name=chosen_session,
                    endpoint=endpoint_val,
                    notebook_hash=str(notebook_hash),
                    url=proxy_url,
                    token=proxy_token,
                    token_expires_at=exp_at,
                    accelerator=resp_acc,
                    variant=resp_var,
                    machine_shape=shape_label,
                    created_at=now_iso,
                    last_used_at=now_iso,
                )
                self.repo.upsert_session(record)
                self.repo.remove_pending_assign(cand.account, chosen_session)
                cand.last_used_at = now_iso
                cand.assignments_count = max(0, cand.assignments_count + 1)
                self.repo.upsert_account(cand, set_default_if_none=False)

                warnings: List[str] = []
                if (
                    cand.effective_tier == "pro"
                    and cand.ccu_balance is not None
                    and cand.ccu_balance < threshold
                ):
                    warnings.append(
                        f"Pro account '{cand.account}' CCU balance ({cand.ccu_balance:.2f}) is below threshold ({threshold:.1f})."
                    )

                res_payload: Dict[str, Any] = {
                    "ok": True,
                    "api_backend": used_backend,
                    "account": record.account,
                    "session_name": record.session_name,
                    "endpoint": record.endpoint,
                    "hardware": "CPU" if record.accelerator == "NONE" else record.accelerator,
                    "variant": record.variant,
                    "machine_shape": record.machine_shape,
                    "url": record.url,
                    "token_expires_at": record.token_expires_at,
                    "cost_guard": {
                        "tier": cand.effective_tier,
                        "teardown_recommended": cand.effective_tier == "pro",
                        "idle_ttl_sec": self.config.pro_idle_ttl_sec if cand.effective_tier == "pro" else None,
                    },
                    "failover_history": failover_history,
                }
                if warnings:
                    res_payload["warnings"] = warnings
                return res_payload
            except Exception as exc:
                is_ambiguous = self._is_adoptable_assign_error(exc)
                if adopt_existing and is_ambiguous:
                    adopted = self.adopt_runtime(
                        cand.account,
                        session_name=chosen_session,
                        gpu=gpu,
                        tpu=tpu,
                        high_mem=high_mem,
                    )
                    if adopted is not None:
                        self.repo.remove_pending_assign(cand.account, chosen_session)
                        adopted["failover_history"] = failover_history
                        return adopted
                if not is_ambiguous:
                    self.repo.remove_pending_assign(cand.account, chosen_session)

                last_error = exc
                classified = classify_error_for_failover(exc, hardware_bucket=bucket)
                if classified:
                    kind, cd_bucket = classified
                    if kind == "forbidden_transient":
                        self.repo.remove_session(cand.account, chosen_session)
                    should_cd = not (kind == "rate_limit" and not record_rate_limit_cooldown)
                    exp_iso = (
                        self._record_account_cooldown(cand.account, kind, cd_bucket)
                        if should_cd
                        else utc_now_iso()
                    )
                    failover_history.append(
                        {
                            "account": cand.account,
                            "reason": kind,
                            "cooldown_bucket": cd_bucket,
                            "cooldown_until": exp_iso,
                            "message": str(exc),
                        }
                    )
                if explicit_acc is not None or not auto_failover or not classified or idx == len(candidates) - 1:
                    raise self._wrap_error(exc, account=cand.account, failover_history=failover_history) from exc

        assert last_error is not None
        raise self._wrap_error(last_error, failover_history=failover_history)

    def _wrap_error(
        self,
        exc: Exception,
        *,
        account: Optional[str] = None,
        failover_history: Optional[List[Dict[str, Any]]] = None,
    ) -> ColabBridgeError:
        if isinstance(exc, ColabBridgeError):
            if failover_history:
                exc.details["failover_history"] = failover_history
            return exc
        details: Dict[str, Any] = {}
        if account:
            details["account"] = account
        if failover_history:
            details["failover_history"] = failover_history
        if isinstance(exc, TooManyAssignmentsError):
            return ColabBridgeError(
                f"Account '{account}' has reached the maximum number of active Colab runtimes (HTTP 412).",
                code="TOO_MANY_ASSIGNMENTS",
                details=details,
            )
        if isinstance(exc, ColabV1BetaError):
            details.update(exc.to_details())
            r = (exc.reason or "").upper()
            if r == "NO_RUNTIMES":
                code = "NO_RUNTIMES"
            elif r == "QUOTA_EXCEEDED_USAGE_TIME" or exc.status == "RESOURCE_EXHAUSTED":
                code = "QUOTA_EXCEEDED"
            elif r == "TOO_MANY_ACTIVE_RUNTIMES":
                code = "TOO_MANY_ASSIGNMENTS"
            elif r == "DENYLISTED":
                code = "ACCOUNT_DENYLISTED"
            elif r in ("ACCESS_TOKEN_SCOPE_INSUFFICIENT",) or exc.status == "UNAUTHENTICATED":
                code = "NEED_AUTH"
            elif r in ("SERVICE_DISABLED", "USER_PROJECT_DENIED"):
                code = "V1BETA_SERVICE_DISABLED"
            else:
                code = "COLAB_API_ERROR"
            return ColabBridgeError(str(exc), code=code, details=details)
        if isinstance(exc, ColabRequestError):
            status = get_status_code(exc)
            details["status_code"] = status
            if status == 429:
                code = "QUOTA_EXCEEDED"
            elif status == 401:
                code = "NEED_AUTH"
            elif status == 403:
                code = "FORBIDDEN_TRANSIENT"
            else:
                code = "COLAB_API_ERROR"
            return ColabBridgeError(str(exc), code=code, details=details)
        return ColabBridgeError(str(exc), code="EXECUTION_ERROR", details=details)

    def sync_and_list_runtimes(
        self, *, account: Optional[str] = None, sync_remote: bool = True
    ) -> Dict[str, Any]:
        if account:
            account = validate_account_name(account)
            if self.repo.get_account(account) is None:
                raise AccountNotFoundError(account)
            target_accounts = [account]
        else:
            target_accounts = [a.account for a in self.repo.list_accounts()]

        sessions_out: List[Dict[str, Any]] = []
        pruned_total = 0
        sync_errors: List[Dict[str, Any]] = []

        for acc in target_accounts:
            local_sessions = self.repo.list_sessions(acc)
            if not sync_remote:
                for s in local_sessions:
                    sessions_out.append(self._session_summary_dict(s, managed=True))
                continue

            try:
                client = self._client_factory(acc)
                assignments = client.list_assignments()
                self._refresh_account_assignments_count(acc, len(assignments))
            except Exception as exc:
                sync_errors.append({"account": acc, "error": str(exc)})
                for s in local_sessions:
                    sessions_out.append(self._session_summary_dict(s, managed=True, stale_sync=True))
                continue

            by_endpoint = {a.endpoint: a for a in assignments}
            matched_endpoints = set()

            for s in local_sessions:
                if s.endpoint not in by_endpoint:
                    self.repo.remove_session(acc, s.session_name)
                    pruned_total += 1
                    continue
                remote = by_endpoint[s.endpoint]
                matched_endpoints.add(s.endpoint)
                s.url = remote.runtime_proxy_info.url
                s.token = remote.runtime_proxy_info.token
                if hasattr(remote.runtime_proxy_info, "expires_at"):
                    s.token_expires_at = remote.runtime_proxy_info.expires_at().isoformat()
                self.repo.upsert_session(s)
                sessions_out.append(self._session_summary_dict(s, managed=True))

            for remote in assignments:
                if remote.endpoint in matched_endpoints:
                    continue
                acc_val = _accelerator_to_str(remote.accelerator)
                sessions_out.append(
                    {
                        "account": acc,
                        "session_name": None,
                        "managed": False,
                        "endpoint": remote.endpoint,
                        "hardware": "CPU" if acc_val == "NONE" else acc_val,
                        "variant": _variant_to_str(remote.variant),
                        "machine_shape": _shape_value_to_label(remote.machine_shape),
                        "url": remote.runtime_proxy_info.url,
                    }
                )

        res: Dict[str, Any] = {
            "ok": True,
            "count": len(sessions_out),
            "pruned": pruned_total,
            "runtimes": sessions_out,
        }
        if sync_errors:
            res["sync_errors"] = sync_errors
        return res

    @staticmethod
    def _session_summary_dict(
        s: SessionRecord, *, managed: bool = True, stale_sync: bool = False
    ) -> Dict[str, Any]:
        item = {
            "account": s.account,
            "session_name": s.session_name,
            "managed": managed,
            "endpoint": s.endpoint,
            "hardware": "CPU" if s.accelerator == "NONE" else s.accelerator,
            "variant": s.variant,
            "machine_shape": s.machine_shape,
            "kernel_id": s.kernel_id,
            "token_expires_at": s.token_expires_at,
            "last_used_at": s.last_used_at,
        }
        if stale_sync:
            item["sync_status"] = "cached_offline"
        return item

    def _ensure_fresh_session(
        self,
        account: str,
        session_name: str,
        *,
        force_refresh: bool = False,
    ) -> SessionRecord:
        s = self.repo.get_session(account, session_name)
        if s is None:
            raise SessionNotFoundError(
                f"Session '{session_name}' not found on account '{account}'.",
                account=account,
                session_name=session_name,
            )

        margin = timedelta(seconds=self.config.token_refresh_margin_sec)
        exp_dt = parse_iso_datetime(s.token_expires_at)
        if force_refresh or exp_dt is None or (exp_dt - datetime.now(timezone.utc)) <= margin:
            assignments = self._call_client_with_transport_retry(
                account,
                lambda c: c.list_assignments(),
                max_retries=2,
                base_delay=1.0,
                op_name="list_assignments",
            )
            by_endpoint = {a.endpoint: a for a in assignments}
            if s.endpoint not in by_endpoint:
                self.repo.remove_session(account, session_name)
                raise SessionNotFoundError(
                    f"Runtime '{session_name}' ({s.endpoint}) on account '{account}' is no longer active on Colab.",
                    account=account,
                    session_name=session_name,
                )
            remote = by_endpoint[s.endpoint]
            s.url = remote.runtime_proxy_info.url
            s.token = remote.runtime_proxy_info.token
            if hasattr(remote.runtime_proxy_info, "expires_at"):
                s.token_expires_at = remote.runtime_proxy_info.expires_at().isoformat()
            self.repo.upsert_session(s)
        return s

    def stop_runtime(
        self,
        *,
        account: str,
        session_name: Optional[str] = None,
        endpoint: Optional[str] = None,
        stop_all_for_account: bool = False,
    ) -> Dict[str, Any]:
        account = validate_account_name(account)
        if self.repo.get_account(account) is None:
            raise AccountNotFoundError(account)

        client = self._client_factory(account)
        stopped: List[Dict[str, Any]] = []

        if stop_all_for_account:
            assignments = client.list_assignments()
            local_by_ep = {s.endpoint: s for s in self.repo.list_sessions(account)}
            endpoints_to_stop = list({a.endpoint for a in assignments} | set(local_by_ep.keys()))
            for ep in endpoints_to_stop:
                with contextlib.suppress(Exception):
                    client.unassign(ep)
                removed = self.repo.remove_sessions_by_endpoint(account, ep)
                stopped.append({"endpoint": ep, "removed_local": removed})
            self._refresh_account_assignments_count(account, 0)
            return {"ok": True, "account": account, "stopped": stopped}

        if endpoint:
            client.unassign(endpoint)
            removed = self.repo.remove_sessions_by_endpoint(account, endpoint)
            stopped.append({"endpoint": endpoint, "removed_local": removed})
            return {"ok": True, "account": account, "stopped": stopped}

        if not session_name:
            local = self.repo.list_sessions(account)
            if len(local) == 1:
                session_name = local[0].session_name
            elif not local:
                raise SessionNotFoundError(
                    f"No active local sessions found on account '{account}'. Specify endpoint or stop_all_for_account=true.",
                    account=account,
                )
            else:
                names = ", ".join(s.session_name for s in local)
                raise ColabBridgeError(
                    f"Multiple sessions exist on '{account}' ({names}). Specify session_name or stop_all_for_account=true.",
                    code="AMBIGUOUS_SESSION",
                )

        s = self.repo.get_session(account, session_name)
        if s is None:
            raise SessionNotFoundError(
                f"Session '{session_name}' not found on account '{account}'.",
                account=account,
                session_name=session_name,
            )

        with contextlib.suppress(Exception):
            client.unassign(s.endpoint)
        self.repo.remove_session(account, session_name)
        stopped.append({"session_name": session_name, "endpoint": s.endpoint})
        return {"ok": True, "account": account, "stopped": stopped}

    def restart_kernel(
        self, *, account: str, session_name: Optional[str] = None
    ) -> Dict[str, Any]:
        account = validate_account_name(account)
        s = self._resolve_existing_session(account, session_name=session_name, hardware_label=None)
        if s is None:
            raise SessionNotFoundError(
                f"No matching active session found on account '{account}'.",
                account=account,
                session_name=session_name,
            )

        lock = self._get_session_lock(account, s.session_name)
        with lock, self._mark_account_busy(account):
            s = self._ensure_fresh_session(account, s.session_name)
            runtime = self._runtime_factory(
                url=s.url,
                token=s.token,
                session_name=s.session_name,
                kernel_id=s.kernel_id,
                session_id=s.session_id,
                on_kernel_started=None,
                on_session_started=None,
            )
            try:
                runtime.restart(timeout=60)
            finally:
                with contextlib.suppress(Exception):
                    runtime.stop(shutdown_kernel=False)
        return {"ok": True, "account": account, "session_name": s.session_name, "restarted": True}

    # ------------------------------------------------------------------
    # Execution Engine
    # ------------------------------------------------------------------

    def _resolve_existing_session(
        self,
        account: str,
        *,
        session_name: Optional[str],
        hardware_label: Optional[str],
    ) -> Optional[SessionRecord]:
        if session_name:
            return self.repo.get_session(account, session_name)
        sessions = self.repo.list_sessions(account)
        if not sessions:
            return None
        if hardware_label is None:
            if len(sessions) == 1:
                return sessions[0]
            # Prefer most recently used session
            sessions.sort(key=lambda item: item.last_used_at or item.created_at, reverse=True)
            return sessions[0]
        target_acc = "NONE" if hardware_label == "CPU" else hardware_label
        matching = [s for s in sessions if s.accelerator.upper() == target_acc.upper()]
        if not matching:
            return None
        matching.sort(key=lambda item: item.last_used_at or item.created_at, reverse=True)
        return matching[0]

    def _acquire_or_create_session(
        self,
        *,
        account: Optional[str],
        session_name: Optional[str],
        gpu: Optional[str],
        tpu: Optional[str],
        high_mem: bool,
        auto_create: bool,
    ) -> Tuple[SessionRecord, List[Dict[str, Any]]]:
        hw_requested = bool(gpu or tpu or high_mem)
        hw_label, _, accelerator, _ = normalize_hardware(gpu=gpu, tpu=tpu, high_mem=high_mem)
        explicit_acc = validate_account_name(account) if account else None
        failover_history: List[Dict[str, Any]] = []

        if explicit_acc:
            if self.repo.get_account(explicit_acc) is None:
                raise AccountNotFoundError(explicit_acc)
            existing = self._resolve_existing_session(
                explicit_acc,
                session_name=session_name,
                hardware_label=hw_label if hw_requested else None,
            )
            if existing is not None:
                return existing, failover_history
            if not auto_create:
                raise SessionNotFoundError(
                    f"No matching active session on account '{explicit_acc}' and auto_create=False.",
                    account=explicit_acc,
                    session_name=session_name,
                )
            created = self.create_runtime(
                account=explicit_acc,
                session_name=session_name,
                gpu=gpu,
                tpu=tpu,
                high_mem=high_mem,
                auto_failover=False,
            )
            rec = self.repo.get_session(created["account"], created["session_name"])
            assert rec is not None
            return rec, created.get("failover_history", [])

        # account omitted -> try reusing an eligible idle session matching hardware first
        self.repo.clear_expired_cooldowns()
        accounts = self.repo.list_accounts()
        default_acc = self.repo.get_default_account()
        bucket = hardware_bucket_for_accelerator(accelerator.value)
        candidates = self.router.select_candidates(
            accounts,
            explicit_account=None,
            default_account=default_acc,
            hardware_bucket=bucket,
            busy_accounts=self._busy_accounts_snapshot(),
            policy=self.config.routing_policy,
        )
        for cand in candidates:
            existing = self._resolve_existing_session(
                cand.account,
                session_name=session_name,
                hardware_label=hw_label if hw_requested else None,
            )
            if existing is not None:
                return existing, failover_history

        if not auto_create:
            raise SessionNotFoundError("No matching active session across accounts and auto_create=False.")

        created = self.create_runtime(
            account=None,
            session_name=session_name,
            gpu=gpu,
            tpu=tpu,
            high_mem=high_mem,
            auto_failover=True,
        )
        rec = self.repo.get_session(created["account"], created["session_name"])
        assert rec is not None
        return rec, created.get("failover_history", [])

    def _format_outputs(
        self,
        outputs: List[Dict[str, Any]],
        *,
        run_id: str,
        save_images: bool,
    ) -> Dict[str, Any]:
        stdout_parts: List[str] = []
        stderr_parts: List[str] = []
        result_parts: List[str] = []
        saved_images: List[str] = []
        error_obj: Optional[Dict[str, Any]] = None
        img_index = 0

        for out in outputs:
            otype = out.get("output_type")
            if otype == "stream":
                text = out.get("text", "")
                if out.get("name") == "stderr":
                    stderr_parts.append(text)
                else:
                    stdout_parts.append(text)
            elif "data" in out and isinstance(out["data"], dict):
                data = out["data"]
                rendered = _render_display_text(data)
                if rendered:
                    result_parts.append(rendered)
                if save_images:
                    for mime, ext in (("image/png", "png"), ("image/jpeg", "jpg")):
                        b64_val = data.get(mime)
                        if b64_val:
                            img_index += 1
                            raw_bytes = base64.b64decode(b64_val)
                            out_dir = self.paths.outputs_dir / run_id
                            out_path = safe_join_under(out_dir, f"img_{img_index}.{ext}")
                            atomic_write_bytes(out_path, raw_bytes)
                            saved_images.append(str(out_path))
            elif otype == "error":
                tb = [_strip_ansi(line) for line in (out.get("traceback") or [])]
                error_obj = {
                    "ename": out.get("ename", "Error"),
                    "evalue": _strip_ansi(str(out.get("evalue", ""))),
                    "traceback": tb,
                }

        return {
            "stdout": "".join(stdout_parts),
            "stderr": "".join(stderr_parts),
            "result_text": "\n".join(result_parts),
            "saved_images": saved_images,
            "error": error_obj,
        }

    def _cleanup_orphan_busy_kernel(self, s: SessionRecord) -> None:
        """Before reusing a hot kernel under exclusive session lock, interrupt any orphaned busy run."""
        if not s.kernel_id or self._kernel_api_factory is None:
            return
        api = self._kernel_api_factory()
        state = api.get_kernel_state(s.url, s.token, s.kernel_id)
        if state == "not_found":
            logger.info("Kernel '%s' on '%s/%s' no longer exists; resetting to start fresh.", s.kernel_id, s.account, s.session_name)
            s.kernel_id = None
            s.session_id = None
            self.repo.upsert_session(s)
            return
        if state != "busy":
            return
        logger.warning(
            "Detected orphaned busy kernel '%s' on '%s/%s'; sending interrupt before new execution.",
            s.kernel_id,
            s.account,
            s.session_name,
        )
        try:
            api.interrupt_kernel(s.url, s.token, s.kernel_id)
        except Exception as exc:
            logger.warning("Failed to interrupt orphaned kernel '%s': %s", s.kernel_id, exc)
            return
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            self._sleep(0.5)
            cur = api.get_kernel_state(s.url, s.token, s.kernel_id)
            if cur in (None, "idle", "not_found", "dead"):
                if cur in ("not_found", "dead"):
                    s.kernel_id = None
                    s.session_id = None
                    self.repo.upsert_session(s)
                return

    def _execute_streaming_with_reconnect(
        self,
        s: SessionRecord,
        full_code: str,
        eff_timeout: Optional[float],
        on_kernel_started: Callable[[str], None],
        on_session_started: Callable[[str], None],
    ) -> List[Dict[str, Any]]:
        """Execute code with automatic token refresh & WebSocket reconnect on Connection was lost."""
        from jupyter_kernel_client.client import output_hook as default_output_hook

        def _make_runtime(rec: SessionRecord) -> Any:
            return self._runtime_factory(
                url=rec.url,
                token=rec.token,
                session_name=rec.session_name,
                kernel_id=rec.kernel_id,
                session_id=rec.session_id,
                on_kernel_started=on_kernel_started,
                on_session_started=on_session_started,
            )

        def _get_ws_client(rt: Any) -> Any:
            kc = getattr(rt, "kernel_client", None)
            mgr = getattr(kc, "_manager", None) if kc is not None else None
            ws = getattr(mgr, "client", None) if mgr is not None else None
            if ws is not None and hasattr(ws, "execute") and hasattr(ws, "get_iopub_msg") and hasattr(ws, "connection_ready"):
                return ws
            return None

        # Handshake / connect phase (idempotent: code has not been sent yet)
        runtime = None
        ws_client = None
        for connect_attempt in range(3):
            runtime = _make_runtime(s)
            try:
                ws_client = _get_ws_client(runtime)
                break
            except Exception as exc:
                with contextlib.suppress(Exception):
                    runtime.stop(shutdown_kernel=False)
                if connect_attempt >= 2 or not (
                    _is_transient_transport_error(exc) or "connection was lost" in str(exc).lower()
                ):
                    raise
                self._sleep(min(8.0, 2.0 ** (connect_attempt + 1)))
                s = self._ensure_fresh_session(s.account, s.session_name, force_refresh=True)

        assert runtime is not None
        if ws_client is None:
            # Non-streaming mock runtime (e.g., unit test FakeRuntime)
            try:
                return runtime.execute_code(full_code, allow_stdin=False, timeout=eff_timeout)
            finally:
                with contextlib.suppress(Exception):
                    runtime.stop(shutdown_kernel=False)

        timeout_limit = None if (eff_timeout is not None and eff_timeout <= 0) else eff_timeout
        outputs: List[Dict[str, Any]] = []
        reply_content: Dict[str, Any] = {"status": "ok"}
        reconnects = 0
        max_reconnects = 3
        kernel_gone = frozenset({"dead", "restarting"})

        try:
            msg_id = ws_client.execute(full_code, allow_stdin=False)

            def _reconnect() -> Any:
                nonlocal runtime, ws_client, s, reconnects
                if reconnects >= max_reconnects:
                    raise RuntimeError("Connection was lost.")
                reconnects += 1
                delay = min(15.0, 2.0**reconnects)
                logger.warning(
                    "WebSocket lost on '%s/%s' during msg_id=%s; refreshing token & reconnecting (%d/%d) in %.1fs",
                    s.account,
                    s.session_name,
                    msg_id,
                    reconnects,
                    max_reconnects,
                    delay,
                )
                with contextlib.suppress(Exception):
                    runtime.stop(shutdown_kernel=False)
                self._sleep(delay)
                s = self._ensure_fresh_session(s.account, s.session_name, force_refresh=True)
                runtime = _make_runtime(s)
                ws_client = _get_ws_client(runtime)
                if ws_client is None:
                    raise RuntimeError("Connection was lost.")
                return ws_client

            def _next_msg(is_shell: bool, waiting_for: str, post_reconnect_probe: bool = False) -> Optional[Dict[str, Any]]:
                deadline = (time.monotonic() + timeout_limit) if timeout_limit is not None else None
                probe_at = (time.monotonic() + 5.0) if post_reconnect_probe else None
                while True:
                    if not ws_client.connection_ready.is_set():
                        _reconnect()
                        probe_at = time.monotonic() + 5.0
                        continue
                    wait = 1.0
                    now_m = time.monotonic()
                    if deadline is not None:
                        left = deadline - now_m
                        if left <= 0:
                            raise TimeoutError(
                                f"Timeout waiting for {waiting_for}: no message from the kernel for {timeout_limit:g}s."
                            )
                        wait = min(wait, left)
                    getter = ws_client.get_shell_msg if is_shell else ws_client.get_iopub_msg
                    try:
                        msg = getter(timeout=wait)
                    except queue.Empty:
                        if probe_at is not None and time.monotonic() >= probe_at:
                            probe_at = time.monotonic() + 5.0
                            if s.kernel_id and self._kernel_api_factory is not None:
                                st = self._kernel_api_factory().get_kernel_state(s.url, s.token, s.kernel_id)
                                if st == "idle":
                                    return None
                                if st in ("dead", "restarting", "not_found"):
                                    raise RuntimeError(f"Kernel {st} before the code finished.")
                        continue
                    except Exception as exc:
                        if "connection" in str(exc).lower() or not ws_client.connection_ready.is_set():
                            _reconnect()
                            probe_at = time.monotonic() + 5.0
                            continue
                        raise

                    state = (msg.get("content") or {}).get("execution_state")
                    if (msg.get("header") or {}).get("msg_type") == "status" and state in kernel_gone:
                        raise RuntimeError(f"Kernel {state} before the code finished.")
                    if (msg.get("parent_header") or {}).get("msg_id") == msg_id:
                        return msg

            while True:
                msg = _next_msg(False, "output", post_reconnect_probe=(reconnects > 0))
                if msg is None:
                    # Kernel already returned to idle while disconnected
                    break
                default_output_hook(outputs, msg)
                if (
                    (msg.get("header") or {}).get("msg_type") == "status"
                    and (msg.get("content") or {}).get("execution_state") == "idle"
                ):
                    reply = _next_msg(True, "reply", post_reconnect_probe=(reconnects > 0))
                    if reply is not None:
                        reply_content = reply.get("content") or {"status": "ok"}
                    break
        finally:
            with contextlib.suppress(Exception):
                runtime.stop(shutdown_kernel=False)

        if reply_content.get("status") == "error":
            has_error_output = any(o.get("output_type") == "error" for o in outputs)
            if not has_error_output:
                outputs.append(
                    {
                        "output_type": "error",
                        "ename": reply_content.get("ename", "Error"),
                        "evalue": reply_content.get("evalue", "Unknown error"),
                        "traceback": reply_content.get("traceback", []),
                    }
                )
        return outputs

    def _execute_on_session(
        self,
        session: SessionRecord,
        code: str,
        *,
        env: Optional[Dict[str, str]],
        timeout_sec: Optional[float],
        save_images: bool,
        failover_history: Optional[List[Dict[str, Any]]] = None,
    ) -> ExecutionResult:
        started = time.monotonic()
        full_code = _inject_env_prelude(code, env)
        eff_timeout = timeout_sec if timeout_sec is not None else self.config.default_timeout_sec

        lock = self._get_session_lock(session.account, session.session_name)
        with lock, self._mark_account_busy(session.account):
            s = self._ensure_fresh_session(session.account, session.session_name)
            self._cleanup_orphan_busy_kernel(s)

            def on_kernel_started(kid: str) -> None:
                s.kernel_id = kid
                self.repo.upsert_session(s)

            def on_session_started(sid: str) -> None:
                s.session_id = sid
                self.repo.upsert_session(s)

            try:
                raw_outputs = self._execute_streaming_with_reconnect(
                    s,
                    full_code,
                    eff_timeout,
                    on_kernel_started=on_kernel_started,
                    on_session_started=on_session_started,
                )
            except Exception as exc:
                low_msg = str(exc).lower()
                if any(tok in low_msg for tok in ("404", "no longer active", "sessionnotfound", "not found")):
                    self.repo.remove_session(s.account, s.session_name)
                raise

            now_iso = utc_now_iso()
            s.last_used_at = now_iso
            self.repo.upsert_session(s)
            acc = self.repo.get_account(s.account)
            if acc is not None:
                acc.last_used_at = now_iso
                self.repo.upsert_account(acc, set_default_if_none=False)

        run_id = uuid.uuid4().hex[:12]
        formatted = self._format_outputs(raw_outputs, run_id=run_id, save_images=save_images)
        duration = round(time.monotonic() - started, 3)
        hw = "CPU" if s.accelerator == "NONE" else s.accelerator

        return ExecutionResult(
            ok=formatted["error"] is None,
            account=s.account,
            session_name=s.session_name,
            endpoint=s.endpoint,
            hardware=hw,
            stdout=formatted["stdout"],
            stderr=formatted["stderr"],
            result_text=formatted["result_text"],
            error=formatted["error"],
            saved_images=formatted["saved_images"],
            duration_sec=duration,
            failover_history=failover_history or [],
        )

    def exec_code(
        self,
        code: str,
        *,
        account: Optional[str] = None,
        session_name: Optional[str] = None,
        gpu: Optional[str] = None,
        tpu: Optional[str] = None,
        high_mem: bool = False,
        auto_create: bool = True,
        env: Optional[Dict[str, str]] = None,
        timeout_sec: Optional[float] = None,
        save_images: Optional[bool] = None,
    ) -> Dict[str, Any]:
        if not (code or "").strip():
            raise ColabBridgeError("Code cannot be empty.", code="EMPTY_CODE")

        should_save_images = self.config.save_images_by_default if save_images is None else save_images
        session, failover_history = self._acquire_or_create_session(
            account=account,
            session_name=session_name,
            gpu=gpu,
            tpu=tpu,
            high_mem=high_mem,
            auto_create=auto_create,
        )
        try:
            res = self._execute_on_session(
                session,
                code,
                env=env,
                timeout_sec=timeout_sec,
                save_images=should_save_images,
                failover_history=failover_history,
            )
            return res.to_dict()
        except Exception as exc:
            raise self._wrap_error(exc, account=session.account, failover_history=failover_history) from exc

    def exec_file(
        self,
        local_path: str,
        *,
        account: Optional[str] = None,
        session_name: Optional[str] = None,
        gpu: Optional[str] = None,
        tpu: Optional[str] = None,
        high_mem: bool = False,
        auto_create: bool = True,
        env: Optional[Dict[str, str]] = None,
        timeout_sec: Optional[float] = None,
        save_images: Optional[bool] = None,
        save_executed_ipynb: bool = False,
    ) -> Dict[str, Any]:
        path = Path(local_path).resolve()
        if not path.exists() or not path.is_file():
            raise ColabBridgeError(
                f"Local file does not exist: {local_path}",
                code="FILE_NOT_FOUND",
                details={"local_path": str(path)},
            )

        should_save_images = self.config.save_images_by_default if save_images is None else save_images

        if path.suffix.lower() != ".ipynb":
            code = path.read_text(encoding="utf-8-sig")
            res = self.exec_code(
                code,
                account=account,
                session_name=session_name,
                gpu=gpu,
                tpu=tpu,
                high_mem=high_mem,
                auto_create=auto_create,
                env=env,
                timeout_sec=timeout_sec,
                save_images=should_save_images,
            )
            res["file"] = str(path)
            return res

        # Jupyter Notebook (.ipynb) cell-by-cell execution on the same kernel
        nb = nbformat.read(str(path), as_version=4)
        session, failover_history = self._acquire_or_create_session(
            account=account,
            session_name=session_name,
            gpu=gpu,
            tpu=tpu,
            high_mem=high_mem,
            auto_create=auto_create,
        )

        started = time.monotonic()
        eff_timeout = timeout_sec if timeout_sec is not None else self.config.default_timeout_sec
        cell_results: List[Dict[str, Any]] = []
        all_images: List[str] = []
        overall_ok = True
        first_error: Optional[Dict[str, Any]] = None

        lock = self._get_session_lock(session.account, session.session_name)
        with lock, self._mark_account_busy(session.account):
            s = self._ensure_fresh_session(session.account, session.session_name)

            def on_kernel_started(kid: str) -> None:
                s.kernel_id = kid
                self.repo.upsert_session(s)

            def on_session_started(sid: str) -> None:
                s.session_id = sid
                self.repo.upsert_session(s)

            runtime = self._runtime_factory(
                url=s.url,
                token=s.token,
                session_name=s.session_name,
                kernel_id=s.kernel_id,
                session_id=s.session_id,
                on_kernel_started=on_kernel_started,
                on_session_started=on_session_started,
            )
            try:
                env_injected = False
                for idx, cell in enumerate(nb.cells):
                    if cell.get("cell_type") != "code":
                        continue
                    src = cell.get("source", "")
                    if not str(src).strip():
                        continue
                    code_to_run = _inject_env_prelude(str(src), env) if (env and not env_injected) else str(src)
                    env_injected = True
                    raw_outputs = runtime.execute_code(
                        code_to_run,
                        allow_stdin=False,
                        timeout=eff_timeout,
                    )
                    _save_outputs_to_notebook_cell(raw_outputs, cell)
                    run_id = uuid.uuid4().hex[:12]
                    formatted = self._format_outputs(
                        raw_outputs, run_id=f"nb-{run_id}", save_images=should_save_images
                    )
                    all_images.extend(formatted["saved_images"])
                    cell_ok = formatted["error"] is None
                    cell_results.append(
                        {
                            "cell_index": idx,
                            "ok": cell_ok,
                            "stdout": formatted["stdout"],
                            "stderr": formatted["stderr"],
                            "result_text": formatted["result_text"],
                            "saved_images": formatted["saved_images"],
                            "error": formatted["error"],
                        }
                    )
                    if not cell_ok:
                        overall_ok = False
                        first_error = formatted["error"]
                        break
            finally:
                with contextlib.suppress(Exception):
                    runtime.stop(shutdown_kernel=False)

            now_iso = utc_now_iso()
            s.last_used_at = now_iso
            self.repo.upsert_session(s)

        executed_path: Optional[str] = None
        if save_executed_ipynb:
            out_nb_path = path.with_name(f"{path.stem}_executed.ipynb")
            atomic_write_json(out_nb_path, json_like_notebook(nb))
            executed_path = str(out_nb_path)

        return {
            "ok": overall_ok,
            "file": str(path),
            "executed_ipynb": executed_path,
            "account": s.account,
            "session_name": s.session_name,
            "endpoint": s.endpoint,
            "hardware": "CPU" if s.accelerator == "NONE" else s.accelerator,
            "cells_executed": len(cell_results),
            "cells": cell_results,
            "saved_images": all_images,
            "error": first_error,
            "duration_sec": round(time.monotonic() - started, 3),
            "failover_history": failover_history,
        }

    def run_ephemeral(
        self,
        *,
        code: Optional[str] = None,
        local_path: Optional[str] = None,
        account: Optional[str] = None,
        gpu: Optional[str] = None,
        tpu: Optional[str] = None,
        high_mem: bool = False,
        upload_files: Optional[List[Dict[str, str]]] = None,
        download_files: Optional[List[Dict[str, str]]] = None,
        env: Optional[Dict[str, str]] = None,
        timeout_sec: Optional[float] = None,
        save_images: Optional[bool] = None,
    ) -> Dict[str, Any]:
        if not code and not local_path:
            raise ColabBridgeError(
                "Either 'code' or 'local_path' must be provided for run_ephemeral.",
                code="EMPTY_CODE",
            )
        if local_path:
            resolved_local = Path(local_path).resolve()
            if not resolved_local.exists() or not resolved_local.is_file():
                raise ColabBridgeError(
                    f"Local file does not exist: {local_path}",
                    code="FILE_NOT_FOUND",
                )

        eph_session_name = f"ephemeral-{uuid.uuid4().hex[:8]}"
        created = self.create_runtime(
            account=account,
            session_name=eph_session_name,
            gpu=gpu,
            tpu=tpu,
            high_mem=high_mem,
            auto_failover=(account is None),
        )
        chosen_account = created["account"]
        teardown_warning: Optional[str] = None
        uploaded: List[Dict[str, Any]] = []
        downloaded: List[Dict[str, Any]] = []

        try:
            for item in upload_files or []:
                lp = item.get("local_path") or ""
                rp = item.get("remote_path") or Path(lp).name
                uploaded.append(
                    self.upload_file(
                        account=chosen_account,
                        local_path=lp,
                        remote_path=rp,
                        session_name=eph_session_name,
                    )
                )

            if local_path:
                exec_res = self.exec_file(
                    local_path,
                    account=chosen_account,
                    session_name=eph_session_name,
                    auto_create=False,
                    env=env,
                    timeout_sec=timeout_sec,
                    save_images=save_images,
                )
            else:
                exec_res = self.exec_code(
                    code or "",
                    account=chosen_account,
                    session_name=eph_session_name,
                    auto_create=False,
                    env=env,
                    timeout_sec=timeout_sec,
                    save_images=save_images,
                )

            for item in download_files or []:
                rp = item.get("remote_path") or ""
                lp = item.get("local_path")
                downloaded.append(
                    self.download_file(
                        account=chosen_account,
                        remote_path=rp,
                        local_path=lp,
                        session_name=eph_session_name,
                    )
                )

            exec_res["ephemeral"] = True
            exec_res["uploaded"] = uploaded
            exec_res["downloaded"] = downloaded
            exec_res["failover_history"] = created.get("failover_history", [])
            return exec_res
        finally:
            try:
                self.stop_runtime(account=chosen_account, session_name=eph_session_name)
            except Exception as stop_exc:
                teardown_warning = f"Failed to unassign ephemeral runtime '{eph_session_name}': {stop_exc}"
                logger.warning(teardown_warning)
            if teardown_warning and "exec_res" in locals() and isinstance(exec_res, dict):
                exec_res["teardown_warning"] = teardown_warning

    def exec_multi(
        self,
        *,
        tasks: Optional[List[Dict[str, Any]]] = None,
        code: Optional[str] = None,
        accounts: Optional[List[str]] = None,
        gpu: Optional[str] = None,
        tpu: Optional[str] = None,
        high_mem: bool = False,
        auto_create: bool = True,
        stop_after: bool = False,
        max_concurrency: Optional[int] = None,
        timeout_sec: Optional[float] = None,
    ) -> Dict[str, Any]:
        started = time.monotonic()
        self.repo.clear_expired_cooldowns()
        all_accounts = self.repo.list_accounts()

        work_items: List[Dict[str, Any]] = []
        if tasks:
            unassigned_indices: List[int] = []
            for idx, item in enumerate(tasks):
                if not isinstance(item, dict):
                    raise ColabBridgeError("Each task in 'tasks' must be an object.", code="INVALID_TASK")
                if not item.get("code") and not item.get("local_path"):
                    raise ColabBridgeError(
                        f"Task #{idx} must specify 'code' or 'local_path'.",
                        code="EMPTY_CODE",
                    )
                copied = dict(item)
                copied.setdefault("index", idx)
                if copied.get("account"):
                    copied["account"] = validate_account_name(copied["account"])
                else:
                    unassigned_indices.append(idx)
                work_items.append(copied)

            if unassigned_indices:
                pool = self.router.select_candidates(
                    all_accounts,
                    explicit_account=None,
                    default_account=self.repo.get_default_account(),
                    hardware_bucket="CPU",
                    high_mem=high_mem,
                    busy_accounts=self._busy_accounts_snapshot(),
                    policy=self.config.routing_policy,
                    pro_low_ccu_threshold=self.config.pro_low_ccu_threshold,
                )
                for pos, task_idx in enumerate(unassigned_indices):
                    work_items[task_idx]["account"] = pool[pos % len(pool)].account
        else:
            if not (code or "").strip():
                raise ColabBridgeError(
                    "Provide either 'code' (broadcast) or 'tasks' (per-account shards).",
                    code="EMPTY_CODE",
                )
            if accounts:
                target_names = [validate_account_name(a) for a in accounts]
                by_name = {a.account: a for a in all_accounts}
                for name in target_names:
                    if name not in by_name:
                        raise AccountNotFoundError(name)
            else:
                _, _, acc_enum, _ = normalize_hardware(gpu=gpu, tpu=tpu, high_mem=high_mem)
                bucket = hardware_bucket_for_accelerator(acc_enum.value)
                eligible = self.router.select_candidates(
                    all_accounts,
                    explicit_account=None,
                    default_account=self.repo.get_default_account(),
                    hardware_bucket=bucket,
                    high_mem=high_mem,
                    busy_accounts=self._busy_accounts_snapshot(),
                    policy=self.config.routing_policy,
                    pro_low_ccu_threshold=self.config.pro_low_ccu_threshold,
                )
                target_names = [a.account for a in eligible]

            for idx, acc_name in enumerate(target_names):
                work_items.append(
                    {
                        "index": idx,
                        "account": acc_name,
                        "code": code,
                        "gpu": gpu,
                        "tpu": tpu,
                        "high_mem": high_mem,
                    }
                )

        if not work_items:
            raise ColabBridgeError("No work items to execute.", code="NO_WORK_ITEMS")

        limit = max_concurrency if max_concurrency is not None else self.config.max_concurrency
        workers = max(1, min(int(limit), len(work_items)))

        created_sessions: List[Tuple[str, str]] = []
        created_lock = threading.Lock()

        def run_one(item: Dict[str, Any]) -> Dict[str, Any]:
            acc = item["account"]
            sess_name = item.get("session_name")
            item_gpu = item.get("gpu", gpu)
            item_tpu = item.get("tpu", tpu)
            item_hm = bool(item.get("high_mem", high_mem))
            item_env = item.get("env")
            item_timeout = item.get("timeout_sec", timeout_sec)
            label = item.get("label")

            existed_before = (
                self.repo.get_session(acc, sess_name) is not None
                if sess_name
                else self._resolve_existing_session(acc, session_name=None, hardware_label=None) is not None
            )
            try:
                if item.get("local_path"):
                    res = self.exec_file(
                        item["local_path"],
                        account=acc,
                        session_name=sess_name,
                        gpu=item_gpu,
                        tpu=item_tpu,
                        high_mem=item_hm,
                        auto_create=auto_create,
                        env=item_env,
                        timeout_sec=item_timeout,
                    )
                else:
                    res = self.exec_code(
                        item["code"],
                        account=acc,
                        session_name=sess_name,
                        gpu=item_gpu,
                        tpu=item_tpu,
                        high_mem=item_hm,
                        auto_create=auto_create,
                        env=item_env,
                        timeout_sec=item_timeout,
                    )
                if not existed_before and res.get("session_name"):
                    with created_lock:
                        created_sessions.append((acc, res["session_name"]))
                if label:
                    res["label"] = label
                res["task_index"] = item["index"]
                return res
            except Exception as exc:
                err_dict = (
                    exc.to_dict()
                    if isinstance(exc, ColabBridgeError)
                    else {"code": "EXECUTION_ERROR", "message": str(exc)}
                )
                return {
                    "ok": False,
                    "task_index": item["index"],
                    "label": label,
                    "account": acc,
                    "error": err_dict,
                }

        results: List[Dict[str, Any]] = []
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [pool.submit(run_one, item) for item in work_items]
                for fut in futures:
                    results.append(fut.result())
        finally:
            if stop_after and created_sessions:
                for acc_name, sess_name in created_sessions:
                    with contextlib.suppress(Exception):
                        self.stop_runtime(account=acc_name, session_name=sess_name)

        results.sort(key=lambda r: r.get("task_index", 0))
        succeeded = sum(1 for r in results if r.get("ok"))
        failed = len(results) - succeeded

        return {
            "ok": failed == 0,
            "total": len(results),
            "succeeded": succeeded,
            "failed": failed,
            "stopped_created_runtimes": stop_after,
            "total_duration_sec": round(time.monotonic() - started, 3),
            "results": results,
        }

    # ------------------------------------------------------------------
    # Remote File Operations (ContentsClient)
    # ------------------------------------------------------------------

    def _get_session_for_file_op(
        self, *, account: str, session_name: Optional[str] = None
    ) -> SessionRecord:
        account = validate_account_name(account)
        if self.repo.get_account(account) is None:
            raise AccountNotFoundError(account)
        s = self._resolve_existing_session(account, session_name=session_name, hardware_label=None)
        if s is None:
            raise SessionNotFoundError(
                f"No active session found on account '{account}'. Create or run on a runtime first.",
                account=account,
                session_name=session_name,
            )
        return self._ensure_fresh_session(account, s.session_name)

    def list_files(
        self, *, account: str, remote_path: str = "", session_name: Optional[str] = None
    ) -> Dict[str, Any]:
        s = self._get_session_for_file_op(account=account, session_name=session_name)
        contents = self._contents_factory(s)
        listing = contents.list_dir(remote_path)
        entries = []
        if isinstance(listing, dict) and isinstance(listing.get("content"), list):
            for entry in listing["content"]:
                entries.append(
                    {
                        "name": entry.get("name"),
                        "path": entry.get("path"),
                        "type": entry.get("type"),
                        "size": entry.get("size"),
                        "last_modified": entry.get("last_modified"),
                    }
                )
        return {
            "ok": True,
            "account": s.account,
            "session_name": s.session_name,
            "remote_path": remote_path or "/",
            "entries": entries,
        }

    @staticmethod
    def _ensure_remote_parent_dirs(contents: Any, remote_path: str) -> None:
        """Create missing remote parent directories via Jupyter Contents API."""
        req_fn = getattr(contents, "_request", None)
        if not callable(req_fn):
            return
        parts = [p for p in remote_path.strip("/").split("/") if p]
        for idx in range(1, len(parts)):
            cur = "/".join(parts[:idx])
            try:
                contents.list_dir(cur)
            except FileNotFoundError:
                req_fn("PUT", cur, json_data={"type": "directory"})

    def upload_file(
        self,
        *,
        account: str,
        local_path: str,
        remote_path: Optional[str] = None,
        session_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        src = Path(local_path).resolve()
        if not src.exists() or not src.is_file():
            raise ColabBridgeError(
                f"Local file does not exist: {local_path}",
                code="FILE_NOT_FOUND",
                details={"local_path": str(src)},
            )
        s = self._get_session_for_file_op(account=account, session_name=session_name)
        target_remote = (remote_path or src.name).lstrip("/")
        contents = self._contents_factory(s)
        self._ensure_remote_parent_dirs(contents, target_remote)
        contents.upload(str(src), target_remote)
        return {
            "ok": True,
            "account": s.account,
            "session_name": s.session_name,
            "local_path": str(src),
            "remote_path": target_remote,
            "size_bytes": src.stat().st_size,
        }

    def download_file(
        self,
        *,
        account: str,
        remote_path: str,
        local_path: Optional[str] = None,
        session_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        s = self._get_session_for_file_op(account=account, session_name=session_name)
        if local_path:
            dest = Path(local_path).resolve()
            dest.parent.mkdir(parents=True, exist_ok=True)
        else:
            safe_name = sanitize_filename(Path(remote_path).name or "download.bin")
            dest = safe_join_under(self.paths.downloads_dir / s.account, safe_name)
            dest.parent.mkdir(parents=True, exist_ok=True)

        tmp_dest = dest.with_name(f"{dest.name}.{uuid.uuid4().hex[:6]}.tmp")
        contents = self._contents_factory(s)
        try:
            contents.download(remote_path.lstrip("/"), str(tmp_dest))
            import os

            os.replace(tmp_dest, dest)
        finally:
            if tmp_dest.exists():
                with contextlib.suppress(OSError):
                    tmp_dest.unlink()

        return {
            "ok": True,
            "account": s.account,
            "session_name": s.session_name,
            "remote_path": remote_path,
            "local_path": str(dest),
            "size_bytes": dest.stat().st_size if dest.exists() else 0,
        }


def json_like_notebook(nb: Any) -> Dict[str, Any]:
    """Convert an nbformat NotebookNode into plain JSON-serializable dict."""
    import json

    return json.loads(nbformat.writes(nb))
