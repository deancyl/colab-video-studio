"""Parameterized multi-account Colab runtime pool, conflict guard, and Pro warm-lease manager."""

from __future__ import annotations

import contextlib
import json
import re
import shutil
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:
    from .bridge_adapter import BridgeAdapterError
    from .storage_utils import atomic_write_json, safe_read_json, sanitize_filename
except (ImportError, ValueError):
    from core.bridge_adapter import BridgeAdapterError  # type: ignore
    from core.storage_utils import atomic_write_json, safe_read_json, sanitize_filename  # type: ignore

VALID_PRO_GPUS: Tuple[str, ...] = ("L4", "T4", "A100", "G4", "H100")

WAIT_POLICY_MAP: Dict[str, Dict[str, Any]] = {
    "balanced_15m": {"key": "balanced_15m", "label": "拟人温和守卡（默认 · 最多等 15 分钟）", "max_wait_sec": 900.0},
    "fast_3m": {"key": "fast_3m", "label": "轻试 3 分钟", "max_wait_sec": 180.0},
    "persistent": {"key": "persistent", "label": "长间隔守望（遇连续限流自动暂停防风控）", "max_wait_sec": 0.0},
}

ACTIVE_JOB_STATES = frozenset({"running", "waiting_gpu", "awaiting_action"})


def build_gpu_ready_probe_code(remote_workdir: str = "/content/colab_bin") -> str:
    """Return remote Python snippet that creates workdir and checks nvidia-smi GPU readiness."""
    workdir_lit = json.dumps(remote_workdir)
    return (
        "import json, pathlib, subprocess\n"
        f"pathlib.Path({workdir_lit}).mkdir(parents=True, exist_ok=True)\n"
        "gpus = []\n"
        "try:\n"
        "    p = subprocess.run(['nvidia-smi', '-L'], capture_output=True, text=True, timeout=10)\n"
        "    if p.returncode == 0:\n"
        "        gpus = [ln.strip() for ln in (p.stdout or '').splitlines() if 'GPU ' in ln]\n"
        "except Exception:\n"
        "    gpus = []\n"
        "print(json.dumps({'ready': True, 'has_gpu': bool(gpus), 'gpus': gpus}, ensure_ascii=False))\n"
    )


def probe_result_has_gpu(res: Any) -> bool:
    """Return False only when the ready probe explicitly reports has_gpu=False."""
    if not isinstance(res, dict):
        return True
    stdout = str(res.get("stdout") or "").strip()
    if not stdout:
        return True
    for line in reversed(stdout.splitlines()):
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            data = json.loads(line)
        except Exception:
            continue
        if isinstance(data, dict) and "has_gpu" in data:
            return bool(data["has_gpu"])
    return True


class AccountConflictError(ValueError):
    """Raised when active jobs or remote runtimes conflict with a new job launch."""

    def __init__(self, message: str, *, conflicts: Optional[List[Dict[str, Any]]] = None) -> None:
        super().__init__(message)
        self.conflicts = conflicts or []


def validate_mode_and_accounts(
    *,
    mode: str,
    accounts: Sequence[str],
    account_tiers: Dict[str, str],
    gpu: str = "L4",
    high_mem: bool = False,
) -> Dict[str, Any]:
    """Enforce strict Free vs. Pro account isolation."""
    mode_clean = (mode or "free").strip().lower()
    if mode_clean not in {"free", "pro"}:
        raise ValueError(f"不支持的运行模式: {mode!r}")

    unique_accounts: List[str] = []
    seen = set()
    for a in accounts:
        s = str(a or "").strip()
        if s and s not in seen:
            seen.add(s)
            unique_accounts.append(s)
    if not unique_accounts:
        raise ValueError("请先选择至少 1 个 Colab 账号。")

    tiers_norm = {k: str(v or "free").strip().lower() for k, v in (account_tiers or {}).items()}
    if mode_clean == "free":
        bad = [a for a in unique_accounts if tiers_norm.get(a, "free") != "free"]
        if bad:
            raise ValueError(f"免费模式严禁混入付费 Pro 账号（请仅勾选免费账号）：{', '.join(bad)}")
        return {"mode": "free", "accounts": unique_accounts, "gpu": "T4", "high_mem": False}

    bad_free = [a for a in unique_accounts if tiers_norm.get(a, "free") != "pro"]
    if bad_free:
        raise ValueError(f"Pro 付费模式请选择 Pro 账号（不可包含免费号）：{', '.join(bad_free)}")
    gpu_up = (gpu or "L4").strip().upper()
    if gpu_up not in VALID_PRO_GPUS:
        raise ValueError(f"不支持的 Pro 显卡型号: {gpu_up}（可选 {', '.join(VALID_PRO_GPUS)}）")
    return {"mode": "pro", "accounts": unique_accounts, "gpu": gpu_up, "high_mem": bool(high_mem)}


def classify_acquire_error(err_text: str, code: str = "") -> str:
    low = (err_text or "").lower()
    c_low = (code or "").lower()
    if c_low == "no_gpu" or "no_gpu::" in low:
        return "fatal"
    if any(t in low or t in c_low for t in ("need_auth", "invalid_grant", "401", "unauthorized", "re-authenticate")):
        return "auth"
    if any(t in low or t in c_low for t in ("403", "forbidden", "proxy token expired")):
        return "forbidden_transient"
    if any(t in low or t in c_low for t in ("412", "too many", "toomanyassignments", "precondition")):
        return "too_many"
    if any(t in low or t in c_low for t in ("quota", "limit", "usage limit", "exhausted", "ineligible")):
        return "quota"
    return "transient"


def summarize_acquire_error(err_text: str) -> str:
    low = (err_text or "").lower()
    if any(t in low for t in ("412", "too many", "toomanyassignments")):
        return "已有运行中的实例 (HTTP 412)"
    if any(t in low for t in ("503", "service unavailable", "unavailable")):
        return "Google 机房暂满 (503)"
    if any(t in low for t in ("403", "forbidden")):
        return "临时 403 / 代理会话过期"
    if any(t in low for t in ("404", "not longer active", "no longer active", "sessionnotfound")):
        return "远端会话已失效 (404)"
    if any(t in low for t in ("timed out", "timeout", "rpc_timeout")):
        return "连接超时"
    if any(t in low for t in ("quota", "limit", "exhausted")):
        return "GPU 额度冷却中"
    return (err_text or "未知临时异常")[:80]


def is_failover_error(err_text: str, code: str = "") -> bool:
    c = (code or "").upper()
    if c == "NO_GPU":
        return False
    low = (err_text or "").lower()
    markers = (
        "503", "502", "504", "429", "412", "404", "rate_limit", "too many", "toomanyassignments",
        "service unavailable", "connection was lost", "sessionnotfound", "not longer active",
        "no longer active", "rpc_timeout", "proxy", "unavail", "quota", "timeout", "timed out",
        "oom", "outofmemory", "sslerror", "ssleoferror", "unexpected_eof_while_reading",
        "max retries exceeded", "connection aborted", "connection reset", "remotedisconnected",
        "broken pipe", "httpsconnectionpool", "connectionerror", "chunkedencodingerror",
        "protocolerror", "incompleteread", "no space left", "killed", "winerror 5", "winerror 32",
        "permissionerror", "permission denied", "rpc_process_error",
    )
    return any(m in low or m in c.lower() for m in markers)


def is_non_retryable_remote_error(err_text: str, code: str = "") -> bool:
    low = (err_text or "").lower()
    c_low = (code or "").lower()
    return any(
        tok in low or tok in c_low
        for tok in (
            "syntaxerror", "invalid_hardware", "no_gpu", "止损红线", "授权失效",
            "need_auth", "invalid_grant", "不支持的", "no such file or directory",
        )
    )


class RuntimePoolMixin:
    """Reusable multi-account Colab orchestration mixin usable across any desktop tool plugin."""

    def _init_runtime_pool(
        self,
        *,
        adapter: Any,
        jobs_dir: Path,
        session_prefix: str = "colab",
        remote_workdir: str = "/content/colab_bin",
        remote_worker_filename: str = "",
        default_session_name: str = "colab-task",
        heartbeat_interval_sec: float = 150.0,
        pro_post_idle_stop_sec: float = 180.0,
        pro_warm_heartbeat_sec: float = 240.0,
        t4_retry_schedule_sec: Optional[Sequence[float]] = None,
        t4_quota_cooldown_sec: float = 600.0,
        t4_too_many_cooldown_sec: float = 180.0,
        t4_forbidden_cooldown_sec: float = 180.0,
        pro_assign_retry_delays_sec: Optional[Sequence[float]] = None,
    ) -> None:
        self.adapter = adapter
        self.jobs_dir = Path(jobs_dir).resolve()
        self.jobs_dir.mkdir(parents=True, exist_ok=True)
        self.session_prefix = session_prefix.strip("-") or "colab"
        self.remote_workdir = remote_workdir
        self.remote_worker_filename = remote_worker_filename
        self.default_session_name = default_session_name
        self.heartbeat_interval_sec = max(5.0, float(heartbeat_interval_sec))
        self.pro_post_idle_stop_sec = max(0.0, float(pro_post_idle_stop_sec))
        self.pro_warm_heartbeat_sec = max(5.0, float(pro_warm_heartbeat_sec))
        self.t4_retry_schedule_sec = tuple(t4_retry_schedule_sec or (8.0, 12.0, 18.0, 25.0))
        self.t4_quota_cooldown_sec = max(5.0, float(t4_quota_cooldown_sec))
        self.t4_too_many_cooldown_sec = max(5.0, float(t4_too_many_cooldown_sec))
        self.t4_forbidden_cooldown_sec = max(5.0, float(t4_forbidden_cooldown_sec))
        self.pro_assign_retry_delays_sec = tuple(pro_assign_retry_delays_sec or (6.0, 12.0))

        self._lock = threading.Lock()
        self._jobs: Dict[str, Dict[str, Any]] = {}
        self._cancel_events: Dict[str, threading.Event] = {}
        self._retry_events: Dict[str, threading.Event] = {}
        self._pro_session_epochs: Dict[Tuple[str, str], int] = {}
        self._worker_threads: Dict[str, threading.Thread] = {}
        self._warm_lease_gens: Dict[str, int] = {}
        self._warm_lease_stops: Dict[str, threading.Event] = {}
        self._shutting_down = False
        self._last_remote_rt_sync_mono = 0.0
        self._last_remote_rt_cache: List[Dict[str, Any]] = []
        self._load_existing_jobs()

    def _load_existing_jobs(self) -> None:
        for job_dir in sorted(self.jobs_dir.iterdir()):
            if not job_dir.is_dir():
                continue
            jfile = job_dir / "job.json"
            data = safe_read_json(jfile)
            if not isinstance(data, dict) or not data.get("job_id"):
                continue
            jid = str(data["job_id"])
            if data.get("state") in ACTIVE_JOB_STATES:
                data["state"] = "paused"
                data["active_runtime"] = None
                has_resumable = bool(
                    (job_dir / "manifest.json").is_file()
                    or ((job_dir / "items").is_dir() and any((job_dir / "items").glob("*/manifest.json")))
                )
                data["status_text"] = (
                    "软件曾重启，本地已保存切片断点，可一键断点续跑"
                    if has_resumable
                    else "服务曾重启，任务已暂停（可点击断点续跑）"
                )
                atomic_write_json(jfile, data)
            wl = data.get("warm_lease")
            if isinstance(wl, dict) and wl.get("active"):
                wl["active"] = False
                wl["remaining_sec"] = 0
                atomic_write_json(jfile, data)
            self._jobs[jid] = data

    def _save_job_locked(self, job: Dict[str, Any]) -> None:
        jid = str(job["job_id"])
        atomic_write_json(self.jobs_dir / jid / "job.json", job)

    def _log(self, job_id: str, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        line = f"[{ts}] {msg}"
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return
            logs = job.setdefault("logs", [])
            logs.append(line)
            if len(logs) > 300:
                del logs[: len(logs) - 300]
            job["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
            self._save_job_locked(job)

    def list_jobs(self, limit: int = 30) -> List[Dict[str, Any]]:
        with self._lock:
            items = list(self._jobs.values())
            items.sort(key=lambda x: str(x.get("created_at") or ""), reverse=True)
            return [json.loads(json.dumps(x, ensure_ascii=False)) for x in items[:limit]]

    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            job = self._jobs.get(job_id)
            return json.loads(json.dumps(job, ensure_ascii=False)) if job is not None else None

    def cancel_job(self, job_id: str) -> bool:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return False
            ev = self._cancel_events.get(job_id)
            if ev is not None:
                ev.set()
            rev = self._retry_events.get(job_id)
            if rev is not None:
                rev.set()
            if job.get("state") in ACTIVE_JOB_STATES:
                job["state"] = "cancelled"
                job["status_text"] = "用户已请求停止并清理远端运行时..."
                self._save_job_locked(job)
        return True

    def trigger_retry_now(self, job_id: str) -> bool:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return False
            ev = self._retry_events.get(job_id)
            if ev is not None:
                ev.set()
                return True
        return False

    def cleanup_jobs(self, scope: str = "failed") -> Dict[str, Any]:
        sc = str(scope or "failed").strip().lower()
        if sc not in {"failed", "all_non_active"}:
            sc = "failed"
        to_delete: List[str] = []
        with self._lock:
            for jid, j in list(self._jobs.items()):
                st = str(j.get("state") or "").strip().lower()
                if st in ACTIVE_JOB_STATES or st == "paused":
                    continue
                if sc == "failed" and st not in {"failed", "cancelled"}:
                    continue
                to_delete.append(jid)
            for jid in to_delete:
                self._jobs.pop(jid, None)
                self._cancel_events.pop(jid, None)
                self._retry_events.pop(jid, None)
                self._worker_threads.pop(jid, None)
            remaining = len(self._jobs)

        jobs_root = self.jobs_dir.resolve()
        for jid in to_delete:
            if not re.fullmatch(r"[a-zA-Z0-9_-]{4,80}", jid or ""):
                continue
            jdir = (self.jobs_dir / jid).resolve()
            if jdir.is_relative_to(jobs_root) and jdir != jobs_root and jdir.is_dir():
                shutil.rmtree(jdir, ignore_errors=True)
        return {"deleted": len(to_delete), "deleted_ids": to_delete, "remaining": remaining}

    def resolve_job_file(self, job_id: str, kind: str, filename: str) -> Optional[Path]:
        if not re.fullmatch(r"[a-zA-Z0-9_-]{4,80}", job_id or ""):
            return None
        safe_name = sanitize_filename(filename)
        job_root = (self.jobs_dir / job_id).resolve()
        if not job_root.is_dir():
            return None
        folder_map = {
            "input": job_root / "input",
            "chunks": job_root / "chunks",
            "chunk_outputs": job_root / "outputs",
            "output": job_root / "final",
        }
        base_dir = folder_map.get(kind)
        if base_dir is None:
            return None
        resolved_base = base_dir.resolve()
        target = (resolved_base / safe_name).resolve()
        if not target.is_relative_to(resolved_base) or not target.is_file():
            return None
        return target

    def cancel_all_and_release(self) -> Dict[str, Any]:
        """Cancel all active jobs and stop all tracked Pro/Free runtimes without locking _shutting_down."""
        cancelled_ids: List[str] = []
        with self._lock:
            jids = list(self._jobs.keys())
            threads = list(self._worker_threads.values())
            for jid, job in self._jobs.items():
                if job.get("state") in ACTIVE_JOB_STATES:
                    job["state"] = "cancelled"
                    job["status_text"] = "已请求释放全部云端运行时，任务已停止（断点已保留）。"
                    self._save_job_locked(job)
                    cancelled_ids.append(jid)
            for ev in self._cancel_events.values():
                ev.set()
            for rev in self._retry_events.values():
                rev.set()
            for jid in list(self._warm_lease_gens.keys()):
                self._warm_lease_gens[jid] = self._warm_lease_gens.get(jid, 0) + 1
            for wl_ev in self._warm_lease_stops.values():
                wl_ev.set()
        cur_th = threading.current_thread()
        for th in threads:
            if th is not cur_th and th.is_alive():
                th.join(timeout=3.0)
        stopped: List[Dict[str, str]] = []
        for jid in jids:
            with contextlib.suppress(Exception):
                job = self.get_job(jid)
                if job and (job.get("touched_pro_sessions") or (job.get("warm_lease") or {}).get("active")):
                    stopped.extend(self._stop_all_pro_sessions_for_job(jid))
                if job and job.get("touched_free_sessions"):
                    stopped.extend(self._stop_all_free_sessions_for_job(jid))
        return {"ok": True, "cancelled_jobs": cancelled_ids, "stopped_sessions": stopped}

    def shutdown(self) -> None:
        self._shutting_down = True
        self.cancel_all_and_release()

    # ---------- Pro Warm-Lease Watcher & Reuse ----------

    def _stop_pro_warm_lease_watcher(self, job_id: str) -> None:
        with self._lock:
            self._warm_lease_gens[job_id] = self._warm_lease_gens.get(job_id, 0) + 1
            ev = self._warm_lease_stops.pop(job_id, None)
            if ev is not None:
                ev.set()

    def _start_pro_warm_lease_watcher(self, job_id: str) -> None:
        self._stop_pro_warm_lease_watcher(job_id)
        with self._lock:
            job = self._jobs.get(job_id)
            wl = job.get("warm_lease") if isinstance(job, dict) else None
            if not job or not isinstance(wl, dict) or not wl.get("active"):
                return
            acct = str(wl.get("account") or "")
            sess = str(wl.get("session_name") or "")
            if not acct or not sess:
                return
            gen = self._warm_lease_gens.get(job_id, 0) + 1
            self._warm_lease_gens[job_id] = gen
            stop_ev = threading.Event()
            self._warm_lease_stops[job_id] = stop_ev
            grace_sec = max(0.5, float(self.pro_post_idle_stop_sec))
            hb_gap = max(5.0, float(self.pro_warm_heartbeat_sec))

        def _watch_warm_lease() -> None:
            now_m = time.monotonic()
            deadline = now_m + grace_sec
            send_hb = grace_sec > hb_gap * 1.25
            next_hb_at = (now_m + hb_gap) if send_hb else 0.0
            while not self._shutting_down:
                rem = max(0.0, deadline - time.monotonic())
                with self._lock:
                    if self._warm_lease_gens.get(job_id) != gen:
                        return
                    j = self._jobs.get(job_id)
                    if not j or not isinstance(j.get("warm_lease"), dict) or not j["warm_lease"].get("active"):
                        return
                    j["warm_lease"]["remaining_sec"] = int(round(rem))
                    self._save_job_locked(j)
                if rem <= 0.0:
                    break
                step = min(1.0, rem) if grace_sec <= 15.0 else min(5.0, rem)
                if stop_ev.wait(step):
                    return
                if send_hb and time.monotonic() >= next_hb_at and (deadline - time.monotonic()) > 0.0:
                    next_hb_at = time.monotonic() + hb_gap
                    with contextlib.suppress(Exception):
                        self.adapter.exec_code(
                            account=acct,
                            session_name=sess,
                            code="print('warm_hb')",
                            auto_create=False,
                            timeout_sec=20.0,
                        )
            self._log(job_id, f"⏱️ Pro 热机宽限期已到，自动释放 {acct}/{sess} 止损。")
            self._stop_all_pro_sessions_for_job(job_id)

        threading.Thread(target=_watch_warm_lease, daemon=True).start()

    def find_warm_pro_lease_for_job(
        self,
        reuse_job_id: str,
        *,
        target_accounts: Optional[Sequence[str]] = None,
        target_gpu: Optional[str] = None,
    ) -> Optional[Dict[str, str]]:
        jid = str(reuse_job_id or "").strip()
        if not jid:
            return None
        with self._lock:
            src = self._jobs.get(jid)
            if not src or src.get("mode") != "pro":
                return None
            wl = src.get("warm_lease")
            if not isinstance(wl, dict) or not wl.get("active"):
                return None
            acct = str(wl.get("account") or "").strip()
            sess = str(wl.get("session_name") or "").strip()
            wl_gpu = str(wl.get("gpu") or src.get("gpu") or "").strip().upper()
        if not acct or not sess:
            return None
        if target_accounts and acct not in {str(a) for a in target_accounts}:
            return None
        if target_gpu and wl_gpu and wl_gpu != target_gpu.strip().upper():
            return None
        return {"job_id": jid, "account": acct, "session_name": sess, "gpu": wl_gpu}

    def claim_warm_pro_lease(self, reuse_job_id: str) -> Optional[Dict[str, str]]:
        info = self.find_warm_pro_lease_for_job(reuse_job_id)
        if info is None:
            return None
        self._stop_pro_warm_lease_watcher(info["job_id"])
        with self._lock:
            src = self._jobs.get(info["job_id"])
            if src:
                if isinstance(src.get("warm_lease"), dict):
                    src["warm_lease"]["active"] = False
                    src["warm_lease"]["remaining_sec"] = 0
                src["active_runtime"] = None
                if isinstance(src.get("touched_pro_sessions"), list):
                    src["touched_pro_sessions"] = [
                        p
                        for p in src["touched_pro_sessions"]
                        if not (
                            isinstance(p, dict)
                            and p.get("account") == info["account"]
                            and p.get("session_name") == info["session_name"]
                        )
                    ]
                self._save_job_locked(src)
        return info

    # ---------- Conflict & Session Lifecycle ----------

    def find_account_conflicts(
        self,
        accounts: Sequence[str],
        *,
        check_remote: bool = True,
        exclude_job_id: str = "",
        include_any_active_job: bool = True,
        exclude_sessions: Optional[Sequence[Tuple[str, str]]] = None,
    ) -> List[Dict[str, Any]]:
        excluded_sess_set = {(str(a), str(s)) for a, s in (exclude_sessions or []) if a and s}
        target_set = {str(a).strip() for a in accounts if str(a).strip()}
        if not target_set:
            return []

        conflicts: List[Dict[str, Any]] = []
        seen_keys = set()

        with self._lock:
            for j in self._jobs.values():
                if j.get("state") not in ACTIVE_JOB_STATES:
                    continue
                if exclude_job_id and str(j.get("job_id") or "") == exclude_job_id:
                    continue
                rt = j.get("active_runtime")
                rt_acct = str(rt.get("account") or "") if isinstance(rt, dict) else ""
                rt_sess = str(rt.get("session_name") or "") if isinstance(rt, dict) else ""
                job_accts = [str(a) for a in (j.get("accounts") or [])]
                overlap = [a for a in job_accts if a in target_set]
                rt_overlap = bool(rt_acct and rt_acct in target_set)

                if rt_overlap or overlap:
                    matched_acct = rt_acct if rt_overlap else overlap[0]
                    key = ("job", str(j["job_id"]), matched_acct)
                    if key not in seen_keys:
                        seen_keys.add(key)
                        conflicts.append({
                            "kind": "local_job",
                            "account_overlap": True,
                            "account": matched_acct,
                            "accounts": job_accts,
                            "job_id": str(j["job_id"]),
                            "title": str(j.get("title") or j["job_id"]),
                            "state": str(j.get("state") or ""),
                            "session_name": rt_sess,
                            "managed": True,
                            "hardware": str(j.get("gpu") or "T4"),
                        })
                elif include_any_active_job:
                    primary_acct = rt_acct or (job_accts[0] if job_accts else "当前任务")
                    key = ("global_job", str(j["job_id"]))
                    if key not in seen_keys:
                        seen_keys.add(key)
                        conflicts.append({
                            "kind": "global_active_job",
                            "account_overlap": False,
                            "account": primary_acct,
                            "accounts": job_accts,
                            "job_id": str(j["job_id"]),
                            "title": str(j.get("title") or j["job_id"]),
                            "state": str(j.get("state") or ""),
                            "session_name": rt_sess,
                            "managed": True,
                            "hardware": str(j.get("gpu") or "T4"),
                        })

        if check_remote:
            remote_by_acc: Dict[str, List[Dict[str, Any]]] = {}
            with contextlib.suppress(Exception):
                acct_arg = next(iter(target_set)) if len(target_set) == 1 else None
                rt_res = self.adapter.list_runtimes(account=acct_arg, sync_remote=True)
                self._last_remote_rt_sync_mono = time.monotonic()
                items = list(rt_res.get("runtimes") or [] if isinstance(rt_res, dict) else [])
                self._last_remote_rt_cache = [dict(it) for it in items if isinstance(it, dict)]
                for item in items:
                    if isinstance(item, dict):
                        a_name = str(item.get("account") or "")
                        if a_name in target_set:
                            remote_by_acc.setdefault(a_name, []).append(item)

            local_covered = {c["account"] for c in conflicts if c.get("account_overlap")}
            if target_set.issubset(set(remote_by_acc.keys()) | local_covered):
                for a_name, rts in remote_by_acc.items():
                    for item in rts:
                        sess = str(item.get("session_name") or "")
                        if (a_name, sess) in excluded_sess_set:
                            continue
                        managed = bool(sess and item.get("managed", True))
                        key = ("remote", a_name, sess)
                        if any(c["account"] == a_name and c.get("session_name") == sess and sess for c in conflicts):
                            continue
                        if key not in seen_keys:
                            seen_keys.add(key)
                            conflicts.append({
                                "kind": "remote_runtime",
                                "account_overlap": True,
                                "account": a_name,
                                "job_id": "",
                                "title": "在线 Colab 运行时" if managed else "网页端 Colab 实例",
                                "state": "running",
                                "session_name": sess,
                                "managed": managed,
                                "hardware": str(item.get("hardware") or item.get("accelerator") or "GPU"),
                            })
        return conflicts

    def interrupt_conflicting_work(self, conflicts: List[Dict[str, Any]]) -> None:
        seen_jobs = set()
        seen_sessions = set()
        for c in conflicts:
            old_jid = str(c.get("job_id") or "")
            if old_jid and old_jid not in seen_jobs:
                seen_jobs.add(old_jid)
                self.cancel_job(old_jid)
                th = self._worker_threads.get(old_jid)
                if th is not None and th.is_alive():
                    th.join(timeout=1.5)

        for c in conflicts:
            acct = str(c.get("account") or "")
            sess = str(c.get("session_name") or "")
            managed = bool(c.get("managed", False))
            pair = (acct, sess, managed)
            if not acct or pair in seen_sessions:
                continue
            seen_sessions.add(pair)
            with contextlib.suppress(Exception):
                self.adapter.stop_runtime(
                    account=acct,
                    session_name=sess if (managed and sess) else None,
                    stop_all_for_account=not (managed and sess),
                )

    def _ordered_accounts(self, job: Dict[str, Any]) -> List[str]:
        accounts = list(job.get("accounts") or [])
        if len(accounts) <= 1:
            return accounts
        rt = job.get("active_runtime")
        warm = str(rt.get("account") or "") if isinstance(rt, dict) else ""
        cooldown_rem: Dict[str, float] = {}
        with contextlib.suppress(Exception):
            acc_data = self.adapter.list_accounts(refresh_usage=False)
            raw_list = acc_data.get("accounts") if isinstance(acc_data, dict) else []
            now_utc = datetime.now(timezone.utc)
            for item in (raw_list or []):
                if not isinstance(item, dict):
                    continue
                name = str(item.get("account") or item.get("name") or "")
                cds = item.get("cooldowns")
                if not name or not isinstance(cds, dict):
                    continue
                max_rem = 0.0
                for until_str in cds.values():
                    if not isinstance(until_str, str) or not until_str.strip():
                        continue
                    with contextlib.suppress(ValueError):
                        dt = datetime.fromisoformat(until_str.strip().replace("Z", "+00:00"))
                        if dt.tzinfo is None:
                            dt = dt.replace(tzinfo=timezone.utc)
                        max_rem = max(max_rem, (dt - now_utc).total_seconds())
                if max_rem > 0:
                    cooldown_rem[name] = max_rem
        orig_idx = {a: i for i, a in enumerate(accounts)}
        accounts.sort(
            key=lambda a: (
                0 if (warm and a == warm and cooldown_rem.get(a, 0.0) <= 0.0) else (1 if cooldown_rem.get(a, 0.0) <= 0.0 else 2),
                cooldown_rem.get(a, 0.0),
                orig_idx.get(a, 999),
            )
        )
        return accounts

    def _record_pending_pro_session(self, job_id: str, account: str, session_name: str) -> None:
        acct = str(account or "").strip()
        sess = str(session_name or "").strip()
        if not acct or not sess:
            return
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return
            touched = job.setdefault("touched_pro_sessions", [])
            if not any(isinstance(p, dict) and p.get("account") == acct and p.get("session_name") == sess for p in touched):
                touched.append({"account": acct, "session_name": sess, "pending": True})
                self._save_job_locked(job)

    def _clear_pending_pro_session(self, job_id: str, account: str, session_name: str) -> None:
        acct = str(account or "").strip()
        sess = str(session_name or "").strip()
        if not acct or not sess:
            return
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return
            touched = job.get("touched_pro_sessions")
            if not isinstance(touched, list):
                return
            new_touched = [
                p for p in touched
                if not (isinstance(p, dict) and p.get("account") == acct and p.get("session_name") == sess and p.get("pending"))
            ]
            if len(new_touched) != len(touched):
                job["touched_pro_sessions"] = new_touched
                self._save_job_locked(job)

    def _record_touched_session(self, job_id: str, account: str, session_name: str, mode: str, gpu: str = "") -> None:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return
            job["active_runtime"] = {"account": account, "session_name": session_name, "mode": mode, "gpu": gpu}
            key_list = "touched_pro_sessions" if mode == "pro" else "touched_free_sessions"
            touched = job.setdefault(key_list, [])
            pair = {"account": account, "session_name": session_name}
            replaced = False
            for idx, existing in enumerate(touched):
                if isinstance(existing, dict) and existing.get("account") == account and existing.get("session_name") == session_name:
                    touched[idx] = pair
                    replaced = True
                    break
            if not replaced:
                touched.append(pair)
            self._save_job_locked(job)

    def _release_failed_pro_session(self, job_id: str, account: str, session_name: str, stop_all: bool = False) -> None:
        acct = str(account or "").strip()
        sess = str(session_name or "").strip()
        if not acct or not sess:
            return
        with contextlib.suppress(Exception):
            self.adapter.stop_runtime(account=acct, session_name=sess, stop_all_for_account=bool(stop_all))
            self._log(job_id, f"🛡️ Pro 账号 {acct} 已提前释放异常运行时（{sess}），防止暗烧 CCU")
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return
            touched = job.get("touched_pro_sessions")
            if isinstance(touched, list):
                job["touched_pro_sessions"] = [
                    p for p in touched
                    if not (isinstance(p, dict) and p.get("account") == acct and p.get("session_name") == sess)
                ]
            rt = job.get("active_runtime")
            if isinstance(rt, dict) and rt.get("account") == acct and rt.get("session_name") == sess:
                job["active_runtime"] = None
            self._save_job_locked(job)

    def _stop_all_pro_sessions_for_job(self, job_id: str) -> List[Dict[str, str]]:
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return []
            pairs = list(job.get("touched_pro_sessions") or [])
            rt = job.get("active_runtime")
            if isinstance(rt, dict) and rt.get("account") and rt.get("session_name") and rt.get("mode") == "pro":
                p = {"account": str(rt["account"]), "session_name": str(rt["session_name"])}
                if p not in pairs:
                    pairs.append(p)
            wl = job.get("warm_lease") if isinstance(job.get("warm_lease"), dict) else None
            if wl and wl.get("account") and wl.get("session_name"):
                p = {"account": str(wl["account"]), "session_name": str(wl["session_name"])}
                if p not in pairs:
                    pairs.append(p)
                wl["active"] = False
                wl["remaining_sec"] = 0
            if isinstance(job.get("active_runtime"), dict) and job["active_runtime"].get("mode") == "pro":
                job["active_runtime"] = None
            self._save_job_locked(job)

        self._stop_pro_warm_lease_watcher(job_id)
        stopped: List[Dict[str, str]] = []
        for pair in pairs:
            acct, sess = str(pair.get("account") or ""), str(pair.get("session_name") or "")
            if not acct or not sess:
                continue
            with contextlib.suppress(Exception):
                self.adapter.stop_runtime(account=acct, session_name=sess, stop_all_for_account=False)
                stopped.append({"account": acct, "session_name": sess})
                self._log(job_id, f"🛡️ Pro 运行时已安全释放：{acct} / {sess}")
        with self._lock:
            job = self._jobs.get(job_id)
            if job:
                job["touched_pro_sessions"] = []
                if isinstance(job.get("warm_lease"), dict):
                    job["warm_lease"]["active"] = False
                    job["warm_lease"]["remaining_sec"] = 0
                self._save_job_locked(job)
        return stopped

    def _stop_all_free_sessions_for_job(self, job_id: str) -> List[Dict[str, str]]:
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return []
            pairs = list(job.get("touched_free_sessions") or [])
            rt = job.get("active_runtime")
            if isinstance(rt, dict) and rt.get("account") and rt.get("session_name") and rt.get("mode") == "free":
                p = {"account": str(rt["account"]), "session_name": str(rt["session_name"])}
                if p not in pairs:
                    pairs.append(p)
                job["active_runtime"] = None
            job["touched_free_sessions"] = []
            self._save_job_locked(job)

        stopped: List[Dict[str, str]] = []
        for pair in pairs:
            acct, sess = str(pair.get("account") or ""), str(pair.get("session_name") or "")
            if not acct or not sess:
                continue
            with contextlib.suppress(Exception):
                self.adapter.stop_runtime(account=acct, session_name=sess, stop_all_for_account=False)
                stopped.append({"account": acct, "session_name": sess})
                self._log(job_id, f"🛡️ Free T4 运行时已安全释放：{acct} / {sess}")
        return stopped

    def release_job_runtime(self, job_id: str) -> Dict[str, Any]:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise KeyError(f"任务 {job_id} 不存在")
        stopped = self._stop_all_pro_sessions_for_job(job_id)
        stopped.extend(self._stop_all_free_sessions_for_job(job_id))
        with self._lock:
            job = self._jobs.get(job_id)
            if job:
                job["active_runtime"] = None
                self._save_job_locked(job)
        return {"ok": True, "stopped": stopped}

    def _try_adopt_runtime(
        self,
        job_id: str,
        acct: str,
        gpu: str,
        dead_sessions: set,
        *,
        session_name: str,
    ) -> Optional[Tuple[str, str]]:
        if not hasattr(self.adapter, "adopt_runtime"):
            return None
        try:
            res = self.adapter.adopt_runtime(account=acct, session_name=session_name, gpu=gpu)
        except Exception:
            return None
        if not isinstance(res, dict) or not res.get("adopted"):
            return None
        sess = str(res.get("session_name") or session_name)
        if (acct, sess) in dead_sessions:
            return None
        try:
            probe_res = self.adapter.exec_code(
                account=acct,
                session_name=sess,
                code=build_gpu_ready_probe_code(self.remote_workdir),
                gpu=gpu,
                high_mem=False,
                auto_create=False,
                timeout_sec=45.0,
            )
            if not probe_result_has_gpu(probe_res):
                dead_sessions.add((acct, sess))
                return None
            self._log(job_id, f"⚡ 探查到账号 {acct} 已有就绪的 {gpu}（{sess}），直接接管复用！")
            return acct, sess
        except Exception:
            dead_sessions.add((acct, sess))
            return None

    # ---------- High-Level Session Acquirers ----------

    def _next_pro_session_name(self, job_id: str, acct: str) -> str:
        key = (job_id, acct)
        with self._lock:
            epoch = self._pro_session_epochs.get(key, 0)
            self._pro_session_epochs[key] = epoch + 1
        base = f"{self.session_prefix}-pro-{job_id[-6:]}"
        return base if epoch == 0 else f"{base}-e{epoch}"

    def acquire_pro_session(
        self,
        job_id: str,
        cancel_ev: threading.Event,
        *,
        fallback_gpus: Optional[List[str]] = None,
        min_ccu_guard: float = 0.0,
        pro_wait_timeout_sec: float = 0.0,
        pro_wait_interval_sec: float = 60.0,
    ) -> Tuple[str, str, str, Optional[Dict[str, Any]]]:
        """Acquire a verified GPU Pro session, supporting warm-lease reuse, CCU guard, adopt, L4->T4 fallback, and optional 0-CCU low-freq wait queue."""
        job = self.get_job(job_id) or {}
        gpu = str(job.get("gpu") or "L4").strip().upper()
        high_mem = bool(job.get("high_mem"))
        probe_fn = getattr(self.adapter, "probe_account_eligibility", None)
        last_err: Optional[Exception] = None
        dead_sessions: set = set()
        wait_deadline = time.monotonic() + max(0.0, float(pro_wait_timeout_sec)) if pro_wait_timeout_sec > 0 else 0.0
        wait_round = 0

        while True:
            wait_round += 1
            job = self.get_job(job_id) or job
            candidates = self._ordered_accounts(job)
            warm_rt = job.get("active_runtime") if isinstance(job.get("active_runtime"), dict) else None
            saw_retryable_capacity = False

            for acct in candidates:
                if cancel_ev.is_set() or self._shutting_down:
                    raise InterruptedError("任务已取消")

                if callable(probe_fn) and min_ccu_guard > 0:
                    try:
                        p_info = probe_fn(acct, gpu=gpu)
                        if isinstance(p_info, dict) and p_info.get("ok") and p_info.get("ccu_balance") is not None:
                            bal = float(p_info["ccu_balance"])
                            if bal < min_ccu_guard:
                                self._log(
                                    job_id,
                                    f"🛡️ Pro 账号 {acct} 余额 {bal:.1f} CCU 低于止损红线 ({min_ccu_guard:.1f} CCU)，跳过以防烧穿额度。",
                                )
                                continue
                    except Exception as exc:
                        self._log(
                            job_id,
                            f"⚠️ Pro 账号 {acct} 余额预检异常（{exc}），将继续尝试申请运行时。",
                        )

                warm_sess = (
                    str(warm_rt.get("session_name") or "")
                    if (warm_rt and str(warm_rt.get("account") or "") == acct)
                    else ""
                )
                if warm_sess:
                    try:
                        res = self.adapter.exec_code(
                            account=acct,
                            session_name=warm_sess,
                            code=build_gpu_ready_probe_code(self.remote_workdir),
                            gpu=gpu,
                            high_mem=high_mem,
                            auto_create=False,
                            timeout_sec=45.0,
                        )
                        if probe_result_has_gpu(res):
                            self._log(job_id, f"🔥 [{acct}] 命中 Pro 热机复用（{warm_sess}），零冷启直连！")
                            self._record_touched_session(job_id, acct, warm_sess, "pro", gpu=gpu)
                            return acct, warm_sess, gpu, None
                    except Exception:
                        warm_sess = ""

                retry_delays = self.pro_assign_retry_delays_sec
                attempts = 1 + len(retry_delays)
                fb_list = [g for g in (fallback_gpus or []) if g and g.upper() != gpu]

                for attempt_idx in range(attempts):
                    if cancel_ev.is_set() or self._shutting_down:
                        raise InterruptedError("任务已取消")
                    sess = self._next_pro_session_name(job_id, acct)
                    tag = f"（第 {attempt_idx + 1}/{attempts} 次）" if attempt_idx > 0 else ""
                    fb_note = f"（备选 {'/'.join(fb_list)}）" if fb_list else ""
                    self._log(job_id, f"[{acct}] 正在连接 Pro {gpu}{fb_note} 运行时（{sess}）{tag}...")

                    created_ok = False
                    self._record_pending_pro_session(job_id, acct, sess)
                    try:
                        create_res = self.adapter.create_runtime(
                            account=acct,
                            session_name=sess,
                            gpu=gpu,
                            high_mem=high_mem,
                            fallback_gpus=fb_list or None,
                        )
                        created_ok = True
                        hw_fb = create_res.get("hardware_fallback") if isinstance(create_res, dict) else None
                        eff_gpu = str(
                            (hw_fb.get("to") if isinstance(hw_fb, dict) else None)
                            or create_res.get("gpu")
                            or create_res.get("hardware")
                            or gpu
                        ).strip().upper()
                        if isinstance(hw_fb, dict):
                            self._log(job_id, f"⚠️ [{acct}] {hw_fb.get('from', gpu)} 暂不可用，已自动降级分配为 {eff_gpu}。")
                        ready_res = self.adapter.exec_code(
                            account=acct,
                            session_name=sess,
                            code=build_gpu_ready_probe_code(self.remote_workdir),
                            gpu=eff_gpu,
                            high_mem=high_mem,
                            auto_create=False,
                            timeout_sec=45.0,
                        )
                        self._record_touched_session(job_id, acct, sess, "pro", gpu=eff_gpu)
                        if not probe_result_has_gpu(ready_res):
                            self._release_failed_pro_session(job_id, acct, sess, True)
                            raise RuntimeError(f"Pro 账号 {acct} 分配到无卡 CPU 运行时，已立即停机止损")
                        return acct, sess, eff_gpu, hw_fb
                    except Exception as exc:
                        last_err = exc
                        low_e = str(exc).lower()
                        code_e = str(getattr(exc, "code", "") or "").lower()
                        is_hard = any(t in low_e or t in code_e for t in ("401", "need_auth", "invalid_hardware", "412", "too_many"))
                        is_definite_reject = is_hard or any(t in low_e or t in code_e for t in ("quota", "ineligible", "usage limit"))
                        if (not created_ok) and is_definite_reject:
                            self._clear_pending_pro_session(job_id, acct, sess)
                        is_ambig = (not is_hard) and any(t in low_e or t in code_e for t in ("timed out", "timeout", "503", "502", "504", "connection"))

                        if is_ambig:
                            saw_retryable_capacity = True
                            for cand_g in [gpu, *fb_list]:
                                adopted = self._try_adopt_runtime(job_id, acct, cand_g, dead_sessions, session_name=sess)
                                if adopted is not None:
                                    self._record_touched_session(job_id, adopted[0], adopted[1], "pro", gpu=cand_g)
                                    fb_info = {"from": gpu, "to": cand_g} if cand_g != gpu else None
                                    return adopted[0], adopted[1], cand_g, fb_info

                        if is_failover_error(str(exc), str(getattr(exc, "code", "") or "")) and attempt_idx < len(retry_delays):
                            wait_s = retry_delays[attempt_idx]
                            self._log(job_id, f"⏳ Pro 账号 {acct} 遇瞬态波动，{wait_s:.0f}s 后重试...")
                            if wait_s > 0 and cancel_ev.wait(wait_s):
                                raise InterruptedError("任务已取消")
                            continue
                        if is_failover_error(str(exc), str(getattr(exc, "code", "") or "")):
                            if not is_hard:
                                saw_retryable_capacity = True
                            break
                        raise

            if wait_deadline > 0 and saw_retryable_capacity and time.monotonic() < wait_deadline:
                rem = max(1.0, wait_deadline - time.monotonic())
                sleep_s = min(max(1.0, float(pro_wait_interval_sec)), rem)
                with self._lock:
                    j = self._jobs.get(job_id)
                    if j is not None:
                        j["state"] = "waiting_gpu"
                        j["status_text"] = f"Pro {gpu} 暂时无货，低频排卡中（第 {wait_round} 轮 · 0 CCU 消耗 · 可点立即重问）"
                        self._save_job_locked(j)
                self._log(job_id, f"⏳ Pro {gpu} 暂缺，{int(sleep_s)}s 后自动重问（等待期间不分配机器，0 CCU 消耗）...")
                retry_ev = self._retry_events.setdefault(job_id, threading.Event())
                retry_ev.clear()
                end_t = time.monotonic() + sleep_s
                while time.monotonic() < end_t:
                    if cancel_ev.is_set() or self._shutting_down:
                        raise InterruptedError("任务已取消")
                    if retry_ev.wait(timeout=min(0.5, max(0.05, end_t - time.monotonic()))):
                        retry_ev.clear()
                        self._log(job_id, "⚡ 收到立即重问指令，立刻重新尝试申请 Pro GPU...")
                        break
                with self._lock:
                    j = self._jobs.get(job_id)
                    if j is not None and j.get("state") == "waiting_gpu":
                        j["state"] = "running"
                        self._save_job_locked(j)
                continue
            break

        raise RuntimeError(f"所有选中 Pro 账号均未能获取可用显卡：{last_err or '池内受限或超时'}")

    def acquire_account_free_t4(
        self,
        job_id: str,
        acct: str,
        sess_base: str,
        cancel_ev: threading.Event,
        *,
        attempt_epoch: int = 0,
        dead_sessions: set,
        warm_sessions: Optional[Sequence[str]] = None,
    ) -> Tuple[str, str]:
        """Acquire a ready Free T4 session for a specific account (used by multi-account work-stealing)."""
        for ws in (warm_sessions or []):
            if (acct, ws) in dead_sessions:
                continue
            try:
                res = self.adapter.exec_code(
                    account=acct,
                    session_name=ws,
                    code=build_gpu_ready_probe_code(self.remote_workdir),
                    gpu="T4",
                    high_mem=False,
                    auto_create=False,
                    timeout_sec=35.0,
                )
                if probe_result_has_gpu(res):
                    self._record_touched_session(job_id, acct, ws, "free", gpu="T4")
                    return acct, ws
            except Exception:
                dead_sessions.add((acct, ws))

        sess = sess_base if attempt_epoch == 0 else f"{sess_base}-e{attempt_epoch}"
        probe_fn = getattr(self.adapter, "probe_account_eligibility", None)
        if callable(probe_fn):
            info: Any = None
            with contextlib.suppress(Exception):
                info = probe_fn(acct, gpu="T4")
            if isinstance(info, dict) and info.get("ok"):
                if not info.get("gpu_eligible", True):
                    raise BridgeAdapterError(f"账号 {acct} 暂不可申请免费 T4（配额冷却中）", code="QUOTA_COOLDOWN")
                if int(info.get("assignments_count") or 0) > 0:
                    adopted = self._try_adopt_runtime(job_id, acct, "T4", dead_sessions, session_name=sess)
                    if adopted is not None:
                        self._record_touched_session(job_id, adopted[0], adopted[1], "free", gpu="T4")
                        return adopted
                    raise BridgeAdapterError(f"账号 {acct} 已有网页/远端实例占用 (412)", code="TOO_MANY_ASSIGNMENTS")

        try:
            self.adapter.exec_code(
                account=acct,
                session_name=sess,
                code=build_gpu_ready_probe_code(self.remote_workdir),
                gpu="T4",
                high_mem=False,
                auto_create=True,
                timeout_sec=65.0,
            )
            self._record_touched_session(job_id, acct, sess, "free", gpu="T4")
            return acct, sess
        except Exception as exc:
            low_e = str(exc).lower()
            code_e = str(getattr(exc, "code", "") or "")
            kind = classify_acquire_error(str(exc), code_e)
            if any(t in low_e for t in ("404", "no longer active", "not longer active", "sessionnotfound")) or kind == "forbidden_transient":
                dead_sessions.add((acct, sess))
                with contextlib.suppress(Exception):
                    self.adapter.stop_runtime(account=acct, session_name=sess)
            elif any(t in low_e or t in code_e.lower() for t in ("timed out", "timeout", "rpc_timeout")):
                adopted = self._try_adopt_runtime(job_id, acct, "T4", dead_sessions, session_name=sess)
                if adopted is not None:
                    self._record_touched_session(job_id, adopted[0], adopted[1], "free", gpu="T4")
                    return adopted
            raise
