"""Video enhancement job orchestrator: Free multi-account dynamic chunk sharding & Pro warm-lease execution."""

from __future__ import annotations

import contextlib
import json
import os
import random
import shutil
import threading
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

try:
    from ...core.bridge_adapter import BridgeAdapterError
    from ...core.runtime_pool import (
        ACTIVE_JOB_STATES,
        AccountConflictError,
        RuntimePoolMixin,
        VALID_PRO_GPUS,
        WAIT_POLICY_MAP,
        classify_acquire_error,
        is_failover_error,
        is_non_retryable_remote_error,
        validate_mode_and_accounts,
    )
    from ...core.storage_utils import atomic_write_json, safe_read_json, sanitize_filename
    from .engine_bridge import EngineBridge
except (ImportError, ValueError):
    from core.bridge_adapter import BridgeAdapterError  # type: ignore
    from core.runtime_pool import (  # type: ignore
        ACTIVE_JOB_STATES,
        AccountConflictError,
        RuntimePoolMixin,
        VALID_PRO_GPUS,
        WAIT_POLICY_MAP,
        classify_acquire_error,
        is_failover_error,
        is_non_retryable_remote_error,
        validate_mode_and_accounts,
    )
    from core.storage_utils import atomic_write_json, safe_read_json, sanitize_filename  # type: ignore
    from modules.video_enhance.engine_bridge import EngineBridge  # type: ignore

REMOTE_ENGINE_PATH = "content/video_bin/colab_video_enhance.py"
REMOTE_ENGINE_DISK_PATH = "/content/video_bin/colab_video_enhance.py"


def _build_start_bootstrap_code(env_vars: Dict[str, str]) -> str:
    """Invoke colab_video_enhance.py with VIDEO_MODE=start via explicit JSON env (works on both Bridge & Official MCP)."""
    env_lit = json.dumps(env_vars, ensure_ascii=False)
    script_lit = json.dumps(REMOTE_ENGINE_DISK_PATH)
    return (
        "import json, os, subprocess, sys\n"
        f"env = os.environ.copy()\n"
        f"env.update(json.loads({env_lit!r}))\n"
        "try:\n"
        f"    p = subprocess.run([sys.executable, {script_lit}], env=env, capture_output=True, text=True, timeout=90)\n"
        "except subprocess.TimeoutExpired as exc:\n"
        "    raise RuntimeError('colab_video_enhance start timed out (>90s)') from exc\n"
        "if p.stdout: print(p.stdout, end='')\n"
        "if p.stderr: print(p.stderr, file=sys.stderr, end='')\n"
        "if p.returncode != 0:\n"
        "    raise RuntimeError(f'colab_video_enhance start failed (rc={p.returncode})')\n"
    )


def _build_status_poll_code(out_dir_remote: str) -> str:
    """Lightweight 3-line status check reading worker status.json without importing heavy ML deps."""
    status_lit = json.dumps(f"{out_dir_remote.rstrip('/')}/status.json")
    log_lit = json.dumps(f"{out_dir_remote.rstrip('/')}/worker.log")
    return (
        "import json, os, pathlib\n"
        f"sp = pathlib.Path({status_lit})\n"
        f"lp = pathlib.Path({log_lit})\n"
        "data = json.loads(sp.read_text(encoding='utf-8-sig')) if sp.is_file() else {'state': 'starting'}\n"
        "pid = int(data.get('pid') or 0)\n"
        "alive = False\n"
        "if pid:\n"
        "    try: os.kill(pid, 0); alive = True\n"
        "    except OSError: alive = False\n"
        "data['pid_alive'] = alive\n"
        "if lp.is_file():\n"
        "    lines = lp.read_text(encoding='utf-8', errors='replace').splitlines()\n"
        "    data['log_tail'] = lines[-8:]\n"
        "print('=== VE_STATUS_JSON ===')\n"
        "print(json.dumps(data, ensure_ascii=False))\n"
    )


def _parse_status_stdout(res: Any) -> Dict[str, Any]:
    stdout = str((res or {}).get("stdout") or "") if isinstance(res, dict) else ""
    lines = stdout.splitlines()
    for idx in range(len(lines) - 1, -1, -1):
        ln = lines[idx].strip()
        if ln.startswith("{") and ln.endswith("}"):
            with contextlib.suppress(json.JSONDecodeError):
                obj = json.loads(ln)
                if isinstance(obj, dict):
                    return obj
    return {}


class VideoEnhanceJobManager(RuntimePoolMixin):
    """Multi-account async orchestrator for composable /colab-video pipelines."""

    def __init__(
        self,
        *,
        adapter: Any,
        engine: EngineBridge,
        jobs_dir: Path,
        default_session_name: str = "ve-studio-task",
        poll_interval_sec: float = 12.0,
        heartbeat_interval_sec: float = 150.0,
        pro_post_idle_stop_sec: float = 180.0,
        pro_warm_heartbeat_sec: float = 240.0,
        pro_watchdog_sec: int = 3600,
        free_direct_max_mb: float = 20.0,
        free_direct_max_sec: float = 15.0,
        pro_direct_max_mb: float = 200.0,
        pro_direct_max_sec: float = 180.0,
        t4_retry_schedule_sec: Optional[Sequence[float]] = None,
        pro_assign_retry_delays_sec: Optional[Sequence[float]] = None,
    ) -> None:
        self.engine = engine
        self.poll_interval_sec = max(0.02, float(poll_interval_sec))
        self.pro_watchdog_sec = max(60, int(pro_watchdog_sec))
        self.free_direct_max_mb = float(free_direct_max_mb)
        self.free_direct_max_sec = float(free_direct_max_sec)
        self.pro_direct_max_mb = float(pro_direct_max_mb)
        self.pro_direct_max_sec = float(pro_direct_max_sec)
        self._uploaded_engine_cache: Dict[Tuple[str, str], str] = {}
        self._upload_cache_lock = threading.Lock()

        self._init_runtime_pool(
            adapter=adapter,
            jobs_dir=jobs_dir,
            session_prefix="ve",
            remote_workdir="/content/video_bin",
            remote_worker_filename="colab_video_enhance.py",
            default_session_name=default_session_name,
            heartbeat_interval_sec=heartbeat_interval_sec,
            pro_post_idle_stop_sec=pro_post_idle_stop_sec,
            pro_warm_heartbeat_sec=pro_warm_heartbeat_sec,
            t4_retry_schedule_sec=t4_retry_schedule_sec,
            pro_assign_retry_delays_sec=pro_assign_retry_delays_sec,
        )

    def resolve_job_file(self, job_id: str, kind: str, filename: str = "") -> Optional[Path]:
        if not re_fullmatch_id(job_id):
            return None
        job = self.get_job(job_id)
        job_root = (self.jobs_dir / job_id).resolve()
        if not job_root.is_dir():
            return None

        if kind == "source":
            idx = 0
            if filename.isdigit():
                idx = int(filename)
            if isinstance(job, dict):
                items = job.get("items") or []
                if 0 <= idx < len(items):
                    src_p = Path(str(items[idx].get("source_path") or "")).resolve()
                    if src_p.is_file():
                        return src_p
            return None

        if kind == "output":
            safe_name = sanitize_filename(filename)
            base_dir = (job_root / "final").resolve()
            target = (base_dir / safe_name).resolve()
            if target.is_relative_to(base_dir) and target.is_file():
                return target
            return None

        return super().resolve_job_file(job_id, kind, filename)

    def create_and_start_job(
        self,
        *,
        sources: Sequence[Dict[str, Any]],
        mode: str,
        accounts: Sequence[str],
        account_tiers: Dict[str, str],
        gpu: str = "L4",
        high_mem: bool = False,
        tasks_spec: str = "denoise,sr,vfi",
        requested_scene: str = "auto",
        quality: str = "balanced",
        scale: int = 2,
        sr_model: str = "",
        denoise_backend: str = "auto",
        vfi_mult: int = 2,
        target_fps: Optional[float] = 60.0,
        scene_thresh: float = 0.22,
        codec: str = "h264",
        crf: int = 18,
        keep_audio: bool = True,
        chunk_sec: float = 10.0,
        force_chunk: bool = False,
        wait_policy: str = "balanced_15m",
        min_ccu_guard: float = 15.0,
        pro_auto_stop: bool = False,
        pro_wait_timeout_sec: float = 0.0,
        reuse_warm_job_id: str = "",
        force_interrupt: bool = False,
        allow_parallel: bool = False,
        title: str = "",
    ) -> Dict[str, Any]:
        if not sources:
            raise ValueError("请先选择至少 1 个本地视频文件或压缩包。")
        validated = validate_mode_and_accounts(
            mode=mode,
            accounts=accounts,
            account_tiers=account_tiers,
            gpu=gpu,
            high_mem=high_mem,
        )
        tasks = self.engine.parse_tasks(tasks_spec)

        valid_sources: List[Dict[str, Any]] = []
        for idx, s in enumerate(sources):
            spath = Path(str(s.get("path") or s.get("source_path") or "")).resolve()
            if not spath.is_file():
                raise FileNotFoundError(f"输入视频不存在: {spath}")
            valid_sources.append({
                "item_id": f"item_{idx:04d}",
                "filename": spath.name,
                "source_path": str(spath),
                "source_job_id": s.get("source_job_id"),
            })

        warm_claim: Optional[Dict[str, str]] = None
        if validated["mode"] == "pro" and reuse_warm_job_id:
            warm_claim = self.find_warm_pro_lease_for_job(
                reuse_warm_job_id,
                target_accounts=validated["accounts"],
                target_gpu=validated["gpu"],
            )

        exclude_sess = (
            [(warm_claim["account"], warm_claim["session_name"])]
            if warm_claim
            else None
        )
        conflicts = self.find_account_conflicts(
            validated["accounts"],
            check_remote=(warm_claim is None),
            include_any_active_job=True,
            exclude_sessions=exclude_sess,
        )
        if conflicts and not force_interrupt:
            has_overlap = any(c.get("account_overlap", True) for c in conflicts)
            if not (allow_parallel and not has_overlap):
                raise AccountConflictError(
                    "检测到当前已有正在进行的任务或远端实例。",
                    conflicts=conflicts,
                )
        if conflicts and force_interrupt:
            self.interrupt_conflicting_work(conflicts)

        if warm_claim is not None:
            claimed = self.claim_warm_pro_lease(warm_claim["job_id"])
            warm_claim = claimed

        job_id = f"ve_{time.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        job_dir = self.jobs_dir / job_id
        job_dir.mkdir(parents=True, exist_ok=True)
        (job_dir / "final").mkdir(parents=True, exist_ok=True)

        first_name = valid_sources[0]["filename"]
        display_title = (title or "").strip() or (
            first_name if len(valid_sources) == 1 else f"{first_name} 等 {len(valid_sources)} 个视频"
        )
        wp_key = wait_policy if wait_policy in WAIT_POLICY_MAP else "balanced_15m"
        qual_clean = (quality or "balanced").strip().lower()
        if qual_clean not in {"fast", "balanced", "hq"}:
            qual_clean = "balanced"
        codec_clean = "hevc" if (codec or "").strip().lower() in {"hevc", "h265"} else "h264"

        initial_runtime = (
            {
                "account": warm_claim["account"],
                "session_name": warm_claim["session_name"],
                "mode": "pro",
                "gpu": warm_claim.get("gpu") or validated["gpu"],
            }
            if warm_claim
            else None
        )
        touched_pro = (
            [{"account": warm_claim["account"], "session_name": warm_claim["session_name"]}]
            if warm_claim
            else []
        )

        job_data: Dict[str, Any] = {
            "job_id": job_id,
            "job_kind": "video_enhance",
            "title": display_title,
            "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "mode": validated["mode"],
            "gpu": validated["gpu"],
            "high_mem": validated["high_mem"],
            "accounts": list(validated["accounts"]),
            "account_tiers": {k: str(v or "free").lower() for k, v in account_tiers.items()},
            "tasks": tasks,
            "params": {
                "requested_scene": requested_scene or "auto",
                "quality": qual_clean,
                "scale": 4 if int(scale) >= 4 else 2,
                "sr_model": (sr_model or "").strip(),
                "denoise_backend": (denoise_backend or "auto").strip().lower(),
                "vfi_mult": max(2, int(vfi_mult or 2)),
                "target_fps": float(target_fps) if target_fps else None,
                "scene_thresh": float(scene_thresh),
                "codec": codec_clean,
                "crf": max(10, min(32, int(crf or 18))),
                "keep_audio": bool(keep_audio),
                "chunk_sec": max(3.0, float(chunk_sec or 10.0)),
                "force_chunk": bool(force_chunk),
            },
            "wait_policy": wp_key,
            "min_ccu_guard": max(0.0, float(min_ccu_guard or 0.0)),
            "pro_auto_stop": bool(pro_auto_stop),
            "pro_wait_timeout_sec": max(0.0, float(pro_wait_timeout_sec or 0.0)),
            "state": "running",
            "stage_step": 0,
            "status_text": "正在本地分析视频并准备分片..." if len(valid_sources) == 1 else f"正在本地准备 {len(valid_sources)} 个视频队列...",
            "progress": 0.0,
            "eta_sec": None,
            "items": [
                {
                    **src,
                    "state": "pending",
                    "transfer_mode": "",
                    "scene": {},
                    "models": {},
                    "media": {},
                    "chunks_total": 0,
                    "chunks_done": 0,
                    "output_file": None,
                    "output_url": "",
                    "source_stream_url": f"/api/video-enhance/stream/{job_id}/{i}/source",
                }
                for i, src in enumerate(valid_sources)
            ],
            "chunks_overview": [],
            "account_states": {a: {"account": a, "state": "idle", "chunks_done": 0, "status": "待命"} for a in validated["accounts"]},
            "outputs": [],
            "active_runtime": initial_runtime,
            "touched_pro_sessions": touched_pro,
            "touched_free_sessions": [],
            "warm_lease": {"active": False, "account": "", "session_name": "", "gpu": "", "remaining_sec": 0},
            "hardware_fallback": None,
            "logs": [],
            "error": None,
        }

        cancel_ev = threading.Event()
        retry_ev = threading.Event()
        with self._lock:
            self._jobs[job_id] = job_data
            self._cancel_events[job_id] = cancel_ev
            self._retry_events[job_id] = retry_ev
            self._save_job_locked(job_data)

        self._log(job_id, f"已创建视频增强任务 {job_id}：模式={validated['mode'].upper()} · GPU={validated['gpu']} · 任务={' + '.join(tasks)}")
        t = threading.Thread(target=self._run_job_thread, args=(job_id, False), daemon=True)
        with self._lock:
            self._worker_threads[job_id] = t
        t.start()
        return self.get_job(job_id) or job_data

    def resume_job(
        self,
        job_id: str,
        *,
        accounts: Optional[Sequence[str]] = None,
        account_tiers: Optional[Dict[str, str]] = None,
        wait_policy: Optional[str] = None,
        force_interrupt: bool = False,
        allow_parallel: bool = False,
    ) -> Dict[str, Any]:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise KeyError(f"任务 {job_id} 不存在")
            if job.get("state") in ACTIVE_JOB_STATES:
                raise ValueError("任务正在运行中，无需重复恢复")
            use_accounts = list(accounts) if accounts else list(job.get("accounts") or [])
            use_tiers = dict(account_tiers) if account_tiers else dict(job.get("account_tiers") or {})
            validated = validate_mode_and_accounts(
                mode=str(job.get("mode") or "free"),
                accounts=use_accounts,
                account_tiers=use_tiers,
                gpu=str(job.get("gpu") or "L4"),
                high_mem=bool(job.get("high_mem")),
            )

        conflicts = self.find_account_conflicts(
            validated["accounts"],
            check_remote=True,
            exclude_job_id=job_id,
            include_any_active_job=True,
        )
        if conflicts and not force_interrupt:
            has_overlap = any(c.get("account_overlap", True) for c in conflicts)
            if not (allow_parallel and not has_overlap):
                raise AccountConflictError("检测到当前已有正在进行的任务或远端实例。", conflicts=conflicts)
        if conflicts and force_interrupt:
            self.interrupt_conflicting_work(conflicts)

        cancel_ev = threading.Event()
        retry_ev = threading.Event()
        with self._lock:
            job = self._jobs[job_id]
            job["accounts"] = list(validated["accounts"])
            job["account_tiers"] = {k: str(v or "free").lower() for k, v in use_tiers.items()}
            if wait_policy and wait_policy in WAIT_POLICY_MAP:
                job["wait_policy"] = wait_policy
            job["state"] = "running"
            job["error"] = None
            job["status_text"] = "正在从本地断点恢复未完成分片..."
            self._cancel_events[job_id] = cancel_ev
            self._retry_events[job_id] = retry_ev
            self._save_job_locked(job)

        self._log(job_id, f"🔄 从断点恢复执行任务（保留已完成分片）...")
        t = threading.Thread(target=self._run_job_thread, args=(job_id, True), daemon=True)
        with self._lock:
            self._worker_threads[job_id] = t
        t.start()
        return self.get_job(job_id) or {}

    def _prepare_manifests(self, job_id: str, *, resume: bool) -> List[Dict[str, Any]]:
        job = self.get_job(job_id) or {}
        job_dir = self.jobs_dir / job_id
        params = dict(job.get("params") or {})
        tasks = list(job.get("tasks") or ["denoise", "sr", "vfi"])
        mode = str(job.get("mode") or "free")
        direct_mb = self.pro_direct_max_mb if mode == "pro" else self.free_direct_max_mb
        direct_sec = self.pro_direct_max_sec if mode == "pro" else self.free_direct_max_sec

        manifests: List[Dict[str, Any]] = []
        items = list(job.get("items") or [])
        for idx, item in enumerate(items):
            item_dir = job_dir / "items" / str(item["item_id"])
            split_res = self.engine.split_video(
                video_path=item["source_path"],
                job_dir=item_dir,
                tasks_spec=",".join(tasks),
                requested_scene=str(params.get("requested_scene") or "auto"),
                scale=int(params.get("scale") or 2),
                quality=str(params.get("quality") or "balanced"),
                vfi_mult=int(params.get("vfi_mult") or 2),
                target_fps=params.get("target_fps"),
                chunk_sec=float(params.get("chunk_sec") or 10.0),
                direct_max_mb=direct_mb,
                direct_max_sec=direct_sec,
                force_chunk=bool(params.get("force_chunk", False)) or (mode == "free" and bool(job.get("accounts") and len(job["accounts"]) > 1)),
                resume=resume,
            )
            mf = split_res["manifest"]
            mf_path = Path(split_res["manifest_path"])
            # Reset stale 'running' chunks cleanly when resuming after a crash
            if resume:
                for ch in (mf.get("chunks") or []):
                    if ch.get("status") == "running":
                        self.engine.update_chunk_status(mf_path, chunk_id=ch["chunk_id"], status="pending")
                        ch["status"] = "pending"
            chunks = list(mf.get("chunks") or [])
            done_cnt = sum(1 for c in chunks if c.get("status") == "done" and Path(str(c.get("local_out") or "")).is_file())
            with self._lock:
                j = self._jobs[job_id]
                it_entry = j["items"][idx]
                it_entry["transfer_mode"] = mf.get("transfer_mode")
                it_entry["scene"] = mf.get("scene") or {}
                it_entry["models"] = mf.get("models") or {}
                it_entry["media"] = mf.get("source") or {}
                it_entry["chunks_total"] = len(chunks)
                it_entry["chunks_done"] = done_cnt
                if done_cnt >= len(chunks) and chunks:
                    it_entry["state"] = "merging"
                else:
                    it_entry["state"] = "running"
                self._save_job_locked(j)
            manifests.append({"item_idx": idx, "item_id": item["item_id"], "manifest_path": mf_path, "manifest": mf})
            self._log(
                job_id,
                f"🎬 [{item['filename']}] 侦测场景={mf.get('scene', {}).get('effective_scene', 'general')} · 模式={mf.get('transfer_mode')} · 分片={len(chunks)} 段（已完成 {done_cnt} 段）",
            )
        self._refresh_chunks_snapshot(job_id, manifests)
        return manifests

    def _refresh_chunks_snapshot(self, job_id: str, manifests: Sequence[Dict[str, Any]]) -> None:
        overview: List[Dict[str, Any]] = []
        total_units = 0.0
        done_units = 0.0
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return
            for m_entry in manifests:
                idx = m_entry["item_idx"]
                chunks = list((m_entry["manifest"].get("chunks") or []))
                it_done = 0
                for c in chunks:
                    total_units += 100.0
                    st = str(c.get("status") or "pending")
                    pct = float(c.get("progress_pct") or (100.0 if st == "done" else 0.0))
                    done_units += pct if st != "done" else 100.0
                    if st == "done":
                        it_done += 1
                    overview.append({
                        "item_idx": idx,
                        "chunk_id": c["chunk_id"],
                        "status": st,
                        "account": c.get("account"),
                        "gpu": c.get("gpu"),
                        "progress_pct": round(pct, 1),
                        "stage": c.get("stage") or "",
                        "error": c.get("error") or "",
                    })
                if idx < len(job["items"]):
                    job["items"][idx]["chunks_done"] = it_done
            job["chunks_overview"] = overview
            if total_units > 0:
                job["progress"] = round(min(96.0, (done_units / total_units) * 95.0), 1)
            self._save_job_locked(job)

    def _ensure_remote_engine_uploaded(self, account: str, session_name: str) -> None:
        script_path, sha = self.engine.cloud_script_path_and_hash()
        key = (account, session_name)
        with self._upload_cache_lock:
            if self._uploaded_engine_cache.get(key) == sha:
                return
        self.adapter.upload_file(
            account=account,
            session_name=session_name,
            local_path=str(script_path),
            remote_path=REMOTE_ENGINE_PATH,
            timeout_sec=120.0,
        )
        with self._upload_cache_lock:
            self._uploaded_engine_cache[key] = sha

    def _execute_chunk_on_session(
        self,
        *,
        job_id: str,
        item_idx: int,
        manifest_entry: Dict[str, Any],
        chunk: Dict[str, Any],
        manifests: Sequence[Dict[str, Any]],
        acct: str,
        sess: str,
        gpu: str,
        mode: str,
        cancel_ev: threading.Event,
    ) -> None:
        if cancel_ev.is_set() or self._shutting_down:
            raise InterruptedError("任务已取消")

        job = self.get_job(job_id) or {}
        params = dict(job.get("params") or {})
        mf = manifest_entry["manifest"]
        mf_path: Path = manifest_entry["manifest_path"]
        transfer_mode = str(mf.get("transfer_mode") or "chunked")
        tasks = list(job.get("tasks") or ["denoise", "sr", "vfi"])
        scene_eff = str((mf.get("scene") or {}).get("effective_scene") or "general")
        chunk_id = str(chunk["chunk_id"])
        item_id = str(manifest_entry["item_id"])
        out_dir_remote = f"/content/video_out/{job_id}/{item_id}/{chunk_id}"
        remote_in_rel = f"content/video_in/{job_id}/{item_id}/{chunk_id}{Path(chunk['local_in']).suffix or '.mp4'}"
        remote_out_rel = f"content/video_out/{job_id}/{item_id}/{chunk_id}.mp4"

        self._ensure_remote_engine_uploaded(acct, sess)
        self.adapter.upload_file(
            account=acct,
            session_name=sess,
            local_path=str(chunk["local_in"]),
            remote_path=remote_in_rel,
            timeout_sec=240.0,
        )

        env_vars: Dict[str, str] = {
            "VIDEO_MODE": "start",
            "VIDEO_SCRIPT_PATH": REMOTE_ENGINE_DISK_PATH,
            "VIDEO_TASKS": ",".join(tasks),
            "VIDEO_SCENE": scene_eff,
            "VIDEO_QUALITY": str(params.get("quality") or "balanced"),
            "VIDEO_SCALE": str(params.get("scale") or 2),
            "VIDEO_DENOISE_BACKEND": str(params.get("denoise_backend") or "auto"),
            "VIDEO_VFI_MULT": str(params.get("vfi_mult") or 2),
            "VIDEO_SCENE_THRESH": str(params.get("scene_thresh") or 0.22),
            "VIDEO_CODEC": str(params.get("codec") or "h264"),
            "VIDEO_CRF": str(params.get("crf") or 18),
            "VIDEO_KEEP_AUDIO": "1" if (params.get("keep_audio", True) and transfer_mode == "direct") else "0",
            "VIDEO_CLEANUP_INPUT": "1",
            "VIDEO_INPUT": f"/{remote_in_rel}",
            "VIDEO_OUTPUT": f"/{remote_out_rel}",
            "VIDEO_OUT_DIR": out_dir_remote,
        }
        if params.get("sr_model"):
            env_vars["VIDEO_SR_MODEL"] = str(params["sr_model"])
        if params.get("target_fps"):
            env_vars["VIDEO_TARGET_FPS"] = str(params["target_fps"])
        if mode == "pro":
            env_vars["VIDEO_MAX_RUNTIME_SEC"] = str(self.pro_watchdog_sec)

        with self._lock:
            j = self._jobs.get(job_id)
            if j:
                j["stage_step"] = 2
                j["status_text"] = f"[{acct} · {gpu}] 正在增强 {item_id}/{chunk_id}（{' + '.join(tasks)}）..."
                self._save_job_locked(j)

        start_res = self.adapter.exec_code(
            account=acct,
            session_name=sess,
            code=_build_start_bootstrap_code(env_vars),
            gpu=gpu,
            high_mem=bool(job.get("high_mem")),
            auto_create=False,
            timeout_sec=90.0,
        )
        if isinstance(start_res, dict) and not start_res.get("ok", True):
            raise RuntimeError(str(start_res.get("error") or start_res.get("stderr") or "云端启动增强引擎失败"))

        poll_code = _build_status_poll_code(out_dir_remote)
        dead_grace_polls = 0
        transient_poll_failures = 0
        final_meta: Dict[str, Any] = {}
        while not self._shutting_down:
            if cancel_ev.is_set():
                with contextlib.suppress(Exception):
                    self.adapter.exec_code(
                        account=acct,
                        session_name=sess,
                        code=_build_start_bootstrap_code({"VIDEO_MODE": "stop", "VIDEO_OUT_DIR": out_dir_remote}),
                        auto_create=False,
                        timeout_sec=20.0,
                    )
                raise InterruptedError("任务已取消")

            if cancel_ev.wait(self.poll_interval_sec):
                continue

            try:
                poll_res = self.adapter.exec_code(
                    account=acct,
                    session_name=sess,
                    code=poll_code,
                    gpu=gpu,
                    high_mem=bool(job.get("high_mem")),
                    auto_create=False,
                    timeout_sec=45.0,
                )
                transient_poll_failures = 0
            except Exception as poll_exc:
                err_s = str(poll_exc)
                err_low = err_s.lower()
                err_code = str(getattr(poll_exc, "code", "") or "")
                session_gone = any(t in err_low for t in ("404", "no longer active", "not longer active", "sessionnotfound"))
                if (not session_gone) and is_failover_error(err_s, err_code) and transient_poll_failures < 3:
                    transient_poll_failures += 1
                    self._log(
                        job_id,
                        f"⚠️ [{acct}] 轮询状态遇瞬态网络波动（第 {transient_poll_failures}/3 次），继续保持任务等待恢复: {err_s[:80]}",
                    )
                    continue
                raise
            st = _parse_status_stdout(poll_res)
            state_val = str(st.get("state") or "running").lower()
            pct_val = float(st.get("progress_pct") or 0.0)
            stage_val = str(st.get("stage") or "rendering")
            eta_val = st.get("eta_sec")

            chunk["progress_pct"] = pct_val
            chunk["stage"] = stage_val
            self._refresh_chunks_snapshot(job_id, manifests)
            with self._lock:
                j_up = self._jobs.get(job_id)
                if j_up and eta_val is not None:
                    j_up["eta_sec"] = eta_val
                    self._save_job_locked(j_up)

            if state_val == "done":
                final_meta = {
                    k: st[k]
                    for k in ("models", "encoder_used", "effective_models", "encoders_used", "elapsed_sec", "out_resolution", "out_fps", "peak_vram_mb")
                    if k in st
                }
                break
            if state_val == "failed":
                tail = "\n".join(st.get("log_tail") or [])
                raise RuntimeError(str(st.get("error") or tail or f"{chunk_id} 云端执行失败"))
            if st and (st.get("pid") and not st.get("pid_alive", True)):
                dead_grace_polls += 1
                if dead_grace_polls >= 2:
                    tail = "\n".join(st.get("log_tail") or [])
                    raise RuntimeError(f"云端 worker 进程意外退出 ({chunk_id}): {tail or 'no status update'}")
            else:
                dead_grace_polls = 0

        local_out = Path(chunk["local_out"]).resolve()
        self.adapter.download_file(
            account=acct,
            session_name=sess,
            remote_path=remote_out_rel,
            local_path=str(local_out),
            timeout_sec=240.0,
        )
        if not local_out.is_file() or local_out.stat().st_size == 0:
            raise RuntimeError(f"下载增强切片失败或文件为空: {local_out}")

        with self._lock:
            chunk["status"] = "done"
            chunk["progress_pct"] = 100.0
            chunk["stage"] = "completed"
            chunk["account"] = acct
            chunk["gpu"] = gpu
            self.engine.update_chunk_status(
                mf_path,
                chunk_id=chunk_id,
                status="done",
                account=acct,
                gpu=gpu,
                local_out=str(local_out),
                meta=final_meta or None,
            )
        self._refresh_chunks_snapshot(job_id, manifests)
        self._log(job_id, f"✅ [{acct} · {gpu}] {item_id}/{chunk_id} 增强并落盘完成")

    def _finalize_item(self, job_id: str, manifest_entry: Dict[str, Any]) -> Dict[str, Any]:
        mf_path: Path = manifest_entry["manifest_path"]
        mf = manifest_entry["manifest"]
        idx = int(manifest_entry["item_idx"])
        job_dir = self.jobs_dir / job_id
        src_name = Path(str((mf.get("source") or {}).get("filename") or f"video_{idx}")).stem
        tasks_tag = "_".join(mf.get("tasks") or ["enhanced"])
        out_path = job_dir / "final" / f"{sanitize_filename(src_name)}.{tasks_tag}.mp4"
        merge_res = self.engine.merge_video(mf_path, output_path=out_path)
        dl_url = f"/api/jobs/{job_id}/files/output/{out_path.name}"
        stream_url = f"/api/video-enhance/stream/{job_id}/{idx}/output"

        eff_models = merge_res.get("models") or merge_res.get("effective_models") or mf.get("models") or {}
        out_media = merge_res.get("output_media") or merge_res.get("media") or {}
        enc_list = merge_res.get("encoders_used") or []
        with self._lock:
            j = self._jobs[job_id]
            j["items"][idx]["state"] = "completed"
            j["items"][idx]["output_file"] = out_path.name
            j["items"][idx]["output_path"] = str(out_path)
            j["items"][idx]["output_url"] = dl_url
            j["items"][idx]["output_stream_url"] = stream_url
            j["items"][idx]["output_media"] = out_media
            j["items"][idx]["effective_models"] = eff_models
            j["items"][idx]["encoders_used"] = enc_list
            out_entry = {
                "item_idx": idx,
                "filename": out_path.name,
                "path": str(out_path),
                "url": dl_url,
                "stream_url": stream_url,
                "media": out_media,
                "effective_models": eff_models,
                "encoders_used": enc_list,
            }
            j["outputs"] = [o for o in (j.get("outputs") or []) if o.get("item_idx") != idx] + [out_entry]
            self._save_job_locked(j)
        self._log(job_id, f"🎞️ 合成完成：{out_path.name}")
        return merge_res

    def _set_free_account_state(self, job_id: str, acct: str, **kw: Any) -> None:
        with self._lock:
            j = self._jobs.get(job_id)
            if not j:
                return
            st = j.setdefault("account_states", {}).setdefault(acct, {"account": acct})
            st.update(kw)
            self._save_job_locked(j)

    def _run_free_account_worker(
        self,
        *,
        job_id: str,
        acct: str,
        manifests: Sequence[Dict[str, Any]],
        cancel_ev: threading.Event,
        ctx: Dict[str, Any],
    ) -> None:
        work_cond: threading.Condition = ctx["work_cond"]
        pending: deque[Tuple[Dict[str, Any], Dict[str, Any]]] = ctx["pending"]
        max_wait_sec: float = ctx["max_wait_sec"]
        start_mono: float = ctx["start_mono"]
        fatal_errors: List[Exception] = ctx["fatal_errors"]
        fatal_lock: threading.Lock = ctx["fatal_lock"]
        dead_sessions: set = ctx["dead_sessions"]
        cooldown_until: Dict[str, float] = ctx["cooldown_until"]
        auth_fail_counts: Dict[str, int] = ctx["auth_fail_counts"]

        epoch = 0
        warm_sess: Optional[str] = None
        sess_base = f"{self.session_prefix}-free-{job_id[-6:]}"
        try:
            while not self._shutting_down and not cancel_ev.is_set():
                with work_cond:
                    while not pending and ctx["in_flight"] > 0 and not self._shutting_down and not cancel_ev.is_set():
                        work_cond.wait(timeout=0.2)
                    if self._shutting_down or cancel_ev.is_set() or not pending:
                        break
                    m_entry, chunk = pending.popleft()
                    ctx["in_flight"] += 1

                requeued = False
                try:
                    cd = cooldown_until.get(acct, 0.0)
                    now_m = time.monotonic()
                    if cd > now_m:
                        rem = cd - now_m
                        if max_wait_sec > 0 and (now_m - start_mono) + rem >= max_wait_sec:
                            raise TimeoutError(f"账号 {acct} 冷却等待超过上限")
                        self._set_free_account_state(job_id, acct, state="cooldown", status=f"冷却避让 {int(rem)}s")
                        with work_cond:
                            pending.appendleft((m_entry, chunk))
                            ctx["in_flight"] -= 1
                            requeued = True
                            work_cond.notify_all()
                        if cancel_ev.wait(min(rem, 5.0)):
                            break
                        continue

                    if not warm_sess:
                        self._set_free_account_state(job_id, acct, state="acquiring", status="正在申请 Free T4...")
                        _, warm_sess = self.acquire_account_free_t4(
                            job_id,
                            acct,
                            sess_base,
                            cancel_ev,
                            attempt_epoch=epoch,
                            dead_sessions=dead_sessions,
                        )
                        epoch += 1

                    self._set_free_account_state(job_id, acct, state="running", status=f"执行 {chunk['chunk_id']}")
                    chunk["status"] = "running"
                    chunk["account"] = acct
                    chunk["gpu"] = "T4"
                    self._refresh_chunks_snapshot(job_id, manifests)

                    self._execute_chunk_on_session(
                        job_id=job_id,
                        item_idx=m_entry["item_idx"],
                        manifest_entry=m_entry,
                        chunk=chunk,
                        manifests=manifests,
                        acct=acct,
                        sess=warm_sess,
                        gpu="T4",
                        mode="free",
                        cancel_ev=cancel_ev,
                    )
                    with work_cond:
                        ctx["in_flight"] -= 1
                        requeued = True
                        work_cond.notify_all()
                    with self._lock:
                        j = self._jobs.get(job_id)
                        if j:
                            st = j.setdefault("account_states", {}).setdefault(acct, {"account": acct})
                            st["chunks_done"] = int(st.get("chunks_done") or 0) + 1
                            st["state"] = "idle"
                            st["status"] = "已复用 T4，领取下一分片..."
                            self._save_job_locked(j)
                except InterruptedError:
                    if not requeued:
                        chunk["status"] = "pending"
                        with work_cond:
                            pending.appendleft((m_entry, chunk))
                            ctx["in_flight"] -= 1
                            work_cond.notify_all()
                    break
                except Exception as exc:
                    if not requeued:
                        chunk["status"] = "pending"
                        chunk["error"] = str(exc)[:180]
                        with work_cond:
                            pending.append((m_entry, chunk))
                            ctx["in_flight"] -= 1
                            work_cond.notify_all()
                        self._refresh_chunks_snapshot(job_id, manifests)

                    msg_s = str(exc)
                    code_s = str(getattr(exc, "code", "") or "")
                    kind = classify_acquire_error(msg_s, code_s)

                    if kind == "auth":
                        auth_fail_counts[acct] = auth_fail_counts.get(acct, 0) + 1
                        if auth_fail_counts[acct] >= 2:
                            self._set_free_account_state(job_id, acct, state="auth_error", status="Google 授权失效（已复检确认，交由其他号接力）")
                            self._log(job_id, f"⚠️ [{acct}] 连续 2 次授权失效，已将 {chunk['chunk_id']} 退回队列交由池内其他账号接力。")
                            break
                        cooldown_until[acct] = time.monotonic() + 8.0
                        self._set_free_account_state(job_id, acct, state="cooldown", status="授权波动，8s 后复检一次...")
                        self._log(job_id, f"⚠️ [{acct}] 首次遇授权波动，8s 后自动复检一次以防误踢。")
                        continue

                    auth_fail_counts[acct] = 0
                    if is_non_retryable_remote_error(msg_s, code_s):
                        with fatal_lock:
                            fatal_errors.append(exc)
                        self._set_free_account_state(job_id, acct, state="failed", status=f"停止: {msg_s[:60]}")
                        break

                    if warm_sess:
                        dead_sessions.add((acct, warm_sess))
                        with self._upload_cache_lock:
                            self._uploaded_engine_cache.pop((acct, warm_sess), None)
                        with contextlib.suppress(Exception):
                            self.adapter.stop_runtime(account=acct, session_name=warm_sess)
                        warm_sess = None
                    epoch += 1

                    delay_s = (
                        self.t4_forbidden_cooldown_sec
                        if kind == "forbidden_transient"
                        else (
                            self.t4_too_many_cooldown_sec
                            if kind == "too_many"
                            else (
                                self.t4_quota_cooldown_sec
                                if kind == "quota"
                                else min(25.0, self.t4_retry_schedule_sec[min(epoch - 1, len(self.t4_retry_schedule_sec) - 1)])
                            )
                        )
                    )
                    if max_wait_sec > 0 and (time.monotonic() - start_mono) + delay_s >= max_wait_sec:
                        self._set_free_account_state(job_id, acct, state="timeout", status=f"已超时: {msg_s[:50]}")
                        break
                    cooldown_until[acct] = time.monotonic() + delay_s
                    self._set_free_account_state(job_id, acct, state="cooldown", status=f"异常退回重试 ({int(delay_s)}s): {msg_s[:40]}")
                    self._log(job_id, f"♻️ [{acct}] {chunk['chunk_id']} 遇波动退回队列重派（{msg_s[:90]}）")
        finally:
            if warm_sess:
                with self._upload_cache_lock:
                    self._uploaded_engine_cache.pop((acct, warm_sess), None)
                with contextlib.suppress(Exception):
                    self.adapter.stop_runtime(account=acct, session_name=warm_sess)
                warm_sess = None
            with work_cond:
                work_cond.notify_all()

    def _run_free_work_stealing(
        self,
        *,
        job_id: str,
        manifests: Sequence[Dict[str, Any]],
        cancel_ev: threading.Event,
    ) -> None:
        job = self.get_job(job_id) or {}
        accounts = self._ordered_accounts(job)
        pending: deque[Tuple[Dict[str, Any], Dict[str, Any]]] = deque()
        for m_entry in manifests:
            for ch in (m_entry["manifest"].get("chunks") or []):
                if ch.get("status") != "done" or not Path(str(ch.get("local_out") or "")).is_file():
                    ch["status"] = "pending"
                    pending.append((m_entry, ch))

        if not pending:
            return

        policy_key = str(job.get("wait_policy") or "balanced_15m")
        ctx: Dict[str, Any] = {
            "work_cond": threading.Condition(),
            "pending": pending,
            "in_flight": 0,
            "max_wait_sec": float((WAIT_POLICY_MAP.get(policy_key) or WAIT_POLICY_MAP["balanced_15m"])["max_wait_sec"]),
            "start_mono": time.monotonic(),
            "fatal_errors": [],
            "fatal_lock": threading.Lock(),
            "dead_sessions": set(),
            "cooldown_until": {},
            "auth_fail_counts": {},
        }

        with ThreadPoolExecutor(max_workers=max(1, min(4, len(accounts)))) as pool:
            futs = [
                pool.submit(
                    self._run_free_account_worker,
                    job_id=job_id,
                    acct=a,
                    manifests=manifests,
                    cancel_ev=cancel_ev,
                    ctx=ctx,
                )
                for a in accounts
            ]
            for f in futs:
                with contextlib.suppress(Exception):
                    f.result()

        if cancel_ev.is_set() or self._shutting_down:
            raise InterruptedError("任务已取消")
        if ctx["fatal_errors"]:
            raise ctx["fatal_errors"][0]
        unfinished = [
            ch["chunk_id"]
            for m_entry in manifests
            for ch in (m_entry["manifest"].get("chunks") or [])
            if ch.get("status") != "done"
        ]
        if unfinished:
            raise RuntimeError(f"Free 账号池均暂不可用或等待超时，仍有 {len(unfinished)} 个分片待续跑：{unfinished[:4]}")

    def _run_pro_sequential(
        self,
        *,
        job_id: str,
        manifests: Sequence[Dict[str, Any]],
        cancel_ev: threading.Event,
    ) -> Tuple[str, str, str]:
        job = self.get_job(job_id) or {}
        gpu = str(job.get("gpu") or "L4").upper()
        fallback_gpus = ["T4"] if gpu != "T4" else None
        acct, sess, eff_gpu, hw_fb = self.acquire_pro_session(
            job_id,
            cancel_ev,
            fallback_gpus=fallback_gpus,
            min_ccu_guard=float(job.get("min_ccu_guard") or 0.0),
            pro_wait_timeout_sec=float(job.get("pro_wait_timeout_sec") or 0.0),
        )
        if hw_fb is not None:
            with self._lock:
                j_fb = self._jobs.get(job_id)
                if j_fb:
                    j_fb["hardware_fallback"] = hw_fb
                    j_fb["gpu"] = eff_gpu
                    self._save_job_locked(j_fb)

        for m_entry in manifests:
            for chunk in (m_entry["manifest"].get("chunks") or []):
                if chunk.get("status") == "done" and Path(str(chunk.get("local_out") or "")).is_file():
                    continue
                chunk["status"] = "running"
                chunk["account"] = acct
                chunk["gpu"] = eff_gpu
                self._refresh_chunks_snapshot(job_id, manifests)
                self._execute_chunk_on_session(
                    job_id=job_id,
                    item_idx=m_entry["item_idx"],
                    manifest_entry=m_entry,
                    chunk=chunk,
                    manifests=manifests,
                    acct=acct,
                    sess=sess,
                    gpu=eff_gpu,
                    mode="pro",
                    cancel_ev=cancel_ev,
                )
        return acct, sess, eff_gpu

    def _run_job_thread(self, job_id: str, resume: bool) -> None:
        with self._lock:
            cancel_ev = self._cancel_events.get(job_id) or threading.Event()
        job = self.get_job(job_id) or {}
        mode = str(job.get("mode") or "free")
        pro_acct = ""
        pro_sess = ""
        pro_gpu = str(job.get("gpu") or "L4")

        try:
            manifests = self._prepare_manifests(job_id, resume=resume)
            with self._lock:
                j = self._jobs[job_id]
                j["stage_step"] = 1
                j["status_text"] = "分片就绪，正在连接 Colab GPU 并加载模型..."
                self._save_job_locked(j)

            if mode == "free":
                self._run_free_work_stealing(job_id=job_id, manifests=manifests, cancel_ev=cancel_ev)
            else:
                pro_acct, pro_sess, pro_gpu = self._run_pro_sequential(
                    job_id=job_id, manifests=manifests, cancel_ev=cancel_ev
                )

            with self._lock:
                j = self._jobs[job_id]
                j["stage_step"] = 3
                j["status_text"] = "全部切片增强完毕，正在本地无损合片并封装原音轨..."
                self._save_job_locked(j)

            for m_entry in manifests:
                if cancel_ev.is_set() or self._shutting_down:
                    raise InterruptedError("任务已取消")
                self._finalize_item(job_id, m_entry)

            with self._lock:
                j = self._jobs[job_id]
                j["state"] = "completed"
                j["stage_step"] = 4
                j["progress"] = 100.0
                j["eta_sec"] = 0.0
                j["status_text"] = "增强并合片完成！可在下方实时对比预览与下载成品。"
                if mode == "pro" and not j.get("pro_auto_stop") and self.pro_post_idle_stop_sec > 0 and pro_acct and pro_sess:
                    j["warm_lease"] = {
                        "active": True,
                        "account": pro_acct,
                        "session_name": pro_sess,
                        "gpu": pro_gpu,
                        "remaining_sec": int(round(self.pro_post_idle_stop_sec)),
                    }
                self._save_job_locked(j)

            if mode == "pro":
                job_now = self.get_job(job_id) or {}
                if job_now.get("pro_auto_stop") or self.pro_post_idle_stop_sec <= 0:
                    self._stop_all_pro_sessions_for_job(job_id)
                elif pro_acct and pro_sess:
                    self._log(job_id, f"🔥 Pro 热机宽限保活 {int(self.pro_post_idle_stop_sec)}s（可连拍下一条，超时自动释卡止损）。")
                    self._start_pro_warm_lease_watcher(job_id)
            else:
                self._stop_all_free_sessions_for_job(job_id)

        except InterruptedError:
            self._stop_all_pro_sessions_for_job(job_id)
            self._stop_all_free_sessions_for_job(job_id)
            with self._lock:
                j = self._jobs.get(job_id)
                if j:
                    j["state"] = "cancelled"
                    j["status_text"] = "任务已停止，已完成切片已保留断点。"
                    self._save_job_locked(j)
            self._log(job_id, "🛑 任务已停止，云端运行时已尝试清理。")
        except Exception as exc:
            self._stop_all_pro_sessions_for_job(job_id)
            self._stop_all_free_sessions_for_job(job_id)
            with self._lock:
                j = self._jobs.get(job_id)
                if j:
                    j["state"] = "failed"
                    j["error"] = str(exc)
                    j["status_text"] = f"执行中止（可点断点续跑）: {exc}"
                    self._save_job_locked(j)
            self._log(job_id, f"❌ 任务异常：{exc}")


def re_fullmatch_id(val: str) -> bool:
    import re
    return bool(re.fullmatch(r"[a-zA-Z0-9_-]{4,80}", val or ""))
