from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional

TOOL_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = TOOL_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from core.runtime_pool import AccountConflictError  # noqa: E402
from core.storage_utils import find_ffmpeg_binaries  # noqa: E402
from modules.video_enhance.engine_bridge import EngineBridge  # noqa: E402
from modules.video_enhance.job_manager import VideoEnhanceJobManager  # noqa: E402

CREATE_NO_WINDOW = 0x08000000


def _make_sample_mp4(dst: Path, *, duration_sec: float = 2.4, color: str = "navy") -> Path:
    ff = find_ffmpeg_binaries()
    if not ff["ok"]:
        raise RuntimeError("FFmpeg not available for video test")
    dst.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        ff["ffmpeg"], "-y",
        "-f", "lavfi", "-i", f"color=c={color}:s=160x90:r=15:d={duration_sec}",
        "-f", "lavfi", "-i", f"sine=frequency=440:sample_rate=22050:duration={duration_sec}",
        "-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "aac", "-shortest",
        str(dst),
    ]
    subprocess.run(cmd, check=True, capture_output=True, creationflags=CREATE_NO_WINDOW)
    return dst


class FakeVideoEnhanceAdapter:
    """Thread-safe in-memory Colab simulator writing real MP4 bytes for end-to-end manager verification."""

    def __init__(
        self,
        sample_chunk_mp4: Path,
        *,
        fail_first_for_account: str = "",
        transient_poll_errors: int = 0,
        permanent_fail_account: str = "",
        slow_fail_delay_sec: float = 0.0,
    ) -> None:
        self.sample_chunk_bytes = sample_chunk_mp4.read_bytes()
        self.fail_first_for_account = fail_first_for_account
        self.failed_once = False
        self.transient_poll_errors_left = transient_poll_errors
        self.permanent_fail_account = permanent_fail_account
        self.slow_fail_delay_sec = slow_fail_delay_sec
        self.lock = threading.Lock()
        self.created_sessions: List[Dict[str, Any]] = []
        self.stopped_sessions: List[Dict[str, Any]] = []
        self.uploaded_paths: List[str] = []
        self.remote_state: Dict[tuple[str, str], Dict[str, Any]] = {}

    def health_check(self) -> Dict[str, Any]:
        return {"ok": True, "mode": "fake"}

    def list_accounts(self, refresh_usage: bool = False) -> Dict[str, Any]:
        return {"accounts": []}

    def list_runtimes(self, account: Optional[str] = None, sync_remote: bool = True) -> Dict[str, Any]:
        return {"runtimes": []}

    def probe_account_eligibility(self, account: str, gpu: str = "T4") -> Dict[str, Any]:
        return {"ok": True, "account": account, "gpu_eligible": True, "assignments_count": 0, "ccu_balance": 120.0}

    def create_runtime(self, *, account: str, session_name: str, gpu: Optional[str] = None, high_mem: bool = False, fallback_gpus=None):
        with self.lock:
            self.created_sessions.append({"account": account, "session": session_name, "gpu": gpu, "fallback_gpus": fallback_gpus})
        if gpu == "L4" and fallback_gpus and "T4" in fallback_gpus:
            return {"ok": True, "account": account, "session_name": session_name, "gpu": "T4", "hardware_fallback": {"from": "L4", "to": "T4"}}
        return {"ok": True, "account": account, "session_name": session_name, "gpu": gpu or "T4"}

    def stop_runtime(self, *, account: str, session_name: Optional[str] = None, stop_all_for_account: bool = False):
        with self.lock:
            self.stopped_sessions.append({"account": account, "session": session_name, "stop_all": stop_all_for_account})
        return {"ok": True}

    def upload_file(self, *, account: str, session_name: str, local_path: str, remote_path: str, timeout_sec: float = 180.0):
        with self.lock:
            self.uploaded_paths.append(remote_path)
        return {"ok": True, "remote_path": remote_path}

    def download_file(self, *, account: str, session_name: str, remote_path: str, local_path: str, timeout_sec: float = 240.0):
        out = Path(local_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(self.sample_chunk_bytes)
        return {"ok": True, "local_path": str(out)}

    def exec_code(self, *, account: str, session_name: str, code: str, gpu: Optional[str] = None, **kwargs: Any) -> Dict[str, Any]:
        if "nvidia-smi" in code:
            return {"ok": True, "stdout": json.dumps({"ready": True, "has_gpu": True, "gpus": [f"GPU 0: {gpu or 'T4'}"]})}
        if "warm_hb" in code:
            return {"ok": True, "stdout": "warm_hb"}
        if "VIDEO_MODE" in code and '"start"' in code:
            if self.permanent_fail_account == account:
                if self.slow_fail_delay_sec > 0:
                    time.sleep(self.slow_fail_delay_sec)
                raise RuntimeError("401 invalid_grant simulated permanent auth loss")
            with self.lock:
                if self.fail_first_for_account == account and not self.failed_once:
                    self.failed_once = True
                    raise RuntimeError("503 Service Unavailable simulated")
                self.remote_state[(account, session_name)] = {"polls": 0}
            return {"ok": True, "stdout": "=== COLAB_VIDEO_STARTED ==="}
        if "VE_STATUS_JSON" in code:
            with self.lock:
                if self.transient_poll_errors_left > 0:
                    self.transient_poll_errors_left -= 1
                    raise RuntimeError("SSLEOFError: unexpected_eof_while_reading")
                st = self.remote_state.setdefault((account, session_name), {"polls": 0})
                st["polls"] += 1
                done = st["polls"] >= 1
            payload = (
                {
                    "state": "done",
                    "stage": "completed",
                    "progress_pct": 100.0,
                    "pid": 123,
                    "pid_alive": False,
                    "models": {"denoise_model": "scunet_color_real_psnr", "sr_model": "RealESRGAN_x2plus", "vfi_model": "rife_v4_25"},
                    "encoder_used": "h264_nvenc",
                }
                if done
                else {"state": "running", "stage": "rendering", "progress_pct": 45.0, "pid": 123, "pid_alive": True}
            )
            return {"ok": True, "stdout": f"=== VE_STATUS_JSON ===\n{json.dumps(payload)}"}
        return {"ok": True, "stdout": "{}"}


class TestVideoEnhanceManager(unittest.TestCase):
    def _wait_terminal(self, mgr: VideoEnhanceJobManager, job_id: str, timeout: float = 20.0) -> Dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            j = mgr.get_job(job_id)
            if j and j["state"] in {"completed", "failed", "cancelled"}:
                return j
            time.sleep(0.05)
        raise TimeoutError(f"Job {job_id} did not finish in {timeout}s")

    def test_free_multi_account_work_stealing_and_failover(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            src_mp4 = _make_sample_mp4(td_p / "input.mp4", duration_sec=7.0)
            chunk_mp4 = _make_sample_mp4(td_p / "enhanced_chunk.mp4", duration_sec=2.0, color="green")
            adapter = FakeVideoEnhanceAdapter(chunk_mp4, fail_first_for_account="free_a")
            engine = EngineBridge(base_dir=TOOL_ROOT)
            mgr = VideoEnhanceJobManager(
                adapter=adapter,
                engine=engine,
                jobs_dir=td_p / "jobs",
                poll_interval_sec=0.02,
                free_direct_max_mb=0.001,
                free_direct_max_sec=0.5,
                t4_retry_schedule_sec=(0.02, 0.02),
            )
            try:
                job = mgr.create_and_start_job(
                    sources=[{"path": str(src_mp4)}],
                    mode="free",
                    accounts=["free_a", "free_b"],
                    account_tiers={"free_a": "free", "free_b": "free"},
                    tasks_spec="denoise,sr,vfi",
                    chunk_sec=3.0,
                )
                done = self._wait_terminal(mgr, job["job_id"])
                self.assertEqual(done["state"], "completed", done.get("error"))
                self.assertGreaterEqual(done["items"][0]["chunks_total"], 2)
                self.assertEqual(len(done["outputs"]), 1)
                out_file = Path(done["outputs"][0]["path"])
                self.assertTrue(out_file.is_file() and out_file.stat().st_size > 0)
                self.assertEqual(done["items"][0]["effective_models"]["sr_model"], "RealESRGAN_x2plus")
                self.assertIn("h264_nvenc", done["items"][0]["encoders_used"])
            finally:
                mgr.shutdown()

    def test_pro_l4_fallback_t4_warm_lease_and_reuse(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            src1 = _make_sample_mp4(td_p / "clip1.mp4", duration_sec=1.5)
            src2 = _make_sample_mp4(td_p / "clip2.mp4", duration_sec=1.5)
            chunk_mp4 = _make_sample_mp4(td_p / "pro_out.mp4", duration_sec=1.5, color="purple")
            adapter = FakeVideoEnhanceAdapter(chunk_mp4)
            engine = EngineBridge(base_dir=TOOL_ROOT)
            mgr = VideoEnhanceJobManager(
                adapter=adapter,
                engine=engine,
                jobs_dir=td_p / "jobs",
                poll_interval_sec=0.02,
                pro_post_idle_stop_sec=30.0,
            )
            try:
                j1 = mgr.create_and_start_job(
                    sources=[{"path": str(src1)}],
                    mode="pro",
                    accounts=["pro_1"],
                    account_tiers={"pro_1": "pro"},
                    gpu="L4",
                    tasks_spec="sr,vfi",
                    pro_auto_stop=False,
                )
                d1 = self._wait_terminal(mgr, j1["job_id"])
                self.assertEqual(d1["state"], "completed", d1.get("error"))
                self.assertEqual(d1["gpu"], "T4")
                self.assertEqual(d1["hardware_fallback"], {"from": "L4", "to": "T4"})
                self.assertTrue(d1["warm_lease"]["active"])

                creates_before = len(adapter.created_sessions)
                # Job 2 reuses warm Pro session without calling create_runtime again, then auto-stops
                j2 = mgr.create_and_start_job(
                    sources=[{"path": str(src2)}],
                    mode="pro",
                    accounts=["pro_1"],
                    account_tiers={"pro_1": "pro"},
                    gpu="T4",
                    tasks_spec="sr",
                    reuse_warm_job_id=j1["job_id"],
                    pro_auto_stop=True,
                )
                d2 = self._wait_terminal(mgr, j2["job_id"])
                self.assertEqual(d2["state"], "completed", d2.get("error"))
                self.assertEqual(len(adapter.created_sessions), creates_before)
                self.assertTrue(any(s["account"] == "pro_1" for s in adapter.stopped_sessions))
            finally:
                mgr.shutdown()

    def test_zip_slip_blocked_and_valid_zip_extracted(self) -> None:
        engine = EngineBridge(base_dir=TOOL_ROOT)
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            evil_zip = td_p / "evil.zip"
            with zipfile.ZipFile(evil_zip, "w") as zf:
                zf.writestr("../../outside.mp4", b"bad")
            with self.assertRaises(ValueError):
                engine.extract_zip_safely(evil_zip, td_p / "ext")

            ok_zip = td_p / "batch.zip"
            with zipfile.ZipFile(ok_zip, "w") as zf:
                zf.writestr("a.mp4", b"dummy1")
                zf.writestr("CON.mp4", b"dummy2")
                zf.writestr("notes.txt", b"ignore")
            extracted = engine.extract_zip_safely(ok_zip, td_p / "ext_ok")
            names = [p.name for p in extracted]
            self.assertIn("a.mp4", names)
            self.assertIn("_CON.mp4", names)
            self.assertNotIn("notes.txt", names)

    def test_resume_paused_job_skips_completed_chunks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            src_mp4 = _make_sample_mp4(td_p / "long.mp4", duration_sec=7.0)
            chunk_mp4 = _make_sample_mp4(td_p / "done_chunk.mp4", duration_sec=2.0, color="teal")
            adapter = FakeVideoEnhanceAdapter(chunk_mp4)
            engine = EngineBridge(base_dir=TOOL_ROOT)
            jobs_root = td_p / "jobs"
            mgr = VideoEnhanceJobManager(
                adapter=adapter,
                engine=engine,
                jobs_dir=jobs_root,
                poll_interval_sec=0.02,
                free_direct_max_mb=0.001,
                free_direct_max_sec=0.5,
            )
            try:
                job = mgr.create_and_start_job(
                    sources=[{"path": str(src_mp4)}],
                    mode="free",
                    accounts=["free_1"],
                    account_tiers={"free_1": "free"},
                    tasks_spec="sr",
                    chunk_sec=3.0,
                )
                done1 = self._wait_terminal(mgr, job["job_id"])
                self.assertEqual(done1["state"], "completed")

                # Simulate pause where only chunk_0000 stays done and chunk_0001+ are reset pending
                jid = job["job_id"]
                mf_path = jobs_root / jid / "items" / "item_0000" / "manifest.json"
                mf = json.loads(mf_path.read_text(encoding="utf-8-sig"))
                self.assertGreaterEqual(len(mf["chunks"]), 2)
                for c in mf["chunks"][1:]:
                    c["status"] = "pending"
                mf_path.write_text(json.dumps(mf, indent=2), encoding="utf-8")

                with mgr._lock:
                    mgr._jobs[jid]["state"] = "paused"
                    mgr._save_job_locked(mgr._jobs[jid])

                adapter.uploaded_paths.clear()
                resumed = mgr.resume_job(jid)
                self.assertEqual(resumed["state"], "running")
                done2 = self._wait_terminal(mgr, jid)
                self.assertEqual(done2["state"], "completed")
                # outputs deduplicated by item_idx and chunk_0000 not re-uploaded
                self.assertEqual(len(done2["outputs"]), 1)
                self.assertFalse(any("chunk_0000" in p for p in adapter.uploaded_paths))
                self.assertTrue(any("chunk_0001" in p for p in adapter.uploaded_paths))
            finally:
                mgr.shutdown()

    def test_free_releases_sessions_after_completion(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            src_mp4 = _make_sample_mp4(td_p / "short.mp4", duration_sec=1.5)
            chunk_mp4 = _make_sample_mp4(td_p / "out.mp4", duration_sec=1.5, color="blue")
            adapter = FakeVideoEnhanceAdapter(chunk_mp4)
            engine = EngineBridge(base_dir=TOOL_ROOT)
            mgr = VideoEnhanceJobManager(
                adapter=adapter,
                engine=engine,
                jobs_dir=td_p / "jobs",
                poll_interval_sec=0.02,
            )
            try:
                job = mgr.create_and_start_job(
                    sources=[{"path": str(src_mp4)}],
                    mode="free",
                    accounts=["free_clean"],
                    account_tiers={"free_clean": "free"},
                    tasks_spec="sr",
                )
                done = self._wait_terminal(mgr, job["job_id"])
                self.assertEqual(done["state"], "completed", done.get("error"))
                self.assertTrue(
                    any(s["account"] == "free_clean" for s in adapter.stopped_sessions),
                    "Free T4 session must be stopped on job completion to prevent 412 leaks",
                )
            finally:
                mgr.shutdown()

    def test_poll_transient_error_tolerated_without_failing_job(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            src_mp4 = _make_sample_mp4(td_p / "pro_clip.mp4", duration_sec=1.5)
            chunk_mp4 = _make_sample_mp4(td_p / "pro_out.mp4", duration_sec=1.5, color="orange")
            adapter = FakeVideoEnhanceAdapter(chunk_mp4, transient_poll_errors=2)
            engine = EngineBridge(base_dir=TOOL_ROOT)
            mgr = VideoEnhanceJobManager(
                adapter=adapter,
                engine=engine,
                jobs_dir=td_p / "jobs",
                poll_interval_sec=0.02,
                pro_post_idle_stop_sec=0.0,
            )
            try:
                job = mgr.create_and_start_job(
                    sources=[{"path": str(src_mp4)}],
                    mode="pro",
                    accounts=["pro_1"],
                    account_tiers={"pro_1": "pro"},
                    gpu="T4",
                    tasks_spec="sr",
                    pro_auto_stop=True,
                )
                done = self._wait_terminal(mgr, job["job_id"])
                self.assertEqual(done["state"], "completed", done.get("error"))
            finally:
                mgr.shutdown()

    def test_free_work_stealing_last_chunk_failover_does_not_exit_early(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            src_mp4 = _make_sample_mp4(td_p / "single_chunk.mp4", duration_sec=2.0)
            chunk_mp4 = _make_sample_mp4(td_p / "ok_chunk.mp4", duration_sec=2.0, color="cyan")
            adapter = FakeVideoEnhanceAdapter(
                chunk_mp4,
                permanent_fail_account="free_a",
                slow_fail_delay_sec=0.25,
            )
            engine = EngineBridge(base_dir=TOOL_ROOT)
            mgr = VideoEnhanceJobManager(
                adapter=adapter,
                engine=engine,
                jobs_dir=td_p / "jobs",
                poll_interval_sec=0.02,
                t4_retry_schedule_sec=(0.02, 0.02),
            )
            try:
                job = mgr.create_and_start_job(
                    sources=[{"path": str(src_mp4)}],
                    mode="free",
                    accounts=["free_a", "free_b"],
                    account_tiers={"free_a": "free", "free_b": "free"},
                    tasks_spec="sr",
                    chunk_sec=10.0,
                )
                done = self._wait_terminal(mgr, job["job_id"])
                self.assertEqual(done["state"], "completed", done.get("error"))
                self.assertEqual(done["account_states"]["free_b"]["chunks_done"], 1)
            finally:
                mgr.shutdown()

    def test_start_bootstrap_code_contains_explicit_timeout(self) -> None:
        from modules.video_enhance.job_manager import _build_start_bootstrap_code

        code = _build_start_bootstrap_code({"VIDEO_MODE": "start"})
        self.assertIn("timeout=90", code)
        self.assertIn("TimeoutExpired", code)


if __name__ == "__main__":
    unittest.main()
