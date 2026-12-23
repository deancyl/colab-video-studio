from __future__ import annotations

import json
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional

TOOL_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = TOOL_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from core.bridge_adapter import BridgeAdapterError, ColabBridgeAdapter  # noqa: E402
from core.runtime_pool import (  # noqa: E402
    AccountConflictError,
    RuntimePoolMixin,
    validate_mode_and_accounts,
)
from core.storage_utils import atomic_write_json, safe_read_json, sanitize_filename  # noqa: E402


class _FakeAdapter:
    def __init__(self) -> None:
        self.create_calls: List[Dict[str, Any]] = []
        self.stop_calls: List[Dict[str, Any]] = []
        self.exec_calls: List[Dict[str, Any]] = []
        self.force_no_gpu = False
        self.timeout_once_then_adopt = False
        self.low_ccu_map: Dict[str, float] = {}

    def list_accounts(self, refresh_usage: bool = False) -> Dict[str, Any]:
        return {"accounts": []}

    def list_runtimes(self, account: Optional[str] = None, sync_remote: bool = True) -> Dict[str, Any]:
        return {"runtimes": []}

    def probe_account_eligibility(self, account: str, gpu: str = "T4") -> Dict[str, Any]:
        bal = self.low_ccu_map.get(account, 100.0)
        return {"ok": True, "account": account, "gpu_eligible": True, "assignments_count": 0, "ccu_balance": bal}

    def create_runtime(self, *, account: str, session_name: str, gpu: Optional[str] = None, high_mem: bool = False, fallback_gpus=None):
        self.create_calls.append({"account": account, "session_name": session_name, "gpu": gpu, "fallback_gpus": fallback_gpus})
        if self.timeout_once_then_adopt:
            self.timeout_once_then_adopt = False
            raise RuntimeError("timed out calling assign")
        if gpu == "L4" and fallback_gpus and "T4" in fallback_gpus:
            return {"ok": True, "account": account, "session_name": session_name, "gpu": "T4", "hardware_fallback": {"from": "L4", "to": "T4"}}
        return {"ok": True, "account": account, "session_name": session_name, "gpu": gpu or "T4"}

    def adopt_runtime(self, *, account: str, session_name: str, gpu: str = "T4") -> Dict[str, Any]:
        return {"ok": True, "adopted": True, "account": account, "session_name": session_name, "hardware": gpu}

    def stop_runtime(self, *, account: str, session_name: Optional[str] = None, stop_all_for_account: bool = False):
        self.stop_calls.append({"account": account, "session_name": session_name, "stop_all": stop_all_for_account})
        return {"ok": True}

    def exec_code(self, **kwargs: Any) -> Dict[str, Any]:
        self.exec_calls.append(kwargs)
        payload = {"ready": True, "has_gpu": not self.force_no_gpu, "gpus": [] if self.force_no_gpu else ["GPU 0: Tesla T4"]}
        return {"ok": True, "stdout": json.dumps(payload), "stderr": ""}


class _DummyPool(RuntimePoolMixin):
    def __init__(self, adapter: Any, jobs_dir: Path) -> None:
        self._init_runtime_pool(adapter=adapter, jobs_dir=jobs_dir, session_prefix="ve", pro_assign_retry_delays_sec=(0.01,))


class TestCoreBridgeAndPool(unittest.TestCase):
    def test_validate_mode_and_accounts_strict_isolation(self) -> None:
        tiers = {"free_a": "free", "pro_a": "pro"}
        free_ok = validate_mode_and_accounts(mode="free", accounts=["free_a"], account_tiers=tiers, gpu="A100", high_mem=True)
        self.assertEqual(free_ok["gpu"], "T4")
        self.assertFalse(free_ok["high_mem"])
        with self.assertRaises(ValueError):
            validate_mode_and_accounts(mode="free", accounts=["free_a", "pro_a"], account_tiers=tiers)
        with self.assertRaises(ValueError):
            validate_mode_and_accounts(mode="pro", accounts=["free_a"], account_tiers=tiers, gpu="L4")

    def test_storage_atomic_corrupted_backup_and_reserved_names(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "test.json"
            atomic_write_json(p, {"ok": True, "name": "示例"})
            self.assertEqual(safe_read_json(p), {"ok": True, "name": "示例"})
            p.write_text("\ufeff{\"bom\": 1}", encoding="utf-8")
            self.assertEqual(safe_read_json(p), {"bom": 1})
            p.write_text("{corrupt", encoding="utf-8")
            self.assertIsNone(safe_read_json(p))
            backups = list(Path(td).glob("test.json.corrupted.*"))
            self.assertEqual(len(backups), 1)

        self.assertTrue(sanitize_filename("CON.mp4").startswith("_"))
        self.assertTrue(sanitize_filename("nul").startswith("_"))
        self.assertNotIn("..", sanitize_filename("a:b/c*?.mp4"))

    def test_adapter_health_and_pro_fallback_ccu_guard_adopt(self) -> None:
        adapter_real = ColabBridgeAdapter(base_dir=TOOL_ROOT)
        health = adapter_real.health_check()
        self.assertIn("mode", health)

        with tempfile.TemporaryDirectory() as td:
            fa = _FakeAdapter()
            fa.low_ccu_map = {"pro_low": 5.0, "pro_ok": 80.0}
            pool = _DummyPool(fa, Path(td))
            jid = "ve_test_job1"
            pool._jobs[jid] = {
                "job_id": jid,
                "mode": "pro",
                "gpu": "L4",
                "high_mem": False,
                "accounts": ["pro_low", "pro_ok"],
                "state": "running",
            }
            acct, sess, eff_gpu, fb = pool.acquire_pro_session(
                jid, threading.Event(), fallback_gpus=["T4"], min_ccu_guard=15.0
            )
            self.assertEqual(acct, "pro_ok")
            self.assertEqual(eff_gpu, "T4")
            self.assertEqual(fb, {"from": "L4", "to": "T4"})
            self.assertTrue(sess.startswith("ve-pro-"))

            # Timeout triggers adopt_runtime without looping into wasted duplicate cards
            fa2 = _FakeAdapter()
            fa2.timeout_once_then_adopt = True
            pool2 = _DummyPool(fa2, Path(td))
            pool2._jobs[jid] = {"job_id": jid, "mode": "pro", "gpu": "L4", "high_mem": False, "accounts": ["pro_ok"], "state": "running"}
            acct2, _, eff2, _ = pool2.acquire_pro_session(jid, threading.Event(), fallback_gpus=["T4"])
            self.assertEqual(acct2, "pro_ok")
            self.assertEqual(eff2, "L4")

            # No-GPU CPU runtime returned in Pro mode must immediately stop_runtime
            fa3 = _FakeAdapter()
            fa3.force_no_gpu = True
            pool3 = _DummyPool(fa3, Path(td))
            pool3._jobs[jid] = {"job_id": jid, "mode": "pro", "gpu": "T4", "high_mem": False, "accounts": ["pro_ok"], "state": "running"}
            with self.assertRaises(RuntimeError):
                pool3.acquire_pro_session(jid, threading.Event())
            self.assertTrue(any(c["account"] == "pro_ok" and c["stop_all"] for c in fa3.stop_calls))

    def test_load_existing_jobs_detects_nested_item_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            jobs_root = Path(td)
            jdir = jobs_root / "ve_20261208_000001"
            (jdir / "items" / "item_0000").mkdir(parents=True, exist_ok=True)
            atomic_write_json(jdir / "items" / "item_0000" / "manifest.json", {"chunks": []})
            atomic_write_json(jdir / "job.json", {"job_id": "ve_20261208_000001", "state": "running"})

            pool = _DummyPool(_FakeAdapter(), jobs_root)
            loaded = pool.get_job("ve_20261208_000001")
            self.assertIsNotNone(loaded)
            self.assertEqual(loaded["state"], "paused")
            self.assertIn("已保存切片断点", loaded["status_text"])

    def test_persistent_bridge_worker_pool_reuses_pid_and_closes_cleanly(self) -> None:
        from concurrent.futures import ThreadPoolExecutor

        adapter = ColabBridgeAdapter(base_dir=TOOL_ROOT, persistent_worker=True)
        try:
            health = adapter.health_check()
            if not health.get("ok"):
                self.skipTest("colab-bridge environment not configured")
            p1 = adapter._call("__ping__", {}, timeout_sec=30.0)
            p2 = adapter._call("__ping__", {}, timeout_sec=30.0)
            self.assertIsInstance(p1, dict)
            self.assertIsInstance(p2, dict)
            self.assertGreater(int(p1.get("pid") or 0), 0)
            self.assertEqual(p1["pid"], p2["pid"], "Persistent worker must reuse the same Python PID")

            # Parallel calls must both succeed without deadlock
            with ThreadPoolExecutor(max_workers=2) as pool_ex:
                futs = [pool_ex.submit(adapter._call, "__ping__", {}, 30.0) for _ in range(4)]
                pids = [int(f.result()["pid"]) for f in futs]
            self.assertEqual(len(pids), 4)
            self.assertTrue(all(pid > 0 for pid in pids))
        finally:
            adapter.close()
        self.assertEqual(adapter._worker_pool.active_count(), 0)

    def test_pro_acquire_records_pending_session_before_create_for_crash_cleanup(self) -> None:
        stopped_calls = []

        class _TimeoutProbeAdapter:
            def list_accounts(self, refresh_usage: bool = False):
                return {"accounts": [{"account": "pro_a", "tier": "pro"}]}

            def create_runtime(self, **kwargs):
                return {"ok": True, "gpu": "A100", "session_name": kwargs["session_name"]}

            def exec_code(self, **kwargs):
                raise BridgeAdapterError("HTTPSConnectionPool: Read timed out", code="RPC_TIMEOUT")

            def stop_runtime(self, **kwargs):
                stopped_calls.append(kwargs)
                return {"ok": True}

        with tempfile.TemporaryDirectory() as td:
            pool = _DummyPool(_TimeoutProbeAdapter(), Path(td))
            jid = "ve_20261218_pending01"
            (Path(td) / jid).mkdir(parents=True, exist_ok=True)
            pool._jobs[jid] = {
                "job_id": jid,
                "mode": "pro",
                "gpu": "A100",
                "high_mem": False,
                "accounts": ["pro_a"],
                "state": "running",
                "logs": [],
            }
            pool.pro_assign_retry_delays_sec = ()
            with self.assertRaises(RuntimeError):
                pool.acquire_pro_session(jid, threading.Event())

            saved = pool.get_job(jid)
            self.assertIsNotNone(saved)
            touched = saved.get("touched_pro_sessions") or []
            self.assertEqual(len(touched), 1, "Pending Pro session must be persisted before create_runtime")
            self.assertEqual(touched[0]["account"], "pro_a")
            self.assertTrue(touched[0].get("pending"))

            stopped = pool._stop_all_pro_sessions_for_job(jid)
            self.assertEqual(len(stopped), 1)
            self.assertEqual(len(stopped_calls), 1)
            self.assertEqual(stopped_calls[0]["account"], "pro_a")
            self.assertEqual(stopped_calls[0]["session_name"], touched[0]["session_name"])
            self.assertFalse(stopped_calls[0]["stop_all_for_account"])

    def test_persistent_worker_evicted_on_transport_error_and_reused_on_business_error(self) -> None:
        adapter = ColabBridgeAdapter(base_dir=TOOL_ROOT, persistent_worker=True)
        try:
            adapter.resolve_runtime_paths = lambda: {
                "ok": True,
                "python": "python",
                "src_dir": str(TOOL_ROOT),
                "home_dir": str(TOOL_ROOT),
            }
            released = []
            call_count = {"n": 0}

            class _FakeWorker:
                def __init__(self, wid: int) -> None:
                    self.wid = wid

                def call(self, action, params, timeout_sec):
                    call_count["n"] += 1
                    if action == "list_accounts" and call_count["n"] == 1:
                        return {"ok": False, "error": "SSLEOFError: unexpected_eof_while_reading", "code": "RPC_FAILED"}
                    if action == "list_accounts":
                        return {"ok": True, "data": {"accounts": []}}
                    return {"ok": False, "error": "HTTP 412 TooManyAssignments", "code": "TOO_MANY_ASSIGNMENTS"}

            next_id = {"v": 0}

            class _FakePool:
                def borrow(self, *_args, **_kwargs):
                    next_id["v"] += 1
                    return _FakeWorker(next_id["v"])

                def release(self, worker, *, healthy: bool):
                    released.append((worker.wid, healthy))

                def close(self):
                    pass

            adapter._worker_pool = _FakePool()

            # 1) Transport error on idempotent read: first worker evicted (healthy=False), retried on fresh worker
            res = adapter._call("list_accounts", {}, timeout_sec=10.0)
            self.assertEqual(res, {"accounts": []})
            self.assertEqual(released, [(1, False), (2, True)])

            # 2) Business error (412): worker remains healthy (healthy=True) and error is raised
            released.clear()
            with self.assertRaises(BridgeAdapterError):
                adapter._call("create_runtime", {"account": "a"}, timeout_sec=10.0)
            self.assertEqual(released, [(3, True)])
        finally:
            adapter.close()

    def test_append_bounded_log_truncates_safely(self) -> None:
        from core.storage_utils import append_bounded_log

        with tempfile.TemporaryDirectory() as td:
            log_path = Path(td) / "app.log"
            for i in range(40):
                append_bounded_log(log_path, f"line-{i:03d} " + ("x" * 80) + "\n", max_bytes=1200, keep_bytes=600)
            raw = log_path.read_bytes()
            self.assertLessEqual(len(raw), 1200)
            self.assertIn(b"line-039", raw)

    def test_pro_session_epochs_and_low_freq_wait_queue_retry_now(self) -> None:
        seen_sessions: List[str] = []

        class _WaitOnceAdapter:
            def list_accounts(self, refresh_usage: bool = False):
                return {"accounts": [{"account": "pro_a", "tier": "pro"}]}

            def create_runtime(self, **kwargs):
                seen_sessions.append(str(kwargs.get("session_name") or ""))
                if len(seen_sessions) == 1:
                    raise BridgeAdapterError("503 Service Unavailable", code="SERVICE_UNAVAILABLE")
                return {"ok": True, "gpu": "L4", "session_name": kwargs["session_name"]}

            def exec_code(self, **kwargs):
                return {"ok": True, "stdout": '{"ready": true, "has_gpu": true, "gpus": ["GPU 0: L4"]}\n'}

            def stop_runtime(self, **kwargs):
                return {"ok": True}

        with tempfile.TemporaryDirectory() as td:
            pool = _DummyPool(_WaitOnceAdapter(), Path(td))
            jid = "ve_20261218_wait01"
            (Path(td) / jid).mkdir(parents=True, exist_ok=True)
            pool._jobs[jid] = {
                "job_id": jid,
                "mode": "pro",
                "gpu": "L4",
                "high_mem": False,
                "accounts": ["pro_a"],
                "state": "running",
                "logs": [],
            }
            pool.pro_assign_retry_delays_sec = ()
            pool._retry_events[jid] = threading.Event()
            # Trigger retry_now shortly after entering 60s wait queue
            threading.Timer(0.15, lambda: pool.trigger_retry_now(jid)).start()
            acct, sess, eff_gpu, _fb = pool.acquire_pro_session(
                jid,
                threading.Event(),
                pro_wait_timeout_sec=120.0,
            )
            self.assertEqual(acct, "pro_a")
            self.assertEqual(eff_gpu, "L4")
            self.assertEqual(len(seen_sessions), 2)
            self.assertNotEqual(seen_sessions[0], seen_sessions[1], "Pro retry epoch must rotate session name")
            self.assertEqual(sess, seen_sessions[1])

    def test_free_t4_probe_raises_quota_and_412_not_suppressed(self) -> None:
        class _ProbeQuotaAdapter(_FakeAdapter):
            def __init__(self, mode: str) -> None:
                super().__init__()
                self.probe_mode = mode

            def probe_account_eligibility(self, account: str, gpu: str = "T4") -> Dict[str, Any]:
                if self.probe_mode == "quota":
                    return {"ok": True, "account": account, "gpu_eligible": False, "assignments_count": 0, "ccu_balance": 0.0}
                return {"ok": True, "account": account, "gpu_eligible": True, "assignments_count": 1, "ccu_balance": 0.0}

            def adopt_runtime(self, **kwargs: Any) -> Dict[str, Any]:
                return {"ok": True, "adopted": False}

        with tempfile.TemporaryDirectory() as td:
            # 1) gpu_eligible=False must raise QUOTA_COOLDOWN without calling exec_code
            a_quota = _ProbeQuotaAdapter("quota")
            pool_q = _DummyPool(a_quota, Path(td))
            with self.assertRaises(BridgeAdapterError) as cm_q:
                pool_q.acquire_account_free_t4("ve_q1", "free_a", "ve-free-1", threading.Event(), dead_sessions=set())
            self.assertEqual(cm_q.exception.code, "QUOTA_COOLDOWN")
            self.assertEqual(len(a_quota.exec_calls), 0)

            # 2) assignments_count>0 and adopt fails must raise TOO_MANY_ASSIGNMENTS without calling exec_code
            a_412 = _ProbeQuotaAdapter("412")
            pool_412 = _DummyPool(a_412, Path(td))
            with self.assertRaises(BridgeAdapterError) as cm_412:
                pool_412.acquire_account_free_t4("ve_q2", "free_b", "ve-free-2", threading.Event(), dead_sessions=set())
            self.assertEqual(cm_412.exception.code, "TOO_MANY_ASSIGNMENTS")
            self.assertEqual(len(a_412.exec_calls), 0)

    def test_cancel_all_and_release_preserves_manager_usability(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fa = _FakeAdapter()
            pool = _DummyPool(fa, Path(td))
            jid = "ve_20261218_rel01"
            (Path(td) / jid).mkdir(parents=True, exist_ok=True)
            ev = threading.Event()
            pool._cancel_events[jid] = ev
            pool._jobs[jid] = {
                "job_id": jid,
                "mode": "pro",
                "gpu": "T4",
                "high_mem": False,
                "accounts": ["pro_a"],
                "state": "running",
                "touched_pro_sessions": [{"account": "pro_a", "session_name": "s1"}],
                "logs": [],
            }
            res = pool.cancel_all_and_release()
            self.assertTrue(res.get("ok"))
            self.assertTrue(ev.is_set())
            self.assertFalse(pool._shutting_down, "cancel_all_and_release must NOT permanently set _shutting_down")
            self.assertTrue(any(c["account"] == "pro_a" for c in fa.stop_calls))

    def test_official_mcp_download_error_cleans_part_file_without_nameerror(self) -> None:
        import urllib.error
        from core.colab_mcp_client import ColabMCPError, OfficialColabMCPClient

        with tempfile.TemporaryDirectory() as td:
            dst = Path(td) / "out.mp4"
            client = OfficialColabMCPClient(token_provider=lambda: "tok")

            class _FailOpener:
                def open(self, req, timeout=None):
                    raise urllib.error.URLError("simulated network drop")

            client._build_opener = lambda: _FailOpener()  # type: ignore[method-assign]
            with self.assertRaises(ColabMCPError):
                client.download_file({"url": "https://example.invalid", "token": "t"}, "a.mp4", dst)
            self.assertEqual(list(Path(td).glob("*.part")), [])

    def test_pro_ccu_probe_exception_logs_warning(self) -> None:
        class _ProbeBoomAdapter(_FakeAdapter):
            def probe_account_eligibility(self, account: str, *, gpu: str = "T4") -> Dict[str, Any]:
                raise RuntimeError("simulated ccu probe outage")

        with tempfile.TemporaryDirectory() as td:
            adapter = _ProbeBoomAdapter()
            pool = _DummyPool(adapter, Path(td))
            jid = "ve_20261224_probe01"
            (Path(td) / jid).mkdir(parents=True, exist_ok=True)
            pool._jobs[jid] = {
                "job_id": jid,
                "mode": "pro",
                "gpu": "L4",
                "high_mem": False,
                "accounts": ["pro_a"],
                "state": "running",
                "logs": [],
            }
            acct, sess, gpu, _ = pool.acquire_pro_session(
                jid,
                threading.Event(),
                min_ccu_guard=15.0,
            )
            self.assertEqual(acct, "pro_a")
            self.assertEqual(gpu, "L4")
            logs_joined = "\n".join(str(x) for x in pool._jobs[jid].get("logs", []))
            self.assertIn("余额预检异常", logs_joined)


if __name__ == "__main__":
    unittest.main()
