from __future__ import annotations

import py_compile
import re
import subprocess
import sys
import tempfile
import time
import unittest
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi.testclient import TestClient

TOOL_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = TOOL_ROOT / "src"
for _p in (str(TOOL_ROOT), str(SRC_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from main import create_app  # noqa: E402
from tests.test_video_enhance_manager import FakeVideoEnhanceAdapter, _make_sample_mp4  # noqa: E402


class TestGuiAppAndReleaseAudit(unittest.TestCase):
    def test_api_routes_conflict_guard_and_range_streaming(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            src_mp4 = _make_sample_mp4(td_p / "demo.mp4", duration_sec=1.5)
            chunk_mp4 = _make_sample_mp4(td_p / "chunk.mp4", duration_sec=1.5, color="red")
            fake_adapter = FakeVideoEnhanceAdapter(chunk_mp4)
            fake_adapter.list_accounts = lambda refresh_usage=False: {  # type: ignore[method-assign]
                "accounts": [
                    {"account": "free_test_1", "tier": "free", "has_token": True},
                    {"account": "pro_test_1", "tier": "pro", "has_token": True, "ccu_balance": 99.0},
                ]
            }
            app = create_app(
                config_override={"jobs_dir": str(td_p / "jobs"), "poll_interval_sec": 0.02, "pro_post_idle_stop_sec": 0.0},
                adapter_override=fake_adapter,
            )
            client = TestClient(app)

            r_idx = client.get("/")
            self.assertEqual(r_idx.status_code, 200)
            self.assertIn('name="color-scheme"', r_idx.text)
            self.assertIn('id="veRoot"', r_idx.text)
            self.assertNotIn('role="dialog"', r_idx.text)

            r_health = client.get("/api/health").json()
            self.assertEqual(r_health["app"], "colab-video-gui")
            self.assertFalse(r_health["needs_restart"])
            self.assertFalse(r_health["build_stale"])
            self.assertIn("colab_cli_version", r_health)
            self.assertIn("colab_cli_outdated", r_health)
            self.assertTrue(r_health["ffmpeg"]["ok"])

            # Verify remove_account and stop-all routes exist and enforce validation
            removed: List[str] = []
            stopped_all_accts: List[str] = []
            fake_adapter.remove_account = lambda account: (removed.append(account) or {"ok": True, "removed": account})  # type: ignore[method-assign]
            orig_stop = fake_adapter.stop_runtime
            def _wrapped_stop(**kw):
                if kw.get("stop_all_for_account"):
                    stopped_all_accts.append(str(kw.get("account") or ""))
                return orig_stop(**kw)
            fake_adapter.stop_runtime = _wrapped_stop  # type: ignore[method-assign]

            r_rem_bad = client.post("/api/accounts/remove", json={"account": ""})
            self.assertEqual(r_rem_bad.status_code, 400)
            r_rem = client.post("/api/accounts/remove", json={"account": "free_test_1"})
            self.assertEqual(r_rem.status_code, 200)
            self.assertEqual(removed, ["free_test_1"])

            r_stop_all = client.post("/api/runtimes/stop-all", json={})
            self.assertEqual(r_stop_all.status_code, 200)
            self.assertTrue(r_stop_all.json()["ok"])
            self.assertIn("pro_test_1", stopped_all_accts)

            r_cat = client.get("/api/video-enhance/catalog").json()
            self.assertTrue(r_cat["ok"])
            self.assertTrue(r_cat["engine"]["ok"])

            r_probe = client.post("/api/video-enhance/probe-local", json={"paths": [str(src_mp4)]}).json()
            self.assertTrue(r_probe["ok"])
            self.assertEqual(len(r_probe["items"]), 1)

            r_create = client.post(
                "/api/jobs",
                json={
                    "sources": [{"path": str(src_mp4)}],
                    "mode": "pro",
                    "accounts": ["pro_test_1"],
                    "account_tiers": {"pro_test_1": "pro"},
                    "gpu": "T4",
                    "tasks": ["sr"],
                },
            )
            self.assertEqual(r_create.status_code, 200)
            jid = r_create.json()["job"]["job_id"]

            # Wait for completion
            done_job: Dict[str, Any] = {}
            for _ in range(100):
                done_job = client.get(f"/api/jobs/{jid}").json()["job"]
                if done_job["state"] in {"completed", "failed"}:
                    break
                time.sleep(0.05)
            self.assertEqual(done_job["state"], "completed", done_job)

            stream_url = done_job["items"][0]["output_stream_url"]
            r_range = client.get(stream_url, headers={"Range": "bytes=0-511"})
            self.assertEqual(r_range.status_code, 206)
            self.assertEqual(r_range.headers.get("accept-ranges"), "bytes")
            self.assertTrue(str(r_range.headers.get("content-range") or "").startswith("bytes 0-511/"))
            self.assertEqual(len(r_range.content), 512)

            # Verify output handle closed deterministically on Windows (deletable immediately)
            out_path = Path(done_job["outputs"][0]["path"])
            out_path.unlink()
            self.assertFalse(out_path.exists())

            # Global conflict guard test: keep active job running and try launching second job without force_interrupt
            app.state.job_mgr._jobs["ve_active_dummy"] = {
                "job_id": "ve_active_dummy",
                "title": "dummy",
                "state": "running",
                "accounts": ["pro_test_1"],
                "active_runtime": {"account": "pro_test_1", "session_name": "s1", "mode": "pro"},
            }
            r_conf = client.post(
                "/api/jobs",
                json={
                    "sources": [{"path": str(src_mp4)}],
                    "mode": "free",
                    "accounts": ["free_test_1"],
                    "account_tiers": {"free_test_1": "free"},
                    "tasks": ["sr"],
                },
            )
            self.assertEqual(r_conf.status_code, 409)
            self.assertEqual(r_conf.json()["code"], "ACCOUNT_BUSY")

            # /api/runtimes/stop-all must cancel active local jobs without locking _shutting_down
            r_stop_all2 = client.post("/api/runtimes/stop-all", json={})
            self.assertEqual(r_stop_all2.status_code, 200)
            self.assertEqual(app.state.job_mgr.get_job("ve_active_dummy")["state"], "cancelled")
            self.assertFalse(app.state.job_mgr._shutting_down)

            # min_ccu_guard=0 must be preserved (not coerced to 15.0)
            r_ccu0 = client.post(
                "/api/jobs",
                json={
                    "sources": [{"path": str(src_mp4)}],
                    "mode": "pro",
                    "accounts": ["pro_test_1"],
                    "account_tiers": {"pro_test_1": "pro"},
                    "gpu": "T4",
                    "tasks": ["sr"],
                    "min_ccu_guard": 0,
                },
            )
            self.assertEqual(r_ccu0.status_code, 200)
            self.assertEqual(r_ccu0.json()["job"]["min_ccu_guard"], 0.0)
            jid0 = r_ccu0.json()["job"]["job_id"]
            for _ in range(100):
                if client.get(f"/api/jobs/{jid0}").json()["job"]["state"] in {"completed", "failed"}:
                    break
                time.sleep(0.05)

            app.state.job_mgr.shutdown()

    def test_vbs_pure_ascii_and_portable_bundle_zero_pii(self) -> None:
        vbs_bytes = (TOOL_ROOT / "run-gui.vbs").read_bytes()
        self.assertFalse(vbs_bytes.startswith(b"\xef\xbb\xbf"), "run-gui.vbs must not contain UTF-8 BOM")
        self.assertTrue(all(b < 128 for b in vbs_bytes), "run-gui.vbs must be strictly pure ASCII")

        for pyf in (TOOL_ROOT / "src").rglob("*.py"):
            py_compile.compile(str(pyf), doraise=True)

        with tempfile.TemporaryDirectory() as td:
            out_zip = Path(td) / "portable.zip"
            proc = subprocess.run(
                [
                    "powershell.exe",
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(TOOL_ROOT / "export-portable.ps1"),
                    "-OutZip",
                    str(out_zip),
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertTrue(out_zip.is_file(), proc.stdout)
            pii_patterns = [
                re.compile(r"[A-Za-z]:[\\/]+Users[\\/]+[^\\/\s\"'`<>]+", re.I),
                re.compile(r"[a-z0-9._%+-]+@gmail\.com", re.I),
                re.compile(r"1//0[a-zA-Z0-9_-]{20,}"),
                re.compile(r"ya29\.[A-Za-z0-9_\-]{15,}"),
                re.compile(r"GOCSPX-[A-Za-z0-9_\-]{15,}"),
            ]
            with zipfile.ZipFile(out_zip, "r") as zf:
                names = zf.namelist()
                self.assertTrue(any("vendor/colab-bridge/src/colab_service.py" in n.replace("\\", "/") for n in names))
                self.assertTrue(any("vendor/colab-video-engine/colab_video_enhance.py" in n.replace("\\", "/") for n in names))
                self.assertFalse(any("tokens/" in n.replace("\\", "/") or "local_config.json" in n for n in names))
                for n in names:
                    if n.endswith((".py", ".js", ".html", ".css", ".json", ".ps1", ".vbs", ".md")):
                        txt = zf.read(n).decode("utf-8", errors="ignore")
                        for pat in pii_patterns:
                            self.assertIsNone(pat.search(txt), f"PII leak {pat.pattern} matched inside {n}")

    def test_launch_edge_app_passes_disable_component_update(self) -> None:
        from unittest import mock
        from core import desktop_shell

        captured_cmds: List[List[str]] = []

        class _FakeProc:
            def poll(self):
                return None

        def _fake_popen(cmd, **kwargs):
            captured_cmds.append(list(cmd))
            return _FakeProc()

        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td)
            with (
                mock.patch.object(desktop_shell, "focus_existing_gui_window", return_value=False),
                mock.patch.object(
                    desktop_shell,
                    "_find_chromium_browsers",
                    return_value=[("edge", r"C:\Fake\msedge.exe", str(data_dir / "edge-profile"))],
                ),
                mock.patch.object(desktop_shell.subprocess, "Popen", side_effect=_fake_popen),
                mock.patch.object(desktop_shell.time, "sleep", return_value=None),
            ):
                ok = desktop_shell.launch_edge_app(
                    "http://127.0.0.1:8788",
                    app_title="Test App",
                    data_dir=data_dir,
                    log_fn=lambda _m: None,
                )
            self.assertTrue(ok)
            self.assertEqual(len(captured_cmds), 1)
            self.assertIn("--disable-component-update", captured_cmds[0])

    def test_clean_browser_cache_script_preserves_login_files(self) -> None:
        script_path = TOOL_ROOT / "scripts" / "clean_browser_cache.ps1"
        self.assertTrue(script_path.is_file(), "clean_browser_cache.ps1 must exist")
        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td)
            ep = data_dir / "edge-profile"
            cache_dir = ep / "component_crx_cache"
            ort_dir = ep / "ProvenanceData" / "1.0"
            def_cache = ep / "Default" / "Cache"
            cookies = ep / "Default" / "Network" / "Cookies"
            prefs = ep / "Default" / "Preferences"
            for d in (cache_dir, ort_dir, def_cache, cookies.parent):
                d.mkdir(parents=True, exist_ok=True)
            (cache_dir / "dummy.crx").write_bytes(b"x" * 1024)
            (ort_dir / "model.ort").write_bytes(b"y" * 2048)
            (def_cache / "f_0001").write_bytes(b"z" * 512)
            cookies.write_bytes(b"SQLITE_COOKIE_KEEP")
            prefs.write_text('{"keep": true}', encoding="utf-8")

            # 1) DryRun must not delete anything
            p_dry = subprocess.run(
                [
                    "powershell.exe",
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(script_path),
                    "-DataDir",
                    str(data_dir),
                    "-DryRun",
                ],
                capture_output=True,
                text=True,
                timeout=30,
                check=True,
            )
            self.assertTrue(cache_dir.exists(), p_dry.stdout)
            self.assertTrue(cookies.is_file())

            # 2) Apply deletes cache dirs but keeps login/cookie files intact
            p_apply = subprocess.run(
                [
                    "powershell.exe",
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(script_path),
                    "-DataDir",
                    str(data_dir),
                    "-Apply",
                ],
                capture_output=True,
                text=True,
                timeout=30,
                check=True,
            )
            self.assertFalse(cache_dir.exists(), p_apply.stdout)
            self.assertFalse(ort_dir.exists(), p_apply.stdout)
            self.assertFalse(def_cache.exists(), p_apply.stdout)
            self.assertTrue(cookies.is_file(), "Cookies must NEVER be deleted")
            self.assertEqual(cookies.read_bytes(), b"SQLITE_COOKIE_KEEP")
            self.assertTrue(prefs.is_file(), "Preferences must NEVER be deleted")


if __name__ == "__main__":
    unittest.main()
