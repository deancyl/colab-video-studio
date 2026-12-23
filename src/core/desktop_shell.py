"""Decoupled FastAPI + Win32 Edge/Chrome --app + pystray desktop shell."""

from __future__ import annotations

import argparse
import contextlib
import ctypes
import hashlib
import importlib.metadata
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
import traceback
import urllib.parse
import urllib.request
import webbrowser
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

try:
    from .bridge_adapter import BridgeAdapterError
    from .storage_utils import append_bounded_log, atomic_write_json, find_ffmpeg_binaries, safe_read_json
except (ImportError, ValueError):
    from core.bridge_adapter import BridgeAdapterError  # type: ignore
    from core.storage_utils import append_bounded_log, atomic_write_json, find_ffmpeg_binaries, safe_read_json  # type: ignore


MIN_COLAB_CLI_VERSION = (0, 8, 1)


def _parse_ver_tuple(ver: str) -> Tuple[int, ...]:
    nums = [int(x) for x in re.findall(r"\d+", str(ver or ""))[:3]]
    return tuple(nums) if nums else (0, 0, 0)


def detect_colab_cli_info(adapter: Any) -> Dict[str, Any]:
    """Read installed google-colab-cli version from local or sibling bridge .venv with zero subprocess cost."""
    ver = ""
    try:
        ver = importlib.metadata.version("google-colab-cli")
    except Exception:
        pass
    if not ver and hasattr(adapter, "resolve_runtime_paths"):
        with contextlib.suppress(Exception):
            resolved = adapter.resolve_runtime_paths()
            py_exe = Path(str((resolved or {}).get("python") or ""))
            if py_exe.is_file():
                sp = py_exe.parent.parent / "Lib" / "site-packages"
                if sp.is_dir():
                    for d in sorted(sp.glob("google_colab_cli-*.dist-info"), reverse=True):
                        m = re.search(r"google_colab_cli-([0-9][0-9A-Za-z._-]*)\.dist-info$", d.name)
                        if m:
                            ver = m.group(1)
                            break
    outdated = bool(ver and _parse_ver_tuple(ver) < MIN_COLAB_CLI_VERSION)
    return {
        "colab_cli_version": ver or "unknown",
        "colab_cli_min_version": "0.8.1",
        "colab_cli_outdated": outdated,
    }


def ensure_valid_stdio(logs_dir: Path) -> None:
    """Protect pythonw.exe (where sys.stdout/sys.stderr are None) from crashing uvicorn/print."""
    if sys.stdout is not None and sys.stderr is not None:
        return
    try:
        logs_dir.mkdir(parents=True, exist_ok=True)
        fp = open(logs_dir / "stdio.log", "a", encoding="utf-8", errors="replace")
    except OSError:
        fp = open(os.devnull, "w", encoding="utf-8")
    if sys.stdout is None:
        sys.stdout = fp
    if sys.stderr is None:
        sys.stderr = fp


@dataclass
class AppShellConfig:
    app_id: str
    app_title: str
    app_subtitle: str
    mutex_name: str
    default_port: int = 18785
    tray_icon_name: str = "ColabStudio"
    tray_tooltip: str = ""
    local_override_keys: Tuple[str, ...] = field(default_factory=lambda: ("pro_auto_stop", "preferred_mode"))


def compute_disk_build_id(src_dir: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(Path(src_dir).rglob("*.py")):
        try:
            st = p.stat()
            h.update(f"{p.name}:{st.st_mtime_ns}:{st.st_size};".encode("utf-8"))
        except OSError:
            continue
    return h.hexdigest()[:12]


def _is_runtime_token_expired(rt: Dict[str, Any], grace_sec: float = 60.0) -> bool:
    exp_raw = str(rt.get("token_expires_at") or "").strip()
    if not exp_raw:
        return False
    try:
        dt = datetime.fromisoformat(exp_raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp() < (time.time() - grace_sec)
    except Exception:
        return False


def load_shell_config(config_file: Path, data_dir: Path, defaults: Dict[str, Any]) -> Dict[str, Any]:
    cfg = dict(defaults)
    loaded = safe_read_json(config_file)
    if isinstance(loaded, dict):
        cfg.update(loaded)
    local_override = safe_read_json(data_dir / "local_config.json")
    if isinstance(local_override, dict):
        cfg.update(local_override)
    return cfg


def _register_health_and_account_routes(
    api: FastAPI,
    *,
    shell_cfg: AppShellConfig,
    src_dir: Path,
    adapter: Any,
    job_mgr: Any,
    cfg: Dict[str, Any],
    cfg_lock: threading.Lock,
    runtime_state: Dict[str, Any],
    startup_build_id: str,
    persist_local_overrides: Callable[[Dict[str, Any]], Dict[str, Any]],
) -> None:
    health_cache_lock = threading.Lock()
    health_cache: Dict[str, Any] = {"ts": 0.0, "ffmpeg": None, "cli_info": None}

    @api.get("/api/health")
    def api_health():
        disk_id = compute_disk_build_id(src_dir)
        stale = bool(disk_id != startup_build_id)
        now_m = time.monotonic()
        with health_cache_lock:
            cached_ff = health_cache.get("ffmpeg")
            cached_cli = health_cache.get("cli_info")
            if cached_ff is not None and cached_cli is not None and (now_m - float(health_cache.get("ts") or 0.0)) < 30.0:
                ff_info = cached_ff
                cli_info = cached_cli
            else:
                ff_info = find_ffmpeg_binaries()
                cli_info = detect_colab_cli_info(adapter)
                health_cache["ts"] = now_m
                health_cache["ffmpeg"] = ff_info
                health_cache["cli_info"] = cli_info
        return {
            "ok": True,
            "app": shell_cfg.app_id,
            "title": shell_cfg.app_title,
            "pid": os.getpid(),
            "port": runtime_state.get("port", shell_cfg.default_port),
            "build_id": startup_build_id,
            "disk_build_id": disk_id,
            "build_stale": stale,
            "needs_restart": stale,
            **cli_info,
            "ffmpeg": ff_info,
            "bridge": adapter.health_check(),
            "mcp": adapter.get_mcp_status_summary() if hasattr(adapter, "get_mcp_status_summary") else {},
            "jobs_count": len(job_mgr.list_jobs(limit=100)),
        }

    @api.get("/api/config")
    def api_get_config():
        with cfg_lock:
            safe_view = {
                "app": shell_cfg.app_id,
                "title": shell_cfg.app_title,
                "port": runtime_state.get("port", shell_cfg.default_port),
                "pro_post_idle_stop_sec": float(getattr(job_mgr, "pro_post_idle_stop_sec", 180.0)),
            }
            for k in shell_cfg.local_override_keys:
                if k in cfg:
                    safe_view[k] = cfg[k]
        return {"ok": True, "config": safe_view}

    @api.post("/api/config")
    def api_update_config(payload: Dict[str, Any]):
        if not isinstance(payload, dict):
            raise HTTPException(status_code=400, detail="配置载荷必须为 JSON 对象")
        saved = persist_local_overrides(payload)
        return {"ok": True, "saved": saved}

    @api.get("/api/accounts")
    def api_accounts(refresh: bool = Query(default=False)):
        rt_warning = ""
        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                fut_acc = pool.submit(adapter.list_accounts, refresh_usage=refresh)
                fut_rt = pool.submit(adapter.list_runtimes, sync_remote=refresh)
                acc_data = fut_acc.result()
                try:
                    rt_data = fut_rt.result()
                except BridgeAdapterError as rt_exc:
                    rt_data = {"runtimes": []}
                    rt_warning = str(rt_exc)
        except BridgeAdapterError as exc:
            return JSONResponse(
                status_code=502,
                content={"ok": False, "error": str(exc), "code": exc.code, "accounts": [], "runtimes": []},
            )

        raw_accounts = acc_data.get("accounts") if isinstance(acc_data, dict) else []
        raw_runtimes_all = rt_data.get("runtimes") if isinstance(rt_data, dict) else []
        raw_runtimes: List[Dict[str, Any]] = []
        stale_filtered = 0
        for rt in (raw_runtimes_all or []):
            if not isinstance(rt, dict):
                continue
            if (not refresh) and _is_runtime_token_expired(rt):
                stale_filtered += 1
                continue
            raw_runtimes.append(rt)

        rt_by_acc: Dict[str, List[Dict[str, Any]]] = {}
        for rt in raw_runtimes:
            rt_by_acc.setdefault(str(rt.get("account") or ""), []).append(rt)

        enriched: List[Dict[str, Any]] = []
        for acc in (raw_accounts or []):
            if not isinstance(acc, dict):
                continue
            name = str(acc.get("account") or acc.get("name") or "")
            tier = str(acc.get("tier") or "free").lower()
            enriched.append({**acc, "account": name, "tier": tier, "active_runtimes": rt_by_acc.get(name, [])})

        enriched.sort(key=lambda a: (0 if a["tier"] == "free" else 1, a["account"]))
        return {
            "ok": True,
            "refreshed_at": time.strftime("%H:%M:%S"),
            "warning": rt_warning,
            "stale_runtimes_filtered": stale_filtered,
            "default_account": acc_data.get("default_account") if isinstance(acc_data, dict) else None,
            "low_ccu_warnings": acc_data.get("low_ccu_warnings") if isinstance(acc_data, dict) else [],
            "accounts": enriched,
            "runtimes": raw_runtimes,
        }

    @api.post("/api/accounts/login/start")
    def api_login_start(payload: Dict[str, Any]):
        try:
            res = adapter.login_start(
                account_hint=payload.get("account_hint") or None,
                label=payload.get("label") or None,
            )
            return {"ok": True, "data": res}
        except BridgeAdapterError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @api.post("/api/accounts/login/finish")
    def api_login_finish(payload: Dict[str, Any]):
        flow_id = str(payload.get("flow_id") or "").strip()
        code = str(payload.get("code") or "").strip()
        if not flow_id or not code:
            raise HTTPException(status_code=400, detail="flow_id 和授权码均不能为空")
        try:
            res = adapter.login_finish(
                flow_id=flow_id,
                code=code,
                account=payload.get("account") or None,
                label=payload.get("label") or None,
            )
            return {"ok": True, "data": res}
        except BridgeAdapterError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @api.post("/api/accounts/remove")
    def api_remove_account(payload: Dict[str, Any]):
        account = str((payload or {}).get("account") or "").strip()
        if not account:
            raise HTTPException(status_code=400, detail="account 不能为空")
        try:
            res = adapter.remove_account(account=account)
            return {"ok": True, "data": res}
        except BridgeAdapterError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc


def _register_runtime_and_system_routes(
    api: FastAPI,
    *,
    shell_cfg: AppShellConfig,
    data_dir: Path,
    adapter: Any,
    job_mgr: Any,
    runtime_state: Dict[str, Any],
    is_loopback: Callable[[Optional[Request]], bool],
    on_open_gui: Optional[Callable[[str], Any]] = None,
    on_cleanup_runtime: Optional[Callable[[], Any]] = None,
) -> None:
    @api.post("/api/runtimes/stop")
    def api_stop_runtime(payload: Dict[str, Any]):
        account = str(payload.get("account") or "").strip()
        session_name = payload.get("session_name") or None
        stop_all = bool(payload.get("stop_all_for_account", False))
        if not account:
            raise HTTPException(status_code=400, detail="account 不能为空")
        try:
            res = adapter.stop_runtime(account=account, session_name=session_name, stop_all_for_account=stop_all)
            return {"ok": True, "data": res}
        except BridgeAdapterError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @api.post("/api/runtimes/stop-all")
    def api_stop_all_runtimes():
        stopped: List[str] = []
        errors: List[str] = []
        cancelled_jobs: List[str] = []
        if hasattr(job_mgr, "cancel_all_and_release"):
            with contextlib.suppress(Exception):
                rel = job_mgr.cancel_all_and_release()
                if isinstance(rel, dict):
                    cancelled_jobs = list(rel.get("cancelled_jobs") or [])
        try:
            acc_data = adapter.list_accounts(refresh_usage=False)
            accounts = [
                str(a.get("account") or a.get("name") or "").strip()
                for a in (acc_data.get("accounts") if isinstance(acc_data, dict) else [])
                if isinstance(a, dict)
            ]
            accounts = [a for a in accounts if a]
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"拉取账号列表失败: {exc}") from exc

        def _stop_one(acct: str) -> None:
            try:
                adapter.stop_runtime(account=acct, session_name=None, stop_all_for_account=True)
                stopped.append(acct)
            except Exception as exc:
                errors.append(f"{acct}: {exc}")

        if accounts:
            with ThreadPoolExecutor(max_workers=min(4, len(accounts))) as pool:
                list(pool.map(_stop_one, accounts))
        return {"ok": True, "cancelled_jobs": cancelled_jobs, "stopped_accounts": sorted(stopped), "errors": errors}

    @api.post("/api/system/open-url")
    def api_open_url(payload: Dict[str, Any]):
        raw_url = str((payload or {}).get("url") or "").strip()
        parsed = urllib.parse.urlparse(raw_url)
        if parsed.scheme != "https" or not parsed.netloc:
            raise HTTPException(status_code=400, detail="仅支持安全的 HTTPS 链接")
        webbrowser.open(raw_url, new=2)
        return {"ok": True, "url": raw_url}

    @api.post("/api/system/open-folder")
    def api_open_folder(payload: Dict[str, Any]):
        raw_path = str((payload or {}).get("path") or "").strip()
        jobs_root = job_mgr.jobs_dir.resolve()
        target = jobs_root if not raw_path else Path(raw_path).resolve()
        allowed_roots = [jobs_root, (data_dir / "outputs").resolve()]
        if not any(target.is_relative_to(r) for r in allowed_roots):
            raise HTTPException(status_code=403, detail="仅允许打开本工具输出目录")
        if not target.exists():
            raise HTTPException(status_code=404, detail=f"路径不存在: {target}")
        if os.name == "nt":
            if target.is_file():
                subprocess.Popen(["explorer.exe", "/select,", str(target)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            else:
                subprocess.Popen(["explorer.exe", str(target)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            return {"ok": True, "path": str(target)}
        return {"ok": False, "unsupported": True, "message": "非 Windows 环境请在卡片直接下载成品。"}

    @api.post("/api/system/open-gui")
    def api_open_gui():
        url = str(runtime_state.get("url") or f"http://127.0.0.1:{shell_cfg.default_port}")
        if callable(on_open_gui):
            threading.Thread(target=on_open_gui, args=(url,), daemon=True).start()
        return {"ok": True, "url": url}

    @api.post("/api/system/shutdown")
    def api_shutdown(request: Request):
        if not is_loopback(request):
            raise HTTPException(status_code=403, detail="仅允许本机回环关闭服务。")
        stop_ev = runtime_state.get("stop_event")
        if isinstance(stop_ev, threading.Event):
            stop_ev.set()
        job_mgr.shutdown()
        if hasattr(adapter, "close"):
            with contextlib.suppress(Exception):
                adapter.close()
        if callable(on_cleanup_runtime):
            on_cleanup_runtime()
        threading.Thread(target=lambda: (time.sleep(0.35), os._exit(0)), daemon=True).start()
        return {"ok": True}


def create_shell_app(
    shell_cfg: AppShellConfig,
    *,
    src_dir: Path,
    base_dir: Path,
    data_dir: Path,
    config_file: Path,
    static_dir: Path,
    adapter: Any,
    job_mgr: Any,
    cfg: Dict[str, Any],
    runtime_state: Dict[str, Any],
    startup_build_id: str,
    on_open_gui: Optional[Callable[[str], Any]] = None,
    on_cleanup_runtime: Optional[Callable[[], Any]] = None,
) -> FastAPI:
    """Create FastAPI app with common health, accounts, runtime control, and Win32 system endpoints."""
    api = FastAPI(title=shell_cfg.app_title, version="1.0.0")
    api.state.adapter = adapter
    api.state.job_mgr = job_mgr
    api.state.config = cfg
    cfg_lock = threading.Lock()

    if static_dir.is_dir():
        api.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

    @api.api_route("/", methods=["GET", "HEAD"], response_class=HTMLResponse, include_in_schema=False)
    def index_page():
        index_file = static_dir / "index.html"
        if not index_file.is_file():
            raise HTTPException(status_code=500, detail="Frontend index.html missing")
        return HTMLResponse(
            index_file.read_text(encoding="utf-8"),
            headers={"Cache-Control": "no-store, max-age=0"},
        )

    def _is_loopback(request: Optional[Request]) -> bool:
        host = str(request.client.host or "").strip().lower() if (request is not None and request.client is not None) else ""
        return host in {"127.0.0.1", "::1", "localhost", "testclient"}

    def _persist_local_overrides(updates: Dict[str, Any]) -> Dict[str, Any]:
        with cfg_lock:
            for k, v in updates.items():
                if k in shell_cfg.local_override_keys:
                    cfg[k] = v
            local_path = data_dir / "local_config.json"
            existing = safe_read_json(local_path)
            payload = dict(existing) if isinstance(existing, dict) else {}
            for k in shell_cfg.local_override_keys:
                if k in cfg:
                    payload[k] = cfg[k]
            atomic_write_json(local_path, payload)
            return {k: cfg.get(k) for k in shell_cfg.local_override_keys if k in cfg}

    _register_health_and_account_routes(
        api,
        shell_cfg=shell_cfg,
        src_dir=src_dir,
        adapter=adapter,
        job_mgr=job_mgr,
        cfg=cfg,
        cfg_lock=cfg_lock,
        runtime_state=runtime_state,
        startup_build_id=startup_build_id,
        persist_local_overrides=_persist_local_overrides,
    )
    _register_runtime_and_system_routes(
        api,
        shell_cfg=shell_cfg,
        data_dir=data_dir,
        adapter=adapter,
        job_mgr=job_mgr,
        runtime_state=runtime_state,
        is_loopback=_is_loopback,
        on_open_gui=on_open_gui,
        on_cleanup_runtime=on_cleanup_runtime,
    )

    api._persist_local_overrides = _persist_local_overrides  # type: ignore[attr-defined]
    return api


# ----------------- WINDOWS DESKTOP SHELL (EDGE --APP, MUTEX, TRAY) -----------------


def _local_urlopen(url_or_req: Any, timeout: float = 2.0):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    return opener.open(url_or_req, timeout=timeout)


def _force_window_foreground(hwnd: int) -> None:
    user32 = ctypes.windll.user32
    kernel32 = ctypes.windll.kernel32
    user32.ShowWindow(hwnd, 9 if user32.IsIconic(hwnd) else 5)
    fg_hwnd = user32.GetForegroundWindow()
    cur_tid = kernel32.GetCurrentThreadId()
    fg_tid = user32.GetWindowThreadProcessId(fg_hwnd, None) if fg_hwnd else 0
    attached = bool(fg_tid and fg_tid != cur_tid and user32.AttachThreadInput(cur_tid, fg_tid, True))
    try:
        user32.AllowSetForegroundWindow(0xFFFFFFFF)
        user32.BringWindowToTop(hwnd)
        user32.SetWindowPos(hwnd, -1, 0, 0, 0, 0, 0x0043)
        user32.SetWindowPos(hwnd, -2, 0, 0, 0, 0, 0x0043)
        user32.SetForegroundWindow(hwnd)
        with contextlib.suppress(Exception):
            user32.SwitchToThisWindow(hwnd, True)
    finally:
        if attached:
            user32.AttachThreadInput(cur_tid, fg_tid, False)


def focus_existing_gui_window(app_title: str) -> bool:
    if os.name != "nt":
        return False
    try:
        import ctypes.wintypes as wt

        user32 = ctypes.windll.user32
        dwmapi = getattr(ctypes.windll, "dwmapi", None)
        found: List[tuple] = []
        EnumWindowsProc = ctypes.WINFUNCTYPE(ctypes.c_bool, ctypes.c_void_p, ctypes.c_void_p)

        def callback(hwnd, _lparam):
            if user32.IsWindowVisible(hwnd):
                length = user32.GetWindowTextLengthW(hwnd)
                if length > 0:
                    buf = ctypes.create_unicode_buffer(length + 1)
                    user32.GetWindowTextW(hwnd, buf, length + 1)
                    title = buf.value
                    if title.startswith(app_title):
                        if dwmapi is not None:
                            cloaked = ctypes.c_int(0)
                            if dwmapi.DwmGetWindowAttribute(hwnd, 14, ctypes.byref(cloaked), ctypes.sizeof(cloaked)) == 0:
                                if cloaked.value != 0:
                                    return True
                        if not user32.IsIconic(hwnd):
                            rect = wt.RECT()
                            user32.GetWindowRect(hwnd, ctypes.byref(rect))
                            if (rect.right - rect.left) < 200 or (rect.bottom - rect.top) < 150:
                                return True
                        found.append((hwnd, title))
                        return False
            return True

        user32.EnumWindows(EnumWindowsProc(callback), 0)
        if found:
            _force_window_foreground(found[0][0])
            return True
    except Exception:
        pass
    return False


def _find_chromium_browsers(data_dir: Path) -> List[tuple]:
    edge_p = str(data_dir / "edge-profile")
    chrome_p = str(data_dir / "chrome-profile")
    candidates = [
        ("edge", r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe", edge_p),
        ("edge", r"C:\Program Files\Microsoft\Edge\Application\msedge.exe", edge_p),
        ("edge", os.path.expandvars(r"%LOCALAPPDATA%\Microsoft\Edge\Application\msedge.exe"), edge_p),
        ("chrome", r"C:\Program Files\Google\Chrome\Application\chrome.exe", chrome_p),
        ("chrome", r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe", chrome_p),
        ("chrome", os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"), chrome_p),
    ]
    found, seen = [], set()
    for name, exe_path, profile_dir in candidates:
        if name not in seen and exe_path and os.path.isfile(exe_path):
            found.append((name, exe_path, profile_dir))
            seen.add(name)
    return found


def launch_edge_app(url: str, *, app_title: str, data_dir: Path, log_fn: Callable[[str], None]) -> bool:
    if focus_existing_gui_window(app_title):
        return True
    for name, exe_path, profile_dir in _find_chromium_browsers(data_dir):
        try:
            os.makedirs(profile_dir, exist_ok=True)
            cmd = [
                exe_path,
                f"--app={url}",
                f"--user-data-dir={profile_dir}",
                "--no-first-run",
                "--no-default-browser-check",
                "--disable-extensions",
                "--disable-background-mode",
                "--disable-component-update",
                "--new-window",
                "--window-size=1420,920",
            ]
            startupinfo = None
            if os.name == "nt":
                with contextlib.suppress(Exception):
                    ctypes.windll.user32.AllowSetForegroundWindow(0xFFFFFFFF)
                startupinfo = subprocess.STARTUPINFO()
                startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
                startupinfo.wShowWindow = 1
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                startupinfo=startupinfo,
                close_fds=True,
            )
            time.sleep(0.8)
            if proc.poll() in (None, 0):
                for _ in range(8):
                    time.sleep(0.25)
                    if focus_existing_gui_window(app_title):
                        break
                log_fn(f"已通过 {name} 拉起桌面应用窗口: {url}")
                return True
        except Exception as exc:
            log_fn(f"拉起 {name} 失败: {exc}")
    with contextlib.suppress(Exception):
        webbrowser.open(url)
        return True
    return False


def acquire_single_instance_mutex(mutex_name: str, runtime_state: Dict[str, Any]) -> bool:
    if os.name != "nt":
        return True
    kernel32 = ctypes.windll.kernel32
    handle = kernel32.CreateMutexW(None, False, mutex_name)
    runtime_state["mutex_handle"] = handle
    return kernel32.GetLastError() != 183


def wake_existing_instance(shell_cfg: AppShellConfig, data_dir: Path, log_fn: Callable[[str], None]) -> None:
    if os.name == "nt":
        with contextlib.suppress(Exception):
            ctypes.windll.user32.AllowSetForegroundWindow(0xFFFFFFFF)
    if focus_existing_gui_window(shell_cfg.app_title):
        return
    port_file = data_dir / "active_port.txt"
    if port_file.is_file():
        port_s = port_file.read_text(encoding="utf-8-sig").strip()
        if port_s.isdigit():
            url = f"http://127.0.0.1:{port_s}"
            with contextlib.suppress(Exception):
                with _local_urlopen(f"{url}/api/health", timeout=2.5) as resp:
                    if resp.status == 200:
                        launch_edge_app(url, app_title=shell_cfg.app_title, data_dir=data_dir, log_fn=log_fn)
                        return


def find_available_port(start_port: int = 18785, max_tries: int = 25) -> int:
    for offset in range(max_tries):
        port = start_port + offset
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            if os.name == "nt" and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            else:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue
    raise RuntimeError(f"Unable to bind any port in range {start_port}..{start_port + max_tries - 1}")


def wait_for_server_ready(port: int, app_id: str, timeout_sec: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout_sec
    url = f"http://127.0.0.1:{port}/api/health"
    while time.monotonic() < deadline:
        with contextlib.suppress(Exception):
            with _local_urlopen(url, timeout=1.5) as resp:
                if resp.status == 200 and json.loads(resp.read().decode("utf-8")).get("app") == app_id:
                    return True
        time.sleep(0.25)
    return False


def run_tray_main_loop(
    shell_cfg: AppShellConfig,
    *,
    url: str,
    data_dir: Path,
    stop_event: threading.Event,
    job_mgr: Any,
    cleanup_fn: Callable[[], None],
    log_fn: Callable[[str], None],
    on_release_gpu: Optional[Callable[[], None]] = None,
    adapter: Any = None,
) -> None:
    try:
        import pystray
        from PIL import Image, ImageDraw

        img = Image.new("RGBA", (64, 64), (15, 23, 42, 255))
        draw = ImageDraw.Draw(img)
        draw.rounded_rectangle((6, 6, 58, 58), radius=14, fill=(14, 165, 233, 255))
        draw.polygon([(21, 18), (45, 32), (21, 46)], fill=(255, 255, 255, 255))
        draw.rectangle((45, 18, 50, 46), fill=(186, 230, 253, 255))

        def on_open(_icon, _item):
            threading.Thread(
                target=launch_edge_app,
                args=(url,),
                kwargs={"app_title": shell_cfg.app_title, "data_dir": data_dir, "log_fn": log_fn},
                daemon=True,
            ).start()

        def on_open_jobs(_icon, _item):
            if os.name == "nt":
                subprocess.Popen(["explorer.exe", str(job_mgr.jobs_dir)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        def on_release(_icon, _item):
            if callable(on_release_gpu):
                log_fn("托盘请求：释放全部云端 GPU 算力...")
                threading.Thread(target=on_release_gpu, daemon=True).start()

        def on_exit(icon, _item):
            log_fn("托盘请求：安全退出并释放云端算力...")
            stop_event.set()
            with contextlib.suppress(Exception):
                job_mgr.shutdown()
            if adapter is not None and hasattr(adapter, "close"):
                with contextlib.suppress(Exception):
                    adapter.close()
            with contextlib.suppress(Exception):
                cleanup_fn()
            with contextlib.suppress(Exception):
                icon.stop()
            os._exit(0)

        items = [
            pystray.MenuItem(f"打开 {shell_cfg.app_title}", on_open, default=True),
            pystray.MenuItem("打开输出目录", on_open_jobs),
        ]
        if callable(on_release_gpu):
            items.append(pystray.MenuItem("释放云端 GPU（停止全部算力）", on_release))
        items.append(pystray.MenuItem("退出程序（释放算力）", on_exit))
        menu = pystray.Menu(*items)
        tooltip = shell_cfg.tray_tooltip or f"{shell_cfg.app_title} ({shell_cfg.app_subtitle})"
        icon = pystray.Icon(shell_cfg.tray_icon_name, img, tooltip, menu)

        def _watch():
            stop_event.wait()
            with contextlib.suppress(Exception):
                icon.stop()

        threading.Thread(target=_watch, daemon=True).start()
        icon.run()
    except Exception as exc:
        log_fn(f"系统托盘不可用 ({exc})，转入后台常驻。")
        while not stop_event.is_set():
            time.sleep(0.5)


def run_desktop_main(
    shell_cfg: AppShellConfig,
    *,
    argv: Optional[List[str]],
    data_dir: Path,
    logs_dir: Path,
    config_file: Path,
    default_config: Dict[str, Any],
    app_factory: Callable[[Dict[str, Any], Dict[str, Any], Callable[[str], None]], FastAPI],
    on_release_gpu: Optional[Callable[[FastAPI], None]] = None,
) -> int:
    ensure_valid_stdio(logs_dir)
    parser = argparse.ArgumentParser(description=shell_cfg.app_title)
    parser.add_argument("--port", type=int, default=0, help="Override listen port")
    parser.add_argument("--no-browser", action="store_true", help="Run server without opening desktop GUI window")
    parser.add_argument("--no-tray", action="store_true", help="Disable system tray loop")
    args = parser.parse_args(argv)

    def log_line(msg: str) -> None:
        line = f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n"
        with contextlib.suppress(Exception):
            append_bounded_log(logs_dir / "app.log", line)
        with contextlib.suppress(Exception):
            print(msg, flush=True)

    def _sys_excepthook(exc_type, exc_val, exc_tb) -> None:
        tb = "".join(traceback.format_exception(exc_type, exc_val, exc_tb))
        log_line(f"[UNCAUGHT] {tb.strip()}")

    def _thread_excepthook(t_args) -> None:
        tb = "".join(traceback.format_exception(t_args.exc_type, t_args.exc_value, t_args.exc_traceback))
        log_line(f"[THREAD_UNCAUGHT:{getattr(t_args.thread, 'name', '?')}] {tb.strip()}")

    sys.excepthook = _sys_excepthook
    threading.excepthook = _thread_excepthook

    runtime_state: Dict[str, Any] = {
        "port": shell_cfg.default_port,
        "url": f"http://127.0.0.1:{shell_cfg.default_port}",
        "stop_event": threading.Event(),
        "mutex_handle": None,
    }

    if not args.no_browser and not acquire_single_instance_mutex(shell_cfg.mutex_name, runtime_state):
        wake_existing_instance(shell_cfg, data_dir, log_line)
        return 0

    cfg = load_shell_config(config_file, data_dir, default_config)
    preferred_port = args.port if args.port > 0 else int(cfg.get("port", shell_cfg.default_port))
    port = find_available_port(preferred_port)
    app_url = f"http://127.0.0.1:{port}"
    runtime_state["port"] = port
    runtime_state["url"] = app_url
    stop_event = runtime_state["stop_event"]

    pid_file = data_dir / "app.pid"
    port_file = data_dir / "active_port.txt"
    pid_file.write_text(str(os.getpid()), encoding="utf-8")
    port_file.write_text(str(port), encoding="utf-8")

    def cleanup_runtime_files() -> None:
        for p in (pid_file, port_file):
            with contextlib.suppress(OSError):
                if p.is_file():
                    p.unlink()

    app = app_factory(cfg, runtime_state, log_line)
    log_line(f"{shell_cfg.app_title} 启动 (PID={os.getpid()}, URL={app_url})")

    threading.Thread(
        target=lambda: uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning", log_config=None),
        daemon=True,
    ).start()

    if not args.no_browser:
        def _open_when_ready():
            wait_for_server_ready(port, shell_cfg.app_id, timeout_sec=10.0)
            launch_edge_app(app_url, app_title=shell_cfg.app_title, data_dir=data_dir, log_fn=log_line)

        threading.Thread(target=_open_when_ready, daemon=True).start()

    tray_release_cb = (lambda: on_release_gpu(app)) if callable(on_release_gpu) else None
    try:
        if args.no_tray:
            while not stop_event.is_set():
                time.sleep(0.4)
        else:
            run_tray_main_loop(
                shell_cfg,
                url=app_url,
                data_dir=data_dir,
                stop_event=stop_event,
                job_mgr=app.state.job_mgr,
                cleanup_fn=cleanup_runtime_files,
                log_fn=log_line,
                on_release_gpu=tray_release_cb,
                adapter=getattr(app.state, "adapter", None),
            )
    except KeyboardInterrupt:
        pass
    finally:
        stop_event.set()
        app.state.job_mgr.shutdown()
        if hasattr(app.state, "adapter") and hasattr(app.state.adapter, "close"):
            with contextlib.suppress(Exception):
                app.state.adapter.close()
        cleanup_runtime_files()
        log_line(f"{shell_cfg.app_title} 已优雅退出")

    return 0
