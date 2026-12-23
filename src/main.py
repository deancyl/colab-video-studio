#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Colab Video Studio — Standalone Windows Desktop GUI for Composable Cloud Video Denoise/SR/VFI.
Assembles the shared `core` shell + pluggable `video_enhance` module cleanly for future merging.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

SRC_DIR = Path(__file__).resolve().parent
BASE_DIR = SRC_DIR.parent
CONFIG_DIR = BASE_DIR / "config"
DATA_DIR = BASE_DIR / "data"
LOGS_DIR = BASE_DIR / "logs"
STATIC_DIR = SRC_DIR / "static"
CONFIG_FILE = CONFIG_DIR / "config.json"

for _d in (CONFIG_DIR, DATA_DIR, LOGS_DIR):
    _d.mkdir(parents=True, exist_ok=True)

if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from core.bridge_adapter import ColabBridgeAdapter  # noqa: E402
from core.colab_mcp_client import DEFAULT_COLAB_MCP_ENDPOINT  # noqa: E402
from core.desktop_shell import (  # noqa: E402
    AppShellConfig,
    compute_disk_build_id,
    create_shell_app,
    ensure_valid_stdio,
    launch_edge_app,
    load_shell_config,
    run_desktop_main,
)

ensure_valid_stdio(LOGS_DIR)
from modules.video_enhance.engine_bridge import EngineBridge  # noqa: E402
from modules.video_enhance.job_manager import VideoEnhanceJobManager  # noqa: E402
from modules.video_enhance.router import create_video_enhance_router  # noqa: E402

SHELL_CFG = AppShellConfig(
    app_id="colab-video-gui",
    app_title="Colab Video Studio",
    app_subtitle="云端视频降噪 · 超分 · 60fps 补帧工作台",
    mutex_name="Local\\ColabVideoStudioSingleInstanceMutex",
    default_port=18785,
    tray_icon_name="ColabVideoStudio",
    local_override_keys=("pro_auto_stop", "preferred_mode", "ui_simple_mode", "pro_wait_queue"),
)

DEFAULT_CONFIG: Dict[str, Any] = {
    "port": 18785,
    "colab_bridge_dir": "",
    "engine_dir": "",
    "default_session_name": "ve-studio-task",
    "heartbeat_interval_sec": 150,
    "pro_post_idle_stop_sec": 180,
    "max_upload_mb": 2048,
    "chunk_sec": 10.0,
    "direct_max_mb": 40.0,
    "direct_max_sec": 45.0,
    "http_proxy": "",
    "colab_backend": "bridge",
    "colab_mcp_endpoint": DEFAULT_COLAB_MCP_ENDPOINT,
    "colab_mcp_quota_project": "",
    "pro_auto_stop": False,
    "pro_wait_queue": False,
}

STARTUP_BUILD_ID = compute_disk_build_id(SRC_DIR)


def create_app(
    config_override: Optional[Dict[str, Any]] = None,
    adapter_override: Any = None,
    config_file: Optional[Path] = None,
    runtime_state_override: Optional[Dict[str, Any]] = None,
    log_fn: Optional[Callable[[str], None]] = None,
):
    """Assemble FastAPI app with decoupled `core` shell + pluggable `video_enhance` router."""
    active_cfg_file = Path(config_file) if config_file is not None else CONFIG_FILE
    cfg = load_shell_config(active_cfg_file, DATA_DIR, DEFAULT_CONFIG)
    if config_override:
        cfg.update(config_override)

    adapter = adapter_override or ColabBridgeAdapter(
        base_dir=BASE_DIR,
        bridge_dir_override=str(cfg.get("colab_bridge_dir") or ""),
        http_proxy=str(cfg.get("http_proxy") or ""),
        colab_backend=str(cfg.get("colab_backend") or "bridge"),
        colab_mcp_endpoint=str(cfg.get("colab_mcp_endpoint") or DEFAULT_COLAB_MCP_ENDPOINT),
        colab_mcp_quota_project=str(cfg.get("colab_mcp_quota_project") or ""),
    )
    engine = EngineBridge(base_dir=BASE_DIR, engine_dir_override=str(cfg.get("engine_dir") or ""))
    jobs_dir = Path(str(cfg.get("jobs_dir") or (DATA_DIR / "jobs")))
    poll_sec = float(cfg.get("poll_interval_sec") or 12.0)

    job_mgr = VideoEnhanceJobManager(
        adapter=adapter,
        engine=engine,
        jobs_dir=jobs_dir,
        default_session_name=str(cfg.get("default_session_name") or "ve-studio-task"),
        poll_interval_sec=poll_sec,
        heartbeat_interval_sec=float(cfg.get("heartbeat_interval_sec") or 150.0),
        pro_post_idle_stop_sec=float(cfg.get("pro_post_idle_stop_sec", 180.0)),
        free_direct_max_mb=float(cfg.get("free_direct_max_mb", cfg.get("direct_max_mb", 20.0))),
        free_direct_max_sec=float(cfg.get("free_direct_max_sec", cfg.get("direct_max_sec", 15.0))),
    )

    rt_state = runtime_state_override if runtime_state_override is not None else {"port": int(cfg.get("port", 18785))}
    logger = log_fn or (lambda msg: print(msg, flush=True))

    app = create_shell_app(
        SHELL_CFG,
        src_dir=SRC_DIR,
        base_dir=BASE_DIR,
        data_dir=DATA_DIR,
        config_file=active_cfg_file,
        static_dir=STATIC_DIR,
        adapter=adapter,
        job_mgr=job_mgr,
        cfg=cfg,
        runtime_state=rt_state,
        startup_build_id=STARTUP_BUILD_ID,
        on_open_gui=lambda url: launch_edge_app(url, app_title=SHELL_CFG.app_title, data_dir=DATA_DIR, log_fn=logger),
    )

    app.state.engine = engine
    ve_router = create_video_enhance_router(
        job_mgr=job_mgr,
        engine=engine,
        data_dir=DATA_DIR,
        cfg=cfg,
    )
    app.include_router(ve_router)
    return app


def _release_all_gpu_from_tray(app) -> None:
    log_fn = getattr(app.state, "log_fn", None)

    def _warn(msg: str) -> None:
        if callable(log_fn):
            log_fn(msg)
        else:
            print(msg, file=sys.stderr, flush=True)

    try:
        if hasattr(app.state.job_mgr, "cancel_all_and_release"):
            app.state.job_mgr.cancel_all_and_release()
    except Exception as exc:
        _warn(f"[tray] 释放本地任务与会话失败: {exc}")
    try:
        acc_data = app.state.adapter.list_accounts(refresh_usage=False)
        for item in (acc_data.get("accounts") if isinstance(acc_data, dict) else []):
            if isinstance(item, dict) and item.get("account"):
                acct_name = str(item["account"])
                try:
                    app.state.adapter.stop_runtime(
                        account=acct_name,
                        session_name=None,
                        stop_all_for_account=True,
                    )
                except Exception as exc:
                    _warn(f"[tray] 停止账号 {acct_name} 云端运行时失败: {exc}")
    except Exception as exc:
        _warn(f"[tray] 拉取账号列表以释放 GPU 失败: {exc}")


def main(argv: Optional[List[str]] = None) -> int:
    return run_desktop_main(
        SHELL_CFG,
        argv=argv,
        data_dir=DATA_DIR,
        logs_dir=LOGS_DIR,
        config_file=CONFIG_FILE,
        default_config=DEFAULT_CONFIG,
        app_factory=lambda cfg, rt_state, log_fn: create_app(
            config_override=cfg,
            config_file=CONFIG_FILE,
            runtime_state_override=rt_state,
            log_fn=log_fn,
        ),
        on_release_gpu=_release_all_gpu_from_tray,
    )


if __name__ == "__main__":
    raise SystemExit(main())
