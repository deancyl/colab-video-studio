"""CLI entry point and doctor health check for colab-bridge."""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
import sys
from pathlib import Path
from typing import List, Optional

from packaging.version import Version

try:
    from .auth_manager import load_oauth_client_config
    from .mcp_server import build_service, main as run_mcp_main
    from .models import ColabBridgeError
    from .storage import BridgePaths, load_config
except (ImportError, ValueError):
    from auth_manager import load_oauth_client_config
    from mcp_server import build_service, main as run_mcp_main
    from models import ColabBridgeError
    from storage import BridgePaths, load_config


def run_doctor(paths: BridgePaths) -> dict:
    """Validate Python version, dependencies, OAuth config, storage, and plugin registration."""
    checks = []
    ok = True

    py_ok = sys.version_info >= (3, 12)
    checks.append(
        {
            "name": "python_version",
            "ok": py_ok,
            "detail": f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
        }
    )
    ok = ok and py_ok

    for pkg in ("colab_cli", "mcp", "nbformat", "google.auth", "filelock"):
        try:
            __import__(pkg)
            checks.append({"name": f"import_{pkg}", "ok": True, "detail": "available"})
        except Exception as exc:
            checks.append({"name": f"import_{pkg}", "ok": False, "detail": str(exc)})
            ok = False

    min_cli_ver = "0.8.1"
    try:
        cli_ver = importlib.metadata.version("google-colab-cli")
        cli_ver_ok = Version(cli_ver) >= Version(min_cli_ver)
        detail = (
            cli_ver
            if cli_ver_ok
            else f"{cli_ver} (< {min_cli_ver}; upgrade to >= {min_cli_ver} to avoid SSH/port-forward HTTP 403)"
        )
        checks.append({"name": "google_colab_cli_version", "ok": cli_ver_ok, "detail": detail})
        ok = ok and cli_ver_ok
    except Exception as exc:
        checks.append({"name": "google_colab_cli_version", "ok": False, "detail": str(exc)})
        ok = False

    try:
        paths.ensure_dirs()
        cfg = load_config(paths)
        oauth_cfg = load_oauth_client_config(paths, cfg)
        has_client = bool(oauth_cfg.get("installed") or oauth_cfg.get("web"))
        checks.append({"name": "oauth_client_config", "ok": has_client, "detail": "loaded"})
        ok = ok and has_client
    except Exception as exc:
        checks.append({"name": "oauth_client_config", "ok": False, "detail": str(exc)})
        ok = False

    plugin_dir = Path.home() / ".gemini" / "config" / "plugins" / "colab"
    plugin_registered = (plugin_dir / "plugin.json").exists() and (plugin_dir / "mcp_config.json").exists()
    checks.append(
        {
            "name": "plugin_registered",
            "ok": plugin_registered,
            "detail": str(plugin_dir),
        }
    )

    return {
        "ok": ok,
        "home": str(paths.home),
        "checks": checks,
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="colab-bridge", description="Antigravity Multi-Account Colab Bridge CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("doctor", help="Verify runtime environment, dependencies, and plugin registration")
    sub.add_parser("mcp", help="Start the MCP stdio server")

    p_acc = sub.add_parser("accounts", help="List bound Colab accounts")
    p_acc.add_argument("--refresh", action="store_true", help="Refresh CCU usage from Colab backend")

    p_login = sub.add_parser("login", help="Interactive terminal OAuth2 login for a Colab account")
    p_login.add_argument("--account", help="Preferred account alias")
    p_login.add_argument("--label", help="Human-readable label")
    p_login.add_argument("--no-browser", action="store_true", help="Do not auto-open browser")

    p_rt = sub.add_parser("runtimes", help="List active runtimes")
    p_rt.add_argument("--account", help="Filter by account")
    p_rt.add_argument("--no-sync", action="store_true", help="Read local cached state only")

    p_exec = sub.add_parser("exec", help="Execute inline Python code on Colab")
    p_exec.add_argument("code", help="Python or !shell snippet to execute")
    p_exec.add_argument("--account", help="Target account")
    p_exec.add_argument("--session", help="Target session name")
    p_exec.add_argument("--gpu", help="GPU type (T4, L4, G4, A100, H100)")
    p_exec.add_argument("--tpu", help="TPU type (V5E1, V6E1)")
    p_exec.add_argument("--high-mem", action="store_true", help="Request High-RAM shape")

    args = parser.parse_args(argv)
    paths = BridgePaths()

    if args.command == "mcp":
        run_mcp_main()
        return 0

    if args.command == "doctor":
        report = run_doctor(paths)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report["ok"] else 1

    svc = build_service(paths)
    try:
        if args.command == "accounts":
            print(json.dumps(svc.list_accounts(refresh_usage=args.refresh), ensure_ascii=False, indent=2))
            return 0

        if args.command == "login":
            started = svc.auth_manager.start_login(
                account_hint=args.account,
                label=args.label,
                open_browser=not args.no_browser,
            )
            print("Authorization URL:\n" + started["auth_url"] + "\n", file=sys.stderr)
            code = input("Paste authorization code: ").strip()
            done = svc.auth_manager.finish_login(
                started["flow_id"],
                code,
                account=args.account,
                label=args.label,
            )
            print(json.dumps(done, ensure_ascii=False, indent=2))
            return 0

        if args.command == "runtimes":
            print(
                json.dumps(
                    svc.sync_and_list_runtimes(account=args.account, sync_remote=not args.no_sync),
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0

        if args.command == "exec":
            res = svc.exec_code(
                args.code,
                account=args.account,
                session_name=args.session,
                gpu=args.gpu,
                tpu=args.tpu,
                high_mem=args.high_mem,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0 if res.get("ok") else 1
    except ColabBridgeError as exc:
        print(json.dumps({"ok": False, "error": exc.to_dict()}, ensure_ascii=False, indent=2), file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
