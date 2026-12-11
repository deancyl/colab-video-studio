"""MCP stdio server exposing multi-account Google Colab tools."""

from __future__ import annotations

import logging
from typing import Any, Callable, Dict, List, Optional

try:
    from mcp.server.mcpserver import MCPServer as _BaseMCPServer
except ImportError:  # pragma: no cover - fallback for mcp<2.0
    from mcp.server.fastmcp import FastMCP as _BaseMCPServer  # type: ignore[no-redef]

try:
    from .auth_manager import AuthManager
    from .colab_service import ColabService
    from .models import ColabBridgeError
    from .router import AccountRouter
    from .storage import (
        BridgePaths,
        StateRepository,
        TokenStore,
        load_config,
        setup_logging,
    )
except (ImportError, ValueError):
    from auth_manager import AuthManager
    from colab_service import ColabService
    from models import ColabBridgeError
    from router import AccountRouter
    from storage import (
        BridgePaths,
        StateRepository,
        TokenStore,
        load_config,
        setup_logging,
    )


logger = logging.getLogger("colab_bridge.mcp")


def build_service(paths: Optional[BridgePaths] = None) -> ColabService:
    """Create a fully wired ColabService instance with isolated local storage."""
    resolved_paths = paths or BridgePaths()
    resolved_paths.ensure_dirs()
    setup_logging(resolved_paths.logs_dir, log_to_stderr=False)
    config = load_config(resolved_paths)
    repo = StateRepository(resolved_paths)
    token_store = TokenStore(resolved_paths.tokens_dir)
    auth_manager = AuthManager(resolved_paths, repo, token_store, config)
    router = AccountRouter()
    return ColabService(resolved_paths, repo, token_store, config, auth_manager, router)


def _run_tool(fn: Callable[..., Dict[str, Any]], *args: Any, **kwargs: Any) -> Dict[str, Any]:
    """Execute a service operation and return a structured error envelope on failure."""
    try:
        return fn(*args, **kwargs)
    except ColabBridgeError as exc:
        return {"ok": False, "error": exc.to_dict()}
    except Exception as exc:  # pragma: no cover - unexpected defensive guard
        logger.exception("Unhandled error in MCP tool %s", getattr(fn, "__name__", repr(fn)))
        return {
            "ok": False,
            "error": {
                "code": "INTERNAL_ERROR",
                "message": str(exc),
            },
        }


def create_mcp_server(service: Optional[ColabService] = None) -> _BaseMCPServer:
    """Instantiate and register all 17 colab_* MCP tools on an MCPServer."""
    svc = service or build_service()
    server = _BaseMCPServer("colab-bridge")

    @server.tool()
    def colab_login_start(
        account_hint: Optional[str] = None,
        label: Optional[str] = None,
        open_browser: bool = True,
    ) -> Dict[str, Any]:
        """Start OAuth2 login for a Google Colab account and return flow_id + auth_url."""
        return _run_tool(
            svc.auth_manager.start_login,
            account_hint=account_hint,
            label=label,
            open_browser=open_browser,
        )

    @server.tool()
    def colab_login_finish(
        flow_id: str,
        code: str,
        account: Optional[str] = None,
        label: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Complete OAuth2 login with flow_id and authorization code copied from browser."""
        return _run_tool(
            svc.auth_manager.finish_login,
            flow_id=flow_id,
            code=code,
            account=account,
            label=label,
        )

    @server.tool()
    def colab_list_accounts(refresh_usage: bool = False) -> Dict[str, Any]:
        """List all bound Google Colab accounts, tiers, CCU balances, cooldowns, and active sessions."""
        return _run_tool(svc.list_accounts, refresh_usage=refresh_usage)

    @server.tool()
    def colab_set_default_account(account: str) -> Dict[str, Any]:
        """Set the preferred default Google Colab account."""
        return _run_tool(svc.set_default_account, account=account)

    @server.tool()
    def colab_remove_account(account: str) -> Dict[str, Any]:
        """Remove a bound Google Colab account and delete its isolated OAuth token."""
        return _run_tool(svc.auth_manager.remove_account, account=account)

    @server.tool()
    def colab_get_usage(account: Optional[str] = None) -> Dict[str, Any]:
        """Query live Colab CCU compute unit balance, hourly rate, and active assignments."""
        return _run_tool(svc.get_usage, account=account)

    @server.tool()
    def colab_create_runtime(
        account: Optional[str] = None,
        session_name: Optional[str] = None,
        gpu: Optional[str] = None,
        tpu: Optional[str] = None,
        high_mem: bool = False,
        auto_failover: bool = True,
        fallback_gpus: Optional[List[str]] = None,
        snipe_rounds: int = 1,
        wait_timeout_sec: int = 0,
    ) -> Dict[str, Any]:
        """Allocate a Colab runtime (CPU, GPU: T4/L4/G4/A100/H100, or TPU: V5E1/V6E1) with optional pre-flight sniping, zero-CCU queue wait, & fast fallback_gpus."""
        return _run_tool(
            svc.create_runtime,
            account=account,
            session_name=session_name,
            gpu=gpu,
            tpu=tpu,
            high_mem=high_mem,
            auto_failover=auto_failover,
            fallback_gpus=fallback_gpus,
            snipe_rounds=snipe_rounds,
            wait_timeout_sec=wait_timeout_sec,
        )

    @server.tool()
    def colab_list_runtimes(
        account: Optional[str] = None,
        sync_remote: bool = True,
    ) -> Dict[str, Any]:
        """List active Colab runtimes across one or all accounts, syncing with Colab backend."""
        return _run_tool(svc.sync_and_list_runtimes, account=account, sync_remote=sync_remote)

    @server.tool()
    def colab_stop_runtime(
        account: str,
        session_name: Optional[str] = None,
        endpoint: Optional[str] = None,
        stop_all_for_account: bool = False,
    ) -> Dict[str, Any]:
        """Stop and unassign one or all Colab runtimes on an account to stop CCU consumption."""
        return _run_tool(
            svc.stop_runtime,
            account=account,
            session_name=session_name,
            endpoint=endpoint,
            stop_all_for_account=stop_all_for_account,
        )

    @server.tool()
    def colab_restart_kernel(
        account: str,
        session_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Restart the Jupyter kernel on an active Colab runtime."""
        return _run_tool(svc.restart_kernel, account=account, session_name=session_name)

    @server.tool()
    def colab_exec_code(
        code: str,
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
        """Execute Python or !shell code on a specified or auto-routed Colab runtime."""
        return _run_tool(
            svc.exec_code,
            code=code,
            account=account,
            session_name=session_name,
            gpu=gpu,
            tpu=tpu,
            high_mem=high_mem,
            auto_create=auto_create,
            env=env,
            timeout_sec=timeout_sec,
            save_images=save_images,
        )

    @server.tool()
    def colab_exec_file(
        local_path: str,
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
        """Execute a local .py script or .ipynb notebook cell-by-cell on a Colab runtime."""
        return _run_tool(
            svc.exec_file,
            local_path=local_path,
            account=account,
            session_name=session_name,
            gpu=gpu,
            tpu=tpu,
            high_mem=high_mem,
            auto_create=auto_create,
            env=env,
            timeout_sec=timeout_sec,
            save_images=save_images,
            save_executed_ipynb=save_executed_ipynb,
        )

    @server.tool()
    def colab_run_ephemeral(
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
        """Run a one-shot job on a temporary Colab runtime (upload -> execute -> download -> unassign)."""
        return _run_tool(
            svc.run_ephemeral,
            code=code,
            local_path=local_path,
            account=account,
            gpu=gpu,
            tpu=tpu,
            high_mem=high_mem,
            upload_files=upload_files,
            download_files=download_files,
            env=env,
            timeout_sec=timeout_sec,
            save_images=save_images,
        )

    @server.tool()
    def colab_exec_multi(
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
        """Execute code or sharded tasks concurrently across multiple Colab accounts."""
        return _run_tool(
            svc.exec_multi,
            tasks=tasks,
            code=code,
            accounts=accounts,
            gpu=gpu,
            tpu=tpu,
            high_mem=high_mem,
            auto_create=auto_create,
            stop_after=stop_after,
            max_concurrency=max_concurrency,
            timeout_sec=timeout_sec,
        )

    @server.tool()
    def colab_list_files(
        account: str,
        remote_path: str = "",
        session_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        """List files inside an active Colab runtime workspace."""
        return _run_tool(
            svc.list_files,
            account=account,
            remote_path=remote_path,
            session_name=session_name,
        )

    @server.tool()
    def colab_upload_file(
        account: str,
        local_path: str,
        remote_path: Optional[str] = None,
        session_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Upload a local file into an active Colab runtime."""
        return _run_tool(
            svc.upload_file,
            account=account,
            local_path=local_path,
            remote_path=remote_path,
            session_name=session_name,
        )

    @server.tool()
    def colab_download_file(
        account: str,
        remote_path: str,
        local_path: Optional[str] = None,
        session_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Download a file from an active Colab runtime to the local filesystem."""
        return _run_tool(
            svc.download_file,
            account=account,
            remote_path=remote_path,
            local_path=local_path,
            session_name=session_name,
        )

    return server


def main() -> None:
    svc = build_service()
    svc.start_watchdog()
    try:
        server = create_mcp_server(svc)
        server.run(transport="stdio")
    finally:
        svc.stop_watchdog()


if __name__ == "__main__":
    main()
