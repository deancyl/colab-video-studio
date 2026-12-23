"""Kernel execution, output formatting, and transport helper utilities for colab-bridge."""

from __future__ import annotations

import contextlib
import logging
import re
from typing import Any, Dict, List, Optional

from colab_cli.client import ColabRequestError, Shape, TooManyAssignmentsError, shape_display_label
import html2text
from nbformat.v4 import new_output
import requests

try:
    from .models import AccountAuthError, ColabBridgeError
except (ImportError, ValueError):
    from models import AccountAuthError, ColabBridgeError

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
