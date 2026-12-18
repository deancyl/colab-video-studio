"""Official Google Colab Remote MCP client (https://colaboratory.googleapis.com/mcp).

Implements the Google-hosted Colab MCP JSON-RPC 2.0 protocol and official runtime
file-transfer REST endpoints (GET /files/{path}, chunked PUT /api/contents/{path})
using pure Python stdlib so it works over HTTP/HTTPS proxies without WebSocket
handshake dependencies.
"""

from __future__ import annotations

import base64
import contextlib
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

DEFAULT_COLAB_MCP_ENDPOINT = "https://colaboratory.googleapis.com/mcp"
COLAB_OAUTH_SCOPE = "https://www.googleapis.com/auth/colaboratory"
DEFAULT_UPLOAD_CHUNK_BYTES = 24 * 1024 * 1024


class ColabMCPError(RuntimeError):
    """Structured error raised by official Colab Remote MCP calls."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "COLAB_MCP_ERROR",
        http_status: int = 0,
        details: Any = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.http_status = http_status
        self.details = details


def _classify_mcp_error_code(text: str, http_status: int = 0) -> str:
    low = (text or "").lower()
    if "deadline_exceeded" in low or http_status == 504:
        return "DEADLINE_EXCEEDED"
    if "unavailable" in low or http_status == 503:
        return "UNAVAILABLE"
    if "failed_precondition" in low or "no capacity" in low or "quota" in low:
        return "FAILED_PRECONDITION"
    if "not_found" in low or http_status == 404:
        return "NOT_FOUND"
    if "unauthenticated" in low or "invalid_grant" in low or http_status == 401:
        return "UNAUTHENTICATED"
    if "permission_denied" in low or "insufficient" in low or http_status == 403:
        return "PERMISSION_DENIED"
    return "COLAB_MCP_ERROR"


def _parse_mcp_http_body(raw_text: str) -> Dict[str, Any]:
    s = (raw_text or "").strip()
    if not s:
        return {}
    if s.startswith("{"):
        return json.loads(s)
    last_obj: Dict[str, Any] = {}
    for line in s.splitlines():
        ln = line.strip()
        if ln.startswith("data:"):
            payload = ln[5:].strip()
            if payload and payload != "[DONE]":
                try:
                    cand = json.loads(payload)
                    if isinstance(cand, dict):
                        last_obj = cand
                except json.JSONDecodeError:
                    continue
    if last_obj:
        return last_obj
    raise ColabMCPError(f"无法解析 Colab MCP 响应: {s[:200]}", code="INVALID_RESPONSE")


def _extract_tool_payload(envelope: Dict[str, Any]) -> Any:
    if "error" in envelope and isinstance(envelope["error"], dict):
        err = envelope["error"]
        msg = str(err.get("message") or err)
        raise ColabMCPError(msg, code=_classify_mcp_error_code(msg), details=err)

    result = envelope.get("result")
    if not isinstance(result, dict):
        return result

    is_err = bool(result.get("isError"))
    structured = result.get("structuredContent")
    content = result.get("content")
    text_parts: List[str] = []
    if isinstance(content, list):
        for block in content:
            if isinstance(block, dict) and block.get("type") == "text":
                text_parts.append(str(block.get("text") or ""))
    joined_text = "\n".join(p for p in text_parts if p).strip()

    if is_err:
        msg = joined_text or json.dumps(structured or result, ensure_ascii=False)
        raise ColabMCPError(msg, code=_classify_mcp_error_code(msg), details=result)

    if structured is not None:
        return structured
    if joined_text:
        if joined_text.startswith("{") or joined_text.startswith("["):
            try:
                return json.loads(joined_text)
            except json.JSONDecodeError:
                pass
        return {"text": joined_text}
    return result


class OfficialColabMCPClient:
    """Client for Google's hosted Colab Remote MCP server."""

    def __init__(
        self,
        *,
        endpoint: str = DEFAULT_COLAB_MCP_ENDPOINT,
        token_provider: Optional[Callable[[], str]] = None,
        quota_project: str = "",
        http_proxy: str = "",
        timeout_sec: float = 60.0,
    ) -> None:
        self.endpoint = (endpoint or DEFAULT_COLAB_MCP_ENDPOINT).strip()
        self._token_provider = token_provider
        self.quota_project = (quota_project or "").strip()
        self.http_proxy = (http_proxy or "").strip()
        self.timeout_sec = max(5.0, float(timeout_sec))
        self._rpc_id = 0

    def _build_opener(self) -> urllib.request.OpenerDirector:
        proxy_url = (
            self.http_proxy
            or os.environ.get("HTTPS_PROXY")
            or os.environ.get("https_proxy")
            or os.environ.get("HTTP_PROXY")
            or os.environ.get("http_proxy")
            or ""
        ).strip()
        if proxy_url:
            return urllib.request.build_opener(
                urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url})
            )
        return urllib.request.build_opener()

    def _headers(self, *, require_auth: bool = True) -> Dict[str, str]:
        h = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if require_auth:
            tok = self._token_provider() if callable(self._token_provider) else ""
            tok = str(tok or "").strip()
            if not tok:
                raise ColabMCPError("缺少 Google OAuth access_token（需 colaboratory scope）", code="UNAUTHENTICATED")
            h["Authorization"] = f"Bearer {tok}"
            if self.quota_project:
                h["x-goog-user-project"] = self.quota_project
        return h

    def _rpc(
        self,
        method: str,
        params: Optional[Dict[str, Any]] = None,
        *,
        require_auth: bool = True,
        timeout_sec: Optional[float] = None,
    ) -> Dict[str, Any]:
        self._rpc_id += 1
        body = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": self._rpc_id,
                "method": method,
                "params": params or {},
            },
            ensure_ascii=False,
        ).encode("utf-8")
        req = urllib.request.Request(
            self.endpoint,
            data=body,
            method="POST",
            headers=self._headers(require_auth=require_auth),
        )
        opener = self._build_opener()
        t_out = max(5.0, float(timeout_sec if timeout_sec is not None else self.timeout_sec))
        try:
            with opener.open(req, timeout=t_out) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
            return _parse_mcp_http_body(raw)
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="replace")
            except Exception:
                err_body = str(exc)
            raise ColabMCPError(
                f"HTTP {exc.code}: {err_body[:400]}",
                code=_classify_mcp_error_code(err_body, http_status=exc.code),
                http_status=exc.code,
                details=err_body,
            ) from exc
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, TimeoutError):
                raise ColabMCPError(f"Colab MCP 请求超时 (>{t_out:.0f}s)", code="DEADLINE_EXCEEDED") from exc
            raise ColabMCPError(f"连接 Colab MCP 失败: {exc}", code="UNAVAILABLE") from exc
        except TimeoutError as exc:
            raise ColabMCPError(f"Colab MCP 请求超时 (>{t_out:.0f}s)", code="DEADLINE_EXCEEDED") from exc

    def list_tools(self, *, timeout_sec: float = 15.0) -> List[Dict[str, Any]]:
        env = self._rpc("tools/list", {}, require_auth=False, timeout_sec=timeout_sec)
        res = env.get("result") if isinstance(env, dict) else {}
        tools = res.get("tools") if isinstance(res, dict) else []
        return list(tools) if isinstance(tools, list) else []

    def call_tool(
        self,
        name: str,
        arguments: Optional[Dict[str, Any]] = None,
        *,
        timeout_sec: Optional[float] = None,
    ) -> Any:
        env = self._rpc(
            "tools/call",
            {"name": name, "arguments": arguments or {}},
            require_auth=True,
            timeout_sec=timeout_sec,
        )
        return _extract_tool_payload(env)

    def get_subscription(self) -> Dict[str, Any]:
        res = self.call_tool("get_subscription", {})
        return res if isinstance(res, dict) else {"raw": res}

    def list_runtime_specs(self) -> List[Dict[str, Any]]:
        res = self.call_tool("list_runtime_specs", {})
        if isinstance(res, dict):
            specs = res.get("runtimeSpecs") or res.get("runtime_specs") or []
            return list(specs) if isinstance(specs, list) else []
        return []

    def list_runtimes(self) -> List[Dict[str, Any]]:
        res = self.call_tool("list_runtimes", {})
        if isinstance(res, dict):
            rts = res.get("runtimes") or []
            return list(rts) if isinstance(rts, list) else []
        return []

    def get_runtime(self, name: str) -> Dict[str, Any]:
        res = self.call_tool("get_runtime", {"name": name})
        return res if isinstance(res, dict) else {}

    def delete_runtime(self, name: str, *, allow_missing: bool = True) -> Dict[str, Any]:
        res = self.call_tool("delete_runtime", {"name": name, "allowMissing": bool(allow_missing)})
        return res if isinstance(res, dict) else {"ok": True}

    def create_runtime(
        self,
        runtime_spec: str,
        *,
        request_id: str = "",
        runtime_id: str = "",
        max_deadline_retries: int = 2,
        timeout_sec: float = 120.0,
    ) -> Dict[str, Any]:
        req_uuid = (request_id or "").strip() or str(uuid.uuid4())
        args: Dict[str, Any] = {
            "requestId": req_uuid,
            "runtime": {"runtimeSpec": runtime_spec},
        }
        if runtime_id:
            args["runtimeId"] = runtime_id

        last_exc: Optional[Exception] = None
        for attempt in range(max(1, int(max_deadline_retries) + 1)):
            try:
                res = self.call_tool("create_runtime", args, timeout_sec=timeout_sec)
                return res if isinstance(res, dict) else {}
            except ColabMCPError as exc:
                last_exc = exc
                if exc.code == "DEADLINE_EXCEEDED" and attempt < max_deadline_retries:
                    time.sleep(1.0)
                    continue
                raise
        if last_exc is not None:
            raise last_exc
        return {}

    def create_session(self, parent_runtime: str, *, session_id: str = "") -> Dict[str, Any]:
        args: Dict[str, Any] = {"parent": parent_runtime}
        if session_id:
            args["sessionId"] = session_id
        res = self.call_tool("create_session", args)
        return res if isinstance(res, dict) else {}

    def list_sessions(self, parent_runtime: str) -> List[Dict[str, Any]]:
        res = self.call_tool("list_sessions", {"parent": parent_runtime})
        if isinstance(res, dict):
            s = res.get("sessions") or []
            return list(s) if isinstance(s, list) else []
        return []

    def delete_session(self, name: str) -> Dict[str, Any]:
        res = self.call_tool("delete_session", {"name": name})
        return res if isinstance(res, dict) else {"ok": True}

    def execute_code(
        self,
        code: str,
        *,
        session: str = "",
        runtime: str = "",
        execution_id: str = "",
        max_reattach_retries: int = 3,
        timeout_sec: float = 610.0,
    ) -> Dict[str, Any]:
        if bool(session) == bool(runtime):
            raise ValueError("execute_code 必须且仅能指定 session 或 runtime 其中之一")
        exec_uuid = (execution_id or "").strip() or str(uuid.uuid4())
        args: Dict[str, Any] = {"code": code, "executionId": exec_uuid}
        if session:
            args["session"] = session
        else:
            args["runtime"] = runtime

        last_exc: Optional[Exception] = None
        for attempt in range(max(1, int(max_reattach_retries) + 1)):
            try:
                res = self.call_tool("execute_code", args, timeout_sec=timeout_sec)
                return res if isinstance(res, dict) else {"stdout": str(res or "")}
            except ColabMCPError as exc:
                last_exc = exc
                if session and exc.code in {"DEADLINE_EXCEEDED", "UNAVAILABLE"} and attempt < max_reattach_retries:
                    time.sleep(1.5)
                    continue
                raise
        if last_exc is not None:
            raise last_exc
        return {}

    def _runtime_base_and_token(self, connection_info: Dict[str, Any]) -> Tuple[str, str]:
        url = str(connection_info.get("url") or "").strip().rstrip("/")
        token = str(connection_info.get("token") or "").strip()
        if not url or not token:
            raise ColabMCPError("connectionInfo 缺少 url 或 token", code="INVALID_ARGUMENT")
        return url, token

    def _ensure_remote_dirs(self, opener: urllib.request.OpenerDirector, base_url: str, token: str, remote_rel: str) -> None:
        parts = [p for p in remote_rel.strip("/").split("/")[:-1] if p]
        cur = ""
        for part in parts:
            cur = f"{cur}/{part}" if cur else part
            req = urllib.request.Request(
                f"{base_url}/api/contents/{urllib.parse.quote(cur, safe='/')}",
                data=json.dumps({"type": "directory"}).encode("utf-8"),
                method="PUT",
                headers={
                    "X-Colab-Runtime-Proxy-Token": token,
                    "Content-Type": "application/json",
                },
            )
            try:
                with opener.open(req, timeout=30.0):
                    pass
            except urllib.error.HTTPError as exc:
                if exc.code not in (200, 201, 409):
                    raise

    def upload_file(
        self,
        connection_info: Dict[str, Any],
        local_path: Path,
        remote_path: str,
        *,
        chunk_bytes: int = DEFAULT_UPLOAD_CHUNK_BYTES,
    ) -> Dict[str, Any]:
        src = Path(local_path).resolve()
        if not src.is_file():
            raise FileNotFoundError(f"本地文件不存在: {src}")
        base_url, token = self._runtime_base_and_token(connection_info)
        rel = remote_path.strip().lstrip("/")
        opener = self._build_opener()
        target_url = f"{base_url}/api/contents/{urllib.parse.quote(rel, safe='/')}"
        total_size = src.stat().st_size
        c_size = max(1024 * 1024, min(40 * 1024 * 1024, int(chunk_bytes)))

        try:
            self._ensure_remote_dirs(opener, base_url, token, rel)
            if total_size <= c_size:
                payload = {
                    "type": "file",
                    "format": "base64",
                    "content": base64.b64encode(src.read_bytes()).decode("ascii"),
                }
                req = urllib.request.Request(
                    target_url,
                    data=json.dumps(payload).encode("utf-8"),
                    method="PUT",
                    headers={
                        "X-Colab-Runtime-Proxy-Token": token,
                        "Content-Type": "application/json",
                    },
                )
                with opener.open(req, timeout=180.0):
                    pass
                return {"ok": True, "remote_path": rel, "bytes": total_size, "chunks": 1}

            chunk_idx = 0
            sent = 0
            with open(src, "rb") as fh:
                while True:
                    buf = fh.read(c_size)
                    if not buf:
                        break
                    sent += len(buf)
                    is_last = sent >= total_size
                    chunk_idx += 1
                    chunk_num = -1 if is_last else chunk_idx
                    payload = {
                        "type": "file",
                        "format": "base64",
                        "content": base64.b64encode(buf).decode("ascii"),
                        "chunk": chunk_num,
                    }
                    req = urllib.request.Request(
                        target_url,
                        data=json.dumps(payload).encode("utf-8"),
                        method="PUT",
                        headers={
                            "X-Colab-Runtime-Proxy-Token": token,
                            "Content-Type": "application/json",
                        },
                    )
                    with opener.open(req, timeout=180.0):
                        pass
                    if is_last:
                        break
            return {"ok": True, "remote_path": rel, "bytes": total_size, "chunks": chunk_idx}
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="replace")
            except Exception:
                err_body = str(exc)
            raise ColabMCPError(
                f"上传文件失败 HTTP {exc.code}: {err_body[:400]}",
                code=_classify_mcp_error_code(err_body, http_status=exc.code),
                http_status=exc.code,
                details=err_body,
            ) from exc
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, TimeoutError):
                raise ColabMCPError(f"上传文件超时: {exc}", code="DEADLINE_EXCEEDED") from exc
            raise ColabMCPError(f"上传文件连接失败: {exc}", code="UNAVAILABLE") from exc
        except TimeoutError as exc:
            raise ColabMCPError(f"上传文件超时: {exc}", code="DEADLINE_EXCEEDED") from exc

    def download_file(
        self,
        connection_info: Dict[str, Any],
        remote_path: str,
        local_path: Path,
        *,
        timeout_sec: float = 240.0,
    ) -> Dict[str, Any]:
        base_url, token = self._runtime_base_and_token(connection_info)
        rel = remote_path.strip().lstrip("/")
        dst = Path(local_path).resolve()
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_suffix(dst.suffix + f".{uuid.uuid4().hex[:6]}.part")
        opener = self._build_opener()
        req = urllib.request.Request(
            f"{base_url}/files/{urllib.parse.quote(rel, safe='/')}",
            method="GET",
            headers={"X-Colab-Runtime-Proxy-Token": token},
        )
        total = 0
        try:
            with opener.open(req, timeout=timeout_sec) as resp, open(tmp, "wb") as out_fh:
                while True:
                    chunk = resp.read(1024 * 1024)
                    if not chunk:
                        break
                    out_fh.write(chunk)
                    total += len(chunk)
            os.replace(tmp, dst)
            return {"ok": True, "local_path": str(dst), "bytes": total}
        except urllib.error.HTTPError as exc:
            with contextlib.suppress(OSError):
                if tmp.exists():
                    tmp.unlink()
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="replace")
            except Exception:
                err_body = str(exc)
            raise ColabMCPError(
                f"下载文件失败 HTTP {exc.code}: {err_body[:400]}",
                code=_classify_mcp_error_code(err_body, http_status=exc.code),
                http_status=exc.code,
                details=err_body,
            ) from exc
        except urllib.error.URLError as exc:
            with contextlib.suppress(OSError):
                if tmp.exists():
                    tmp.unlink()
            if isinstance(exc.reason, TimeoutError):
                raise ColabMCPError(f"下载文件超时 (>{timeout_sec:.0f}s): {exc}", code="DEADLINE_EXCEEDED") from exc
            raise ColabMCPError(f"下载文件连接失败: {exc}", code="UNAVAILABLE") from exc
        except TimeoutError as exc:
            with contextlib.suppress(OSError):
                if tmp.exists():
                    tmp.unlink()
            raise ColabMCPError(f"下载文件超时 (>{timeout_sec:.0f}s)", code="DEADLINE_EXCEEDED") from exc
        except Exception:
            with contextlib.suppress(OSError):
                if tmp.exists():
                    tmp.unlink()
            raise
