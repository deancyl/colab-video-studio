"""Official Google Colab v1beta REST client with requestId idempotency and ErrorInfo parsing.

Supports:
- GET  v1beta/runtimespecs              -> preflight hardware eligibility
- GET  v1beta/subscription              -> subscription tier
- GET  v1beta/runtimes                  -> active runtimes list
- GET  v1beta/runtimes/{id}             -> single runtime & connectionInfo token refresh
- POST v1beta/runtimes?requestId=...    -> idempotent runtime creation (reuses requestId on DEADLINE_EXCEEDED)
- DELETE v1beta/runtimes/{id}?allowMissing=true
- GET  v1/operations/{id}:wait?timeout= -> long-running operation wait
"""

from __future__ import annotations

import json
import random
import re
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

import requests

API_ROOT = "https://colaboratory.googleapis.com/"
ERROR_INFO_TYPE = "type.googleapis.com/google.rpc.ErrorInfo"

RPC_CODE_NAMES: Dict[int, str] = {
    0: "OK",
    1: "CANCELLED",
    2: "UNKNOWN",
    3: "INVALID_ARGUMENT",
    4: "DEADLINE_EXCEEDED",
    5: "NOT_FOUND",
    6: "ALREADY_EXISTS",
    7: "PERMISSION_DENIED",
    8: "RESOURCE_EXHAUSTED",
    9: "FAILED_PRECONDITION",
    10: "ABORTED",
    13: "INTERNAL",
    14: "UNAVAILABLE",
    16: "UNAUTHENTICATED",
}

V1BETA_ERROR_HINTS: Dict[str, str] = {
    "SERVICE_DISABLED": "GCP 配额项目尚未启用 colaboratory.googleapis.com，可在 Cloud Console 启用或使用自动回退。",
    "ACCESS_TOKEN_SCOPE_INSUFFICIENT": "OAuth 令牌缺少 colaboratory 权限范围，请重新登录并勾选 Colab 权限。",
    "USER_PROJECT_DENIED": "X-Goog-User-Project 指定的 GCP 配额项目不可用或缺少 serviceusage.services.use 权限。",
    "NO_RUNTIMES": "该显卡规格在 Colab 后端暂时没货，请切换账号、换卡型或稍后重试。",
    "TOO_MANY_ACTIVE_RUNTIMES": "该账号活跃运行时槽位已满，请先释放闲置运行时。",
    "QUOTA_EXCEEDED_USAGE_TIME": "该账号使用时长额度已耗尽，请切换账号或等待冷却恢复。",
    "DENYLISTED": "该账号目前被 Colab 限制分配运行时，请勿继续高频重试。",
    "RESOURCE_EXHAUSTED": "触发 Colab 速率或配额限制，请切换账号或退避重试。",
    "FAILED_PRECONDITION": "当前无法满足运行时创建前提（容量不足、额度不足或槽位已满）。",
    "UNAUTHENTICATED": "登录凭据已失效，请重新执行账号登录。",
}

_TRANSIENT_HTTP = {500, 502, 503, 504}
_TRANSIENT_RPC = {"UNAVAILABLE", "INTERNAL", "ABORTED"}
_FRACTION_RE = re.compile(r"\.(\d{6})\d+")


def parse_rfc3339(value: Optional[str]) -> Optional[datetime]:
    """Parse RFC 3339 timestamps, truncating nanoseconds to microseconds."""
    if not value:
        return None
    cleaned = _FRACTION_RE.sub(r".\1", value).replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(cleaned)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def extract_error_info_from_body(body_text: Optional[str]) -> Optional[Dict[str, Any]]:
    """Best-effort extraction of google.rpc.ErrorInfo from any JSON error body."""
    if not body_text:
        return None
    start = body_text.find("{")
    if start < 0:
        return None
    try:
        payload = json.loads(body_text[start:])
    except ValueError:
        return None
    err_obj = payload.get("error") if isinstance(payload, dict) else None
    if not isinstance(err_obj, dict):
        return None
    out: Dict[str, Any] = {
        "code": err_obj.get("code"),
        "status": err_obj.get("status"),
        "message": err_obj.get("message") or "",
        "reason": None,
        "domain": None,
        "metadata": {},
    }
    for detail in err_obj.get("details") or []:
        if isinstance(detail, dict) and detail.get("@type") == ERROR_INFO_TYPE:
            out["reason"] = detail.get("reason")
            out["domain"] = detail.get("domain")
            out["metadata"] = detail.get("metadata") or {}
            break
    return out


@dataclass
class ColabV1BetaError(Exception):
    """Structured error returned by colaboratory.googleapis.com (HTTP or LRO Operation)."""

    http_status: Optional[int]
    code: Optional[int]
    status: Optional[str]
    message: str
    reason: Optional[str] = None
    domain: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    raw: Any = None

    def __post_init__(self) -> None:
        super().__init__(self.message)

    @property
    def hint(self) -> Optional[str]:
        for key in (self.reason, self.status):
            if key and key in V1BETA_ERROR_HINTS:
                return V1BETA_ERROR_HINTS[key]
        return None

    def to_details(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "http_status": self.http_status,
            "rpc_code": self.code,
            "rpc_status": self.status,
            "reason": self.reason,
            "domain": self.domain,
        }
        if self.metadata:
            payload["metadata"] = self.metadata
        if self.hint:
            payload["hint"] = self.hint
        return {k: v for k, v in payload.items() if v is not None}

    def __str__(self) -> str:
        parts = [self.status or str(self.code or self.http_status or "ERROR")]
        if self.reason:
            parts.append(f"[{self.reason}]")
        if self.message:
            parts.append(self.message)
        text = " ".join(parts)
        if self.hint:
            text += f" ({self.hint})"
        return text

    @classmethod
    def from_status(cls, status_dict: Dict[str, Any], *, http_status: Optional[int] = None) -> "ColabV1BetaError":
        code = status_dict.get("code")
        status_name = status_dict.get("status")
        if status_name is None and isinstance(code, int) and http_status is None:
            status_name = RPC_CODE_NAMES.get(code)
        reason = domain = None
        metadata: Dict[str, Any] = {}
        for detail in status_dict.get("details") or []:
            if isinstance(detail, dict) and detail.get("@type") == ERROR_INFO_TYPE:
                reason = detail.get("reason")
                domain = detail.get("domain")
                metadata = detail.get("metadata") or {}
                break
        return cls(
            http_status=http_status,
            code=code if isinstance(code, int) else None,
            status=str(status_name) if status_name else None,
            message=str(status_dict.get("message") or ""),
            reason=str(reason) if reason else None,
            domain=str(domain) if domain else None,
            metadata=metadata if isinstance(metadata, dict) else {},
            raw=status_dict,
        )


@dataclass(frozen=True)
class V1BetaSpecKey:
    variant: str
    accelerator: str
    shape: str = "SHAPE_STANDARD"

    @classmethod
    def from_json(cls, data: Dict[str, Any]) -> "V1BetaSpecKey":
        return cls(
            variant=str(data.get("variant") or "VARIANT_UNSPECIFIED"),
            accelerator=str(data.get("accelerator") or "NONE"),
            shape=str(data.get("shape") or "SHAPE_STANDARD"),
        )

    @classmethod
    def from_colab_bridge(cls, hw_label: str, *, high_mem: bool = False) -> "V1BetaSpecKey":
        hw = (hw_label or "CPU").strip().upper()
        shape = "SHAPE_HIGHMEM" if high_mem else "SHAPE_STANDARD"
        if hw in ("", "CPU", "NONE", "NULL"):
            return cls(variant="VARIANT_CPU", accelerator="NONE", shape=shape)
        if hw in ("V5E1", "V6E1", "V2-8"):
            return cls(variant="VARIANT_TPU", accelerator=hw, shape=shape)
        return cls(variant="VARIANT_GPU", accelerator=hw, shape=shape)

    def to_json(self) -> Dict[str, str]:
        return {"variant": self.variant, "accelerator": self.accelerator, "shape": self.shape}


@dataclass(frozen=True)
class V1BetaRuntimeSpec:
    key: V1BetaSpecKey
    eligible: bool

    @classmethod
    def from_json(cls, data: Dict[str, Any]) -> "V1BetaRuntimeSpec":
        return cls(
            key=V1BetaSpecKey.from_json(data.get("key") or {}),
            eligible=bool(data.get("eligible")),
        )


@dataclass
class V1BetaRuntime:
    name: str
    spec: Optional[V1BetaSpecKey]
    version: Optional[str]
    url: str
    token: str
    expire_time: Optional[datetime]

    @property
    def id(self) -> str:
        return self.name.split("/", 1)[-1] if self.name else ""

    @property
    def endpoint(self) -> str:
        return self.id

    @property
    def accelerator(self) -> str:
        return self.spec.accelerator if self.spec else "NONE"

    @property
    def variant(self) -> str:
        if not self.spec:
            return "DEFAULT"
        return self.spec.variant.replace("VARIANT_", "")

    @property
    def machine_shape(self) -> str:
        if self.spec and self.spec.shape == "SHAPE_HIGHMEM":
            return "High-RAM"
        return "Standard"

    @classmethod
    def from_json(cls, data: Dict[str, Any]) -> "V1BetaRuntime":
        spec_raw = data.get("runtimeSpec")
        conn = data.get("connectionInfo") if isinstance(data.get("connectionInfo"), dict) else {}
        return cls(
            name=str(data.get("name") or ""),
            spec=V1BetaSpecKey.from_json(spec_raw) if isinstance(spec_raw, dict) else None,
            version=data.get("version"),
            url=str(conn.get("url") or ""),
            token=str(conn.get("token") or ""),
            expire_time=parse_rfc3339(conn.get("expireTime")),
        )


def _runtime_name(name: str) -> str:
    return name if name.startswith("runtimes/") else f"runtimes/{name}"


class ColabV1BetaClient:
    """Official colaboratory.googleapis.com v1beta client backed by AuthorizedSession."""

    def __init__(
        self,
        session: Any,
        *,
        quota_project: Optional[str] = None,
        root: str = API_ROOT,
        max_retries: int = 2,
        sleep: Callable[[float], None] = time.sleep,
        timeout: float = 90.0,
    ) -> None:
        self._session = session
        self._quota_project = (quota_project or "").strip() or None
        self._root = root if root.endswith("/") else root + "/"
        self._max_retries = max(0, int(max_retries))
        self._sleep = sleep
        self._timeout = float(timeout)

    def _headers(self) -> Dict[str, str]:
        hdrs = {"Accept": "application/json"}
        if self._quota_project:
            hdrs["X-Goog-User-Project"] = self._quota_project
        return hdrs

    @staticmethod
    def _parse_error(resp: Any) -> ColabV1BetaError:
        body = None
        try:
            body = resp.json()
        except Exception:
            body = None
        if isinstance(body, dict) and isinstance(body.get("error"), dict):
            return ColabV1BetaError.from_status(body["error"], http_status=resp.status_code)
        text = str(getattr(resp, "text", "") or "")[:500]
        reason = str(getattr(resp, "reason", "") or "")
        return ColabV1BetaError(resp.status_code, None, None, text or reason or f"HTTP {resp.status_code}")

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_body: Any = None,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        url = self._root + path
        attempt = 0
        while True:
            kwargs: Dict[str, Any] = {
                "params": params,
                "headers": self._headers(),
                "timeout": timeout if timeout is not None else self._timeout,
            }
            if json_body is not None:
                kwargs["json"] = json_body
            try:
                resp = self._session.request(method, url, **kwargs)
            except requests.exceptions.RequestException as exc:
                if attempt >= self._max_retries:
                    raise ColabV1BetaError(None, None, "UNAVAILABLE", f"Network error: {exc}") from exc
                self._sleep(min(15.0, 2**attempt) + random.uniform(0.0, 0.5))
                attempt += 1
                continue

            if resp.status_code < 400:
                if not getattr(resp, "content", None):
                    return {}
                data = resp.json()
                return data if isinstance(data, dict) else {}

            err = self._parse_error(resp)
            # Only retry genuine transient server errors here; never mask DEADLINE_EXCEEDED or quota/stockout
            is_transient = (
                err.status != "DEADLINE_EXCEEDED"
                and err.reason not in ("NO_RUNTIMES", "QUOTA_EXCEEDED_USAGE_TIME", "TOO_MANY_ACTIVE_RUNTIMES", "DENYLISTED")
                and (resp.status_code in _TRANSIENT_HTTP or err.status in _TRANSIENT_RPC)
            )
            if attempt < self._max_retries and is_transient:
                self._sleep(min(15.0, 2**attempt) + random.uniform(0.0, 0.5))
                attempt += 1
                continue
            raise err

    def get_subscription(self) -> str:
        return str(self._request("GET", "v1beta/subscription").get("tier") or "SUBSCRIPTION_TIER_UNSPECIFIED")

    def list_specs(self) -> List[V1BetaRuntimeSpec]:
        data = self._request("GET", "v1beta/runtimespecs")
        return [V1BetaRuntimeSpec.from_json(item) for item in (data.get("runtimeSpecs") or [])]

    def list_runtimes(self) -> List[V1BetaRuntime]:
        data = self._request("GET", "v1beta/runtimes")
        return [V1BetaRuntime.from_json(item) for item in (data.get("runtimes") or [])]

    def get_runtime(self, name: str) -> V1BetaRuntime:
        return V1BetaRuntime.from_json(self._request("GET", f"v1beta/{_runtime_name(name)}"))

    def delete_runtime(self, name: str, *, allow_missing: bool = True) -> None:
        self._request(
            "DELETE",
            f"v1beta/{_runtime_name(name)}",
            params={"allowMissing": "true" if allow_missing else "false"},
        )

    def wait_operation(self, name: str, *, timeout_s: float = 150.0, poll_s: int = 30) -> Dict[str, Any]:
        deadline = time.monotonic() + max(5.0, float(timeout_s))
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ColabV1BetaError(None, 4, "DEADLINE_EXCEEDED", f"Waiting for {name} timed out ({timeout_s:.0f}s)")
            wait_sec = max(1, min(int(poll_s), int(remaining)))
            op = self._request(
                "GET",
                f"v1/{name}:wait",
                params={"timeout": f"{wait_sec}s"},
                timeout=wait_sec + 20.0,
            )
            if op.get("done"):
                return op

    def create_runtime(
        self,
        spec: V1BetaSpecKey,
        *,
        runtime_id: Optional[str] = None,
        request_id: Optional[str] = None,
        timeout_s: float = 150.0,
    ) -> V1BetaRuntime:
        """Create a runtime idempotently, reusing the same requestId on DEADLINE_EXCEEDED."""
        req_id = request_id or str(uuid.uuid4())
        params: Dict[str, Any] = {"requestId": req_id}
        if runtime_id:
            params["runtimeId"] = runtime_id
        body: Dict[str, Any] = {"runtimeSpec": spec.to_json()}

        deadline = time.monotonic() + max(10.0, float(timeout_s))
        while True:
            try:
                op = self._request("POST", "v1beta/runtimes", params=params, json_body=body, timeout=120.0)
                break
            except ColabV1BetaError as err:
                if err.status == "INVALID_ARGUMENT" and "runtimeId" in params:
                    params = {"requestId": req_id}
                    continue
                if err.status == "DEADLINE_EXCEEDED" and time.monotonic() < deadline:
                    self._sleep(min(2.0, max(0.2, deadline - time.monotonic())))
                    continue
                raise

        if not op.get("done"):
            op_name = str(op.get("name") or "")
            if not op_name:
                raise ColabV1BetaError(None, None, "INTERNAL", f"Incomplete operation without name: {op}")
            op = self.wait_operation(op_name, timeout_s=max(5.0, deadline - time.monotonic()))

        if isinstance(op.get("error"), dict):
            raise ColabV1BetaError.from_status(op["error"])

        runtime = V1BetaRuntime.from_json(op.get("response") or {})
        if not runtime.url and runtime.name:
            runtime = self.get_runtime(runtime.name)
        return runtime
