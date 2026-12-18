"""Domain models and typed exceptions for colab-bridge."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


def parse_iso_datetime(value: Optional[str]) -> Optional[datetime]:
    """Parse an ISO-8601 datetime string safely; return None if invalid."""
    if not value or not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


class ColabBridgeError(Exception):
    """Base structured exception carrying an error code and optional details."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "COLAB_BRIDGE_ERROR",
        details: Optional[Dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.details = details or {}

    def to_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {"code": self.code, "message": self.message}
        if self.details:
            payload["details"] = self.details
        return payload


class AccountAuthError(ColabBridgeError):
    def __init__(self, message: str, *, account: Optional[str] = None, code: str = "NEED_AUTH", details: Optional[Dict[str, Any]] = None) -> None:
        merged = dict(details or {})
        if account:
            merged["account"] = account
        super().__init__(message, code=code, details=merged)


class AccountNotFoundError(ColabBridgeError):
    def __init__(self, account: str) -> None:
        super().__init__(
            f"Account '{account}' is not registered.",
            code="ACCOUNT_NOT_FOUND",
            details={"account": account},
        )


class SessionNotFoundError(ColabBridgeError):
    def __init__(self, message: str, *, account: Optional[str] = None, session_name: Optional[str] = None) -> None:
        details: Dict[str, Any] = {}
        if account:
            details["account"] = account
        if session_name:
            details["session_name"] = session_name
        super().__init__(message, code="SESSION_NOT_FOUND", details=details)


class NoEligibleAccountError(ColabBridgeError):
    def __init__(self, message: str, *, reasons: Optional[Dict[str, str]] = None) -> None:
        super().__init__(
            message,
            code="NO_ELIGIBLE_ACCOUNT",
            details={"reasons": reasons or {}},
        )


class CorruptedStateError(ColabBridgeError):
    def __init__(self, path: str, backup_path: str, reason: str) -> None:
        super().__init__(
            f"Corrupted JSON file '{path}' backed up to '{backup_path}': {reason}",
            code="CORRUPTED_STATE",
            details={"path": path, "backup_path": backup_path},
        )


@dataclass
class CooldownConfig:
    quota: int = 1800
    too_many_assignments: int = 300
    rate_limit: int = 600

    @classmethod
    def from_dict(cls, data: Any) -> "CooldownConfig":
        if not isinstance(data, dict):
            return cls()
        return cls(
            quota=int(data.get("quota", 1800) or 1800),
            too_many_assignments=int(data.get("too_many_assignments", 300) or 300),
            rate_limit=int(data.get("rate_limit", 600) or 600),
        )


@dataclass
class BridgeConfig:
    routing_policy: str = "cost_aware"
    default_timeout_sec: int = 120
    max_concurrency: int = 4
    cooldown_seconds: CooldownConfig = field(default_factory=CooldownConfig)
    token_refresh_margin_sec: int = 300
    save_images_by_default: bool = True
    custom_oauth_config_path: str = ""
    pro_low_ccu_threshold: float = 15.0
    pro_idle_ttl_sec: int = 900
    watchdog_interval_sec: int = 60
    heavy_gpu_block_on_low_ccu: bool = True
    api_backend: str = "auto"  # "auto" | "v1beta" | "legacy"
    v1beta_quota_projects: Dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: Any) -> "BridgeConfig":
        if not isinstance(data, dict):
            return cls()
        raw_backend = str(data.get("api_backend") or "auto").strip().lower()
        api_backend = raw_backend if raw_backend in ("auto", "v1beta", "legacy") else "auto"
        raw_qp = data.get("v1beta_quota_projects")
        qp_map = (
            {str(k).strip().lower(): str(v).strip() for k, v in raw_qp.items() if str(k).strip() and str(v).strip()}
            if isinstance(raw_qp, dict)
            else {}
        )
        return cls(
            routing_policy=str(data.get("routing_policy") or "cost_aware"),
            default_timeout_sec=max(10, int(data.get("default_timeout_sec", 120) or 120)),
            max_concurrency=max(1, min(16, int(data.get("max_concurrency", 4) or 4))),
            cooldown_seconds=CooldownConfig.from_dict(data.get("cooldown_seconds")),
            token_refresh_margin_sec=max(30, int(data.get("token_refresh_margin_sec", 300) or 300)),
            save_images_by_default=bool(data.get("save_images_by_default", True)),
            custom_oauth_config_path=str(data.get("custom_oauth_config_path") or ""),
            pro_low_ccu_threshold=max(0.0, float(data.get("pro_low_ccu_threshold", 15.0) if data.get("pro_low_ccu_threshold") is not None else 15.0)),
            pro_idle_ttl_sec=max(0, int(data.get("pro_idle_ttl_sec", 900) if data.get("pro_idle_ttl_sec") is not None else 900)),
            watchdog_interval_sec=max(10, int(data.get("watchdog_interval_sec", 60) or 60)),
            heavy_gpu_block_on_low_ccu=bool(data.get("heavy_gpu_block_on_low_ccu", True)),
            api_backend=api_backend,
            v1beta_quota_projects=qp_map,
        )

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class AccountRecord:
    account: str
    email: str = ""
    display_name: str = ""
    label: str = ""
    tier: str = "unknown"  # "pro" | "free" | "unknown"
    tier_override: Optional[str] = None
    ccu_balance: Optional[float] = None
    consumption_rate_hourly: Optional[float] = None
    assignments_count: int = 0
    created_at: str = field(default_factory=utc_now_iso)
    last_used_at: Optional[str] = None
    last_usage_checked_at: Optional[str] = None
    cooldowns: Dict[str, str] = field(default_factory=dict)

    @property
    def effective_tier(self) -> str:
        if self.tier_override in ("pro", "free"):
            return self.tier_override
        return self.tier if self.tier in ("pro", "free", "unknown") else "unknown"

    @classmethod
    def from_dict(cls, data: Any) -> "AccountRecord":
        if not isinstance(data, dict):
            raise ValueError("AccountRecord requires a dict")
        cooldowns_raw = data.get("cooldowns")
        cooldowns = (
            {str(k): str(v) for k, v in cooldowns_raw.items() if isinstance(v, str)}
            if isinstance(cooldowns_raw, dict)
            else {}
        )
        return cls(
            account=str(data.get("account") or ""),
            email=str(data.get("email") or ""),
            display_name=str(data.get("display_name") or ""),
            label=str(data.get("label") or ""),
            tier=str(data.get("tier") or "unknown"),
            tier_override=data.get("tier_override") if data.get("tier_override") in ("pro", "free") else None,
            ccu_balance=float(data["ccu_balance"]) if data.get("ccu_balance") is not None else None,
            consumption_rate_hourly=(
                float(data["consumption_rate_hourly"])
                if data.get("consumption_rate_hourly") is not None
                else None
            ),
            assignments_count=int(data.get("assignments_count") or 0),
            created_at=str(data.get("created_at") or utc_now_iso()),
            last_used_at=data.get("last_used_at"),
            last_usage_checked_at=data.get("last_usage_checked_at"),
            cooldowns=cooldowns,
        )

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class SessionRecord:
    account: str
    session_name: str
    endpoint: str
    notebook_hash: str
    url: str
    token: str
    token_expires_at: Optional[str] = None
    accelerator: str = "NONE"
    variant: str = "DEFAULT"
    machine_shape: str = "Standard"
    kernel_id: Optional[str] = None
    session_id: Optional[str] = None
    created_at: str = field(default_factory=utc_now_iso)
    last_used_at: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Any) -> "SessionRecord":
        if not isinstance(data, dict):
            raise ValueError("SessionRecord requires a dict")
        return cls(
            account=str(data.get("account") or ""),
            session_name=str(data.get("session_name") or ""),
            endpoint=str(data.get("endpoint") or ""),
            notebook_hash=str(data.get("notebook_hash") or ""),
            url=str(data.get("url") or ""),
            token=str(data.get("token") or ""),
            token_expires_at=data.get("token_expires_at"),
            accelerator=str(data.get("accelerator") or "NONE"),
            variant=str(data.get("variant") or "DEFAULT"),
            machine_shape=str(data.get("machine_shape") or "Standard"),
            kernel_id=data.get("kernel_id"),
            session_id=data.get("session_id"),
            created_at=str(data.get("created_at") or utc_now_iso()),
            last_used_at=data.get("last_used_at"),
        )

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class PendingAssignRecord:
    account: str
    session_name: str
    notebook_hash: str
    accelerator: str = "NONE"
    variant: str = "DEFAULT"
    machine_shape: str = "Standard"
    created_at: str = field(default_factory=utc_now_iso)
    request_id: Optional[str] = None
    runtime_id: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Any) -> "PendingAssignRecord":
        if not isinstance(data, dict):
            raise ValueError("PendingAssignRecord requires a dict")
        return cls(
            account=str(data.get("account") or ""),
            session_name=str(data.get("session_name") or ""),
            notebook_hash=str(data.get("notebook_hash") or ""),
            accelerator=str(data.get("accelerator") or "NONE"),
            variant=str(data.get("variant") or "DEFAULT"),
            machine_shape=str(data.get("machine_shape") or "Standard"),
            created_at=str(data.get("created_at") or utc_now_iso()),
            request_id=data.get("request_id"),
            runtime_id=data.get("runtime_id"),
        )

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class PendingAuthRecord:
    flow_id: str
    account_hint: Optional[str] = None
    label: Optional[str] = None
    auth_url: str = ""
    state: str = ""
    code_verifier: Optional[str] = None
    created_at: str = field(default_factory=utc_now_iso)
    expires_at: str = ""

    @classmethod
    def from_dict(cls, data: Any) -> "PendingAuthRecord":
        if not isinstance(data, dict):
            raise ValueError("PendingAuthRecord requires a dict")
        return cls(
            flow_id=str(data.get("flow_id") or ""),
            account_hint=data.get("account_hint"),
            label=data.get("label"),
            auth_url=str(data.get("auth_url") or ""),
            state=str(data.get("state") or ""),
            code_verifier=data.get("code_verifier"),
            created_at=str(data.get("created_at") or utc_now_iso()),
            expires_at=str(data.get("expires_at") or ""),
        )

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class ExecutionResult:
    ok: bool
    account: str
    session_name: str
    endpoint: str
    hardware: str
    stdout: str = ""
    stderr: str = ""
    result_text: str = ""
    error: Optional[Dict[str, Any]] = None
    saved_images: List[str] = field(default_factory=list)
    duration_sec: float = 0.0
    failover_history: List[Dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
