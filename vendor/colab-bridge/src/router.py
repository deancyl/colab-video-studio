"""Smart multi-account routing, hardware mapping, cooldowns, and failover classification."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Dict, Iterable, List, Optional, Set, Tuple

from colab_cli.client import (
    Accelerator,
    ColabRequestError,
    Shape,
    TooManyAssignmentsError,
    Variant,
    resolve_assign_shape,
)
from colab_cli.utils import get_status_code

try:
    from .colab_v1beta import ColabV1BetaError, extract_error_info_from_body
    from .models import (
        AccountAuthError,
        AccountNotFoundError,
        AccountRecord,
        ColabBridgeError,
        CooldownConfig,
        NoEligibleAccountError,
        parse_iso_datetime,
    )
except (ImportError, ValueError):
    from colab_v1beta import ColabV1BetaError, extract_error_info_from_body
    from models import (
        AccountAuthError,
        AccountNotFoundError,
        AccountRecord,
        ColabBridgeError,
        CooldownConfig,
        NoEligibleAccountError,
        parse_iso_datetime,
    )


GPU_MAP: Dict[str, Accelerator] = {
    "T4": Accelerator.T4,
    "L4": Accelerator.L4,
    "G4": Accelerator.G4,
    "A100": Accelerator.A100,
    "H100": Accelerator.H100,
}

TPU_MAP: Dict[str, Accelerator] = {
    "V5E1": Accelerator.V5E1,
    "V6E1": Accelerator.V6E1,
}

HEAVY_PRO_BUCKETS: Set[str] = {"L4", "G4", "A100", "H100", "V5E1", "V6E1"}
HIGH_COST_GPUS: Set[str] = {"G4", "A100", "H100"}
# Single-shape accelerators: Colab ignores --high-mem on L4/TPUs and rejects it on G4/H100.
SINGLE_SHAPE_ACCELERATORS: Set[Accelerator] = {
    Accelerator.L4,
    Accelerator.G4,
    Accelerator.H100,
    Accelerator.V5E1,
    Accelerator.V6E1,
}


def normalize_hardware(
    gpu: Optional[str] = None,
    tpu: Optional[str] = None,
    *,
    high_mem: bool = False,
) -> Tuple[str, Variant, Accelerator, Optional[Shape]]:
    """Validate and map user gpu/tpu/high_mem options to Colab enums."""
    gpu_clean = (gpu or "").strip().upper()
    tpu_clean = (tpu or "").strip().upper()
    if gpu_clean in {"NONE", "CPU", "NULL"}:
        gpu_clean = ""
    if tpu_clean in {"NONE", "CPU", "NULL"}:
        tpu_clean = ""

    if gpu_clean and tpu_clean:
        raise ColabBridgeError(
            "Cannot request both GPU and TPU on the same runtime.",
            code="INVALID_HARDWARE_REQUEST",
        )

    if tpu_clean:
        acc = TPU_MAP.get(tpu_clean)
        if acc is None:
            raise ColabBridgeError(
                f"Unsupported TPU '{tpu}'. Supported: {', '.join(TPU_MAP)}.",
                code="INVALID_HARDWARE_REQUEST",
            )
        variant = Variant.TPU
    elif gpu_clean:
        acc = GPU_MAP.get(gpu_clean)
        if acc is None:
            raise ColabBridgeError(
                f"Unsupported GPU '{gpu}'. Supported: {', '.join(GPU_MAP)}.",
                code="INVALID_HARDWARE_REQUEST",
            )
        variant = Variant.GPU
    else:
        acc = Accelerator.NONE
        variant = Variant.DEFAULT

    # L4/G4/H100/TPUs have a single machine shape; sending Shape.HIGH_RAM fails on G4/H100.
    effective_high_mem = False if acc in SINGLE_SHAPE_ACCELERATORS else bool(high_mem)
    shape = resolve_assign_shape(acc, high_mem=effective_high_mem)
    label = "CPU" if acc == Accelerator.NONE else acc.value
    return label, variant, acc, shape


def hardware_bucket_for_accelerator(accelerator: str) -> str:
    acc = (accelerator or "NONE").upper()
    if acc in ("NONE", "CPU", ""):
        return "CPU"
    if acc in GPU_MAP:
        return acc
    if acc in TPU_MAP:
        return acc
    return acc


def active_cooldown_for_account(
    record: AccountRecord,
    bucket: str,
    now: Optional[datetime] = None,
) -> Optional[Tuple[str, datetime]]:
    """Return (matching_bucket, expiry_dt) if the account is currently in cooldown."""
    now = now or datetime.now(timezone.utc)
    candidates = ("ALL", bucket)
    if bucket in GPU_MAP:
        candidates = ("ALL", "GPU", bucket)
    elif bucket in TPU_MAP:
        candidates = ("ALL", "TPU", bucket)

    for key in candidates:
        raw_exp = record.cooldowns.get(key)
        exp = parse_iso_datetime(raw_exp)
        if exp is not None and exp > now:
            return key, exp
    return None


def _classify_error_info(
    reason: Optional[str],
    rpc_status: Optional[str],
    *,
    hardware_bucket: str,
) -> Optional[Tuple[str, str]]:
    r = (reason or "").strip().upper()
    s = (rpc_status or "").strip().upper()
    if r in ("SERVICE_DISABLED", "USER_PROJECT_DENIED"):
        return None
    if r == "NO_RUNTIMES":
        return ("rate_limit", hardware_bucket)
    if r == "QUOTA_EXCEEDED_USAGE_TIME":
        return ("quota", hardware_bucket)
    if r == "TOO_MANY_ACTIVE_RUNTIMES":
        return ("too_many_assignments", "ALL")
    if r in ("DENYLISTED", "ACCESS_TOKEN_SCOPE_INSUFFICIENT"):
        return ("auth", "ALL")
    if s == "RESOURCE_EXHAUSTED":
        return ("quota", hardware_bucket)
    if s in ("UNAVAILABLE", "DEADLINE_EXCEEDED", "ABORTED"):
        return ("rate_limit", hardware_bucket)
    if s == "UNAUTHENTICATED":
        return ("auth", "ALL")
    return None


def classify_error_for_failover(
    exc: Exception,
    *,
    hardware_bucket: str,
) -> Optional[Tuple[str, str]]:
    """Classify runtime/assign failures into (cooldown_kind, bucket) if failover applies."""
    if isinstance(exc, TooManyAssignmentsError):
        return ("too_many_assignments", "ALL")

    if isinstance(exc, AccountAuthError):
        return ("auth", "ALL")

    if isinstance(exc, ColabV1BetaError):
        return _classify_error_info(exc.reason, exc.status, hardware_bucket=hardware_bucket)

    if isinstance(exc, ColabRequestError):
        err_info = extract_error_info_from_body(exc.response_body)
        if err_info:
            classified = _classify_error_info(
                err_info.get("reason"),
                err_info.get("status"),
                hardware_bucket=hardware_bucket,
            )
            if classified is not None:
                return classified
        status = get_status_code(exc)
        body = (exc.response_body or str(exc) or "").lower()
        if status == 412 or "too many" in body:
            return ("too_many_assignments", "ALL")
        if status == 401 or any(
            kw in body for kw in ("invalid_grant", "re-authenticate", "unauthorized")
        ):
            return ("auth", "ALL")
        if status == 403 or "forbidden" in body:
            return ("forbidden_transient", hardware_bucket)
        if status == 429 or any(
            kw in body
            for kw in (
                "quota",
                "usage limit",
                "cannot connect to gpu backend",
                "resource exhausted",
                "rate limit",
                "insufficient",
            )
        ):
            return ("quota", hardware_bucket)
        if status in (502, 503, 504):
            return ("rate_limit", hardware_bucket)

    msg = str(exc).lower()
    if "quota" in msg or "usage limit" in msg or "cannot connect to gpu backend" in msg:
        return ("quota", hardware_bucket)

    return None


def compute_cooldown_expiry(
    kind: str,
    cooldown_cfg: CooldownConfig,
    now: Optional[datetime] = None,
) -> str:
    now = now or datetime.now(timezone.utc)
    mapping = {
        "quota": cooldown_cfg.quota,
        "too_many_assignments": cooldown_cfg.too_many_assignments,
        "rate_limit": cooldown_cfg.rate_limit,
        "forbidden_transient": min(180, cooldown_cfg.rate_limit),
        "auth": cooldown_cfg.rate_limit,
    }
    seconds = max(30, int(mapping.get(kind, cooldown_cfg.quota)))
    return (now + timedelta(seconds=seconds)).isoformat()


class AccountRouter:
    """Routes single and multi-account workloads across authenticated Colab accounts."""

    def select_candidates(
        self,
        accounts: List[AccountRecord],
        *,
        explicit_account: Optional[str] = None,
        default_account: Optional[str] = None,
        hardware_bucket: str = "CPU",
        high_mem: bool = False,
        busy_accounts: Optional[Set[str]] = None,
        policy: str = "cost_aware",
        pro_low_ccu_threshold: float = 15.0,
        exclude_accounts: Optional[Iterable[str]] = None,
        now: Optional[datetime] = None,
    ) -> List[AccountRecord]:
        now = now or datetime.now(timezone.utc)
        busy = busy_accounts or set()
        excluded = set(exclude_accounts or ())
        by_name = {a.account: a for a in accounts}

        if explicit_account:
            acc = by_name.get(explicit_account)
            if acc is None:
                raise AccountNotFoundError(explicit_account)
            return [acc]

        if not accounts:
            raise NoEligibleAccountError(
                "No Colab accounts are authenticated yet. Call colab_login_start first.",
                reasons={},
            )

        eligible: List[AccountRecord] = []
        reasons: Dict[str, str] = {}

        for acc in accounts:
            if acc.account in excluded:
                reasons[acc.account] = "already tried / excluded"
                continue
            cd = active_cooldown_for_account(acc, hardware_bucket, now=now)
            if cd is not None:
                bucket_key, exp = cd
                reasons[acc.account] = f"cooldown({bucket_key}) until {exp.isoformat()}"
                continue
            eligible.append(acc)

        if not eligible:
            raise NoEligibleAccountError(
                f"No eligible Colab accounts available for hardware '{hardware_bucket}'.",
                reasons=reasons,
            )

        needs_pro = bool(high_mem or hardware_bucket.upper() in HEAVY_PRO_BUCKETS)

        def sort_key(acc: AccountRecord):
            is_busy = 1 if acc.account in busy else 0
            tier = acc.effective_tier
            ccu_val = acc.ccu_balance if acc.ccu_balance is not None else -1.0
            is_low_pro = bool(
                tier == "pro"
                and acc.ccu_balance is not None
                and acc.ccu_balance < pro_low_ccu_threshold
            )
            if policy == "cost_aware":
                if needs_pro:
                    tier_rank = 0 if (tier == "pro" and not is_low_pro) else (1 if tier == "pro" else (2 if tier == "unknown" else 3))
                else:
                    tier_rank = 0 if tier == "free" else (1 if tier == "unknown" else (2 if not is_low_pro else 3))
            elif policy == "pro_first":
                tier_rank = 0 if tier == "pro" else (1 if tier == "unknown" else 2)
            else:
                tier_rank = 0
            ccu = -ccu_val
            assignments = acc.assignments_count
            is_not_default = 0 if (default_account and acc.account == default_account) else 1
            last_used = acc.last_used_at or ""
            return (is_busy, tier_rank, ccu, assignments, is_not_default, last_used, acc.account)

        eligible.sort(key=sort_key)
        return eligible

    def select_distinct_accounts_for_multi(
        self,
        accounts: List[AccountRecord],
        count: int,
        *,
        default_account: Optional[str] = None,
        hardware_bucket: str = "CPU",
        high_mem: bool = False,
        busy_accounts: Optional[Set[str]] = None,
        policy: str = "cost_aware",
        pro_low_ccu_threshold: float = 15.0,
        now: Optional[datetime] = None,
    ) -> List[AccountRecord]:
        ordered = self.select_candidates(
            accounts,
            explicit_account=None,
            default_account=default_account,
            hardware_bucket=hardware_bucket,
            high_mem=high_mem,
            busy_accounts=busy_accounts,
            policy=policy,
            pro_low_ccu_threshold=pro_low_ccu_threshold,
            now=now,
        )
        return ordered[: max(1, count)]
