"""Atomic persistence, isolated token storage, safe paths, and secret-redacting logs."""

from __future__ import annotations

import contextlib
import json
import logging
import os
import re
import shutil
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from filelock import FileLock

try:
    from .models import (
        AccountRecord,
        BridgeConfig,
        ColabBridgeError,
        CorruptedStateError,
        PendingAssignRecord,
        PendingAuthRecord,
        SessionRecord,
        parse_iso_datetime,
        utc_now_iso,
    )
except (ImportError, ValueError):
    from models import (
        AccountRecord,
        BridgeConfig,
        ColabBridgeError,
        CorruptedStateError,
        PendingAssignRecord,
        PendingAuthRecord,
        SessionRecord,
        parse_iso_datetime,
        utc_now_iso,
    )


ACCOUNT_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
RESERVED_WINDOWS_DEVICES = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)
INVALID_FILENAME_CHARS_RE = re.compile(r'[<>:"/\\|?*\x00-\x1f]')

_SECRET_FIELD_PATTERN = r"(?:[\w-]*token|code|code_verifier|client_secret)"
_SECRET_RE = re.compile(
    rf"""
    (\b(?:authorization|cookie|set-cookie|x-colab-runtime-proxy-token
        |x-goog-colab-token)(?:['"]?\s*:|['"]\s*,)\s*(?:b?['"])?
        (?:(?:bearer|basic)\s+)?)[^'"\r\n]+
    |((?<![\w-])b?\\?['"]{_SECRET_FIELD_PATTERN}\\?['"]\s*:\s*b?\\?['"])
        (?:[^'"\\]|\\[^'"])++
    |((?:(?<![\w-])|(?<=%[0-9a-f]{{2}})|(?<=%25[0-9a-f]{{2}})
        |(?<=\\u[0-9a-f]{{4}}))
        {_SECRET_FIELD_PATTERN}(?:=|%(?:25)?3D|\\u003d))
        (?:[^&\s'"#%]|%(?!(?:25)?26)[0-9a-f]{{2}})++
    |(\b(?:bearer|basic)\s+)[\w.~+/=-]{{8,}}
    """,
    re.IGNORECASE | re.VERBOSE,
)

logger = logging.getLogger(__name__)


class RedactingFormatter(logging.Formatter):
    """Mask bearer tokens, proxy headers, OAuth secrets, and auth codes in logs."""

    def format(self, record: logging.LogRecord) -> str:
        text = super().format(record)
        return _SECRET_RE.sub(lambda m: (m.group(m.lastindex) or "") + "REDACTED", text)


def setup_logging(logs_dir: Path, *, log_to_stderr: bool = False, level: int = logging.INFO) -> logging.Logger:
    """Configure file-based logging (never writing to stdout to keep MCP stdio clean)."""
    logs_dir.mkdir(parents=True, exist_ok=True)
    log_path = logs_dir / "colab-bridge.log"
    fmt = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    formatter = RedactingFormatter(fmt)

    root = logging.getLogger("colab_bridge")
    root.setLevel(level)
    root.propagate = False

    for existing in list(root.handlers):
        with contextlib.suppress(Exception):
            existing.close()
        root.removeHandler(existing)

    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)
    root.addHandler(file_handler)

    if log_to_stderr:
        err_handler = logging.StreamHandler()
        err_handler.setFormatter(formatter)
        root.addHandler(err_handler)

    return root


def validate_account_name(name: str) -> str:
    """Validate and normalize an account identifier."""
    normalized = (name or "").strip().lower()
    if not ACCOUNT_NAME_RE.fullmatch(normalized):
        raise ColabBridgeError(
            f"Invalid account name {name!r}. Use 1-64 lowercase alphanumeric characters, '-' or '_', starting with a letter or digit.",
            code="INVALID_ACCOUNT_NAME",
            details={"account": name},
        )
    return normalized


def sanitize_account_prefix(raw: str) -> str:
    """Convert an email local-part or hint into a valid account identifier."""
    base = re.sub(r"[^a-z0-9_-]+", "-", (raw or "").strip().lower()).strip("-_")
    if not base or not base[0].isalnum():
        base = f"acc-{base}" if base else "acc"
    return base[:64]


def sanitize_filename(name: str, fallback: str = "file") -> str:
    """Sanitize a filename against traversal, illegal chars, and Windows device names."""
    leaf = Path(name or "").name
    cleaned = INVALID_FILENAME_CHARS_RE.sub("_", leaf).strip().strip(".")
    if not cleaned or cleaned in (".", ".."):
        cleaned = fallback
    stem = Path(cleaned).stem.upper()
    if stem in RESERVED_WINDOWS_DEVICES:
        cleaned = f"_{cleaned}"
    return cleaned


def safe_join_under(base_dir: Path, rel_path: str) -> Path:
    """Resolve a sanitized path strictly inside base_dir (blocks Zip-Slip / traversal)."""
    base_resolved = base_dir.resolve()
    parts = [p for p in re.split(r"[/\\]+", rel_path or "") if p and p not in (".", "..")]
    if not parts:
        parts = ["file"]
    safe_parts = [sanitize_filename(part, fallback="item") for part in parts]
    candidate = base_resolved.joinpath(*safe_parts).resolve()
    if not candidate.is_relative_to(base_resolved):
        raise ColabBridgeError(
            f"Resolved path escapes target directory: {rel_path}",
            code="INVALID_PATH",
        )
    return candidate


def atomic_write_bytes(path: Path, payload: bytes) -> None:
    """Atomically write bytes via sibling .tmp + flush + fsync + os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    with open(tmp_path, "wb") as f:
        f.write(payload)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, path)


def atomic_write_json(path: Path, data: Any) -> None:
    """Atomically write JSON with UTF-8 encoding."""
    raw = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    atomic_write_bytes(path, raw)


def safe_read_json(path: Path, default: Any) -> Any:
    """Read UTF-8/UTF-8-SIG JSON; preserve corrupted files instead of overwriting."""
    if not path.exists():
        return default
    raw = path.read_text(encoding="utf-8-sig")
    if not raw.strip():
        return default
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        backup_path = path.with_name(f"{path.name}.corrupted.{stamp}")
        shutil.copy2(path, backup_path)
        logger.error("Corrupted JSON at %s backed up to %s: %s", path, backup_path, exc)
        raise CorruptedStateError(str(path), str(backup_path), str(exc)) from exc


class BridgePaths:
    """Resolved isolated paths inside the colab-bridge directory."""

    def __init__(self, home: Optional[Path] = None) -> None:
        env_home = os.environ.get("COLAB_BRIDGE_HOME")
        if home is not None:
            self.home = Path(home).resolve()
        elif env_home:
            self.home = Path(env_home).resolve()
        else:
            self.home = Path(__file__).resolve().parent.parent

        self.config_dir = self.home / "config"
        self.config_path = self.config_dir / "config.json"
        self.config_example_path = self.config_dir / "config.example.json"
        self.custom_oauth_config_path = self.config_dir / "oauth_config.json"
        self.data_dir = self.home / "data"
        self.state_path = self.data_dir / "state.json"
        self.state_lock_path = self.data_dir / "state.lock"
        self.pending_auth_path = self.data_dir / "pending_auth.json"
        self.tokens_dir = self.data_dir / "tokens"
        self.outputs_dir = self.data_dir / "outputs"
        self.downloads_dir = self.outputs_dir / "downloads"
        self.logs_dir = self.home / "logs"

    def ensure_dirs(self) -> None:
        for d in (
            self.config_dir,
            self.data_dir,
            self.tokens_dir,
            self.outputs_dir,
            self.downloads_dir,
            self.logs_dir,
        ):
            d.mkdir(parents=True, exist_ok=True)


def load_config(paths: BridgePaths) -> BridgeConfig:
    """Load BridgeConfig from config/config.json (or template defaults)."""
    target = paths.config_path if paths.config_path.exists() else paths.config_example_path
    data = safe_read_json(target, {})
    return BridgeConfig.from_dict(data)


class TokenStore:
    """Per-account isolated OAuth token JSON storage."""

    def __init__(self, tokens_dir: Path) -> None:
        self.tokens_dir = tokens_dir

    def _token_path(self, account: str) -> Path:
        safe = validate_account_name(account)
        return self.tokens_dir / f"{safe}.json"

    def exists(self, account: str) -> bool:
        return self._token_path(account).exists()

    def load(self, account: str) -> Optional[Dict[str, Any]]:
        path = self._token_path(account)
        if not path.exists():
            return None
        data = safe_read_json(path, None)
        if not isinstance(data, dict):
            return None
        return data

    def save(self, account: str, token_payload: Dict[str, Any] | str) -> Path:
        path = self._token_path(account)
        payload = json.loads(token_payload) if isinstance(token_payload, str) else token_payload
        atomic_write_json(path, payload)
        return path

    def delete(self, account: str) -> bool:
        path = self._token_path(account)
        if path.exists():
            path.unlink()
            return True
        return False


class StateRepository:
    """Thread-safe and process-safe repository for accounts, sessions, and pending logins."""

    def __init__(self, paths: BridgePaths) -> None:
        self.paths = paths
        self.paths.ensure_dirs()
        self._thread_lock = threading.RLock()
        self._file_lock = FileLock(str(self.paths.state_lock_path), timeout=30)

    def _default_state(self) -> Dict[str, Any]:
        return {
            "version": 1,
            "default_account": None,
            "accounts": {},
            "sessions": {},
            "pending_assigns": {},
        }

    def _read_state_unlocked(self) -> Dict[str, Any]:
        raw = safe_read_json(self.paths.state_path, self._default_state())
        if not isinstance(raw, dict):
            return self._default_state()
        raw.setdefault("version", 1)
        raw.setdefault("default_account", None)
        if not isinstance(raw.get("accounts"), dict):
            raw["accounts"] = {}
        if not isinstance(raw.get("sessions"), dict):
            raw["sessions"] = {}
        if not isinstance(raw.get("pending_assigns"), dict):
            raw["pending_assigns"] = {}
        return raw

    def _write_state_unlocked(self, state: Dict[str, Any]) -> None:
        atomic_write_json(self.paths.state_path, state)

    @staticmethod
    def session_key(account: str, session_name: str) -> str:
        return f"{account}:{session_name}"

    def get_default_account(self) -> Optional[str]:
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            default_acc = state.get("default_account")
            return default_acc if isinstance(default_acc, str) and default_acc in state["accounts"] else None

    def set_default_account(self, account: str) -> None:
        account = validate_account_name(account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            if account not in state["accounts"]:
                raise ColabBridgeError(
                    f"Account '{account}' does not exist.",
                    code="ACCOUNT_NOT_FOUND",
                    details={"account": account},
                )
            state["default_account"] = account
            self._write_state_unlocked(state)

    def list_accounts(self) -> List[AccountRecord]:
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            records: List[AccountRecord] = []
            for key, item in state["accounts"].items():
                if isinstance(item, dict):
                    rec = AccountRecord.from_dict({**item, "account": item.get("account") or key})
                    records.append(rec)
            return sorted(records, key=lambda r: r.account)

    def get_account(self, account: str) -> Optional[AccountRecord]:
        account = validate_account_name(account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            item = state["accounts"].get(account)
            if not isinstance(item, dict):
                return None
            return AccountRecord.from_dict({**item, "account": item.get("account") or account})

    def upsert_account(self, record: AccountRecord, *, set_default_if_none: bool = True) -> AccountRecord:
        record.account = validate_account_name(record.account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            state["accounts"][record.account] = record.to_dict()
            if set_default_if_none and not state.get("default_account"):
                state["default_account"] = record.account
            self._write_state_unlocked(state)
            return record

    def remove_account(self, account: str) -> bool:
        account = validate_account_name(account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            existed = account in state["accounts"]
            state["accounts"].pop(account, None)
            for key in [k for k, v in state["sessions"].items() if isinstance(v, dict) and v.get("account") == account]:
                state["sessions"].pop(key, None)
            if state.get("default_account") == account:
                remaining = sorted(state["accounts"].keys())
                state["default_account"] = remaining[0] if remaining else None
            self._write_state_unlocked(state)
            return existed

    def record_cooldown(self, account: str, bucket: str, expires_at_iso: str) -> None:
        account = validate_account_name(account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            item = state["accounts"].get(account)
            if not isinstance(item, dict):
                return
            rec = AccountRecord.from_dict({**item, "account": account})
            rec.cooldowns[bucket] = expires_at_iso
            state["accounts"][account] = rec.to_dict()
            self._write_state_unlocked(state)

    def clear_expired_cooldowns(self, now: Optional[datetime] = None) -> None:
        now = now or datetime.now(timezone.utc)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            changed = False
            for acc, item in list(state["accounts"].items()):
                if not isinstance(item, dict):
                    continue
                cooldowns = item.get("cooldowns")
                if not isinstance(cooldowns, dict) or not cooldowns:
                    continue
                kept = {}
                for k, v in cooldowns.items():
                    dt = parse_iso_datetime(v)
                    if dt is not None and dt > now:
                        kept[k] = v
                    else:
                        changed = True
                if len(kept) != len(cooldowns):
                    item["cooldowns"] = kept
                    state["accounts"][acc] = item
            if changed:
                self._write_state_unlocked(state)

    def list_sessions(self, account: Optional[str] = None) -> List[SessionRecord]:
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            sessions: List[SessionRecord] = []
            for item in state["sessions"].values():
                if not isinstance(item, dict):
                    continue
                rec = SessionRecord.from_dict(item)
                if account is None or rec.account == account:
                    sessions.append(rec)
            return sorted(sessions, key=lambda s: (s.account, s.session_name))

    def get_session(self, account: str, session_name: str) -> Optional[SessionRecord]:
        account = validate_account_name(account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            key = self.session_key(account, session_name)
            item = state["sessions"].get(key)
            if not isinstance(item, dict):
                return None
            return SessionRecord.from_dict(item)

    def upsert_session(self, session: SessionRecord) -> SessionRecord:
        session.account = validate_account_name(session.account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            key = self.session_key(session.account, session.session_name)
            state["sessions"][key] = session.to_dict()
            self._write_state_unlocked(state)
            return session

    def remove_session(self, account: str, session_name: str) -> bool:
        account = validate_account_name(account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            key = self.session_key(account, session_name)
            removed = state["sessions"].pop(key, None) is not None
            if removed:
                self._write_state_unlocked(state)
            return removed

    def remove_sessions_by_endpoint(self, account: str, endpoint: str) -> int:
        account = validate_account_name(account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            to_del = [
                k
                for k, v in state["sessions"].items()
                if isinstance(v, dict) and v.get("account") == account and v.get("endpoint") == endpoint
            ]
            for k in to_del:
                state["sessions"].pop(k, None)
            if to_del:
                self._write_state_unlocked(state)
            return len(to_del)

    # --- Pending Runtime Assigns (orphan-prevention ledger) ---

    def list_pending_assigns(self, account: Optional[str] = None) -> List[PendingAssignRecord]:
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            out: List[PendingAssignRecord] = []
            for item in state["pending_assigns"].values():
                if not isinstance(item, dict):
                    continue
                rec = PendingAssignRecord.from_dict(item)
                if account is None or rec.account == account:
                    out.append(rec)
            return sorted(out, key=lambda r: (r.account, r.session_name))

    def upsert_pending_assign(self, pending: PendingAssignRecord) -> PendingAssignRecord:
        pending.account = validate_account_name(pending.account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            key = self.session_key(pending.account, pending.session_name)
            state["pending_assigns"][key] = pending.to_dict()
            self._write_state_unlocked(state)
            return pending

    def remove_pending_assign(self, account: str, session_name: str) -> bool:
        account = validate_account_name(account)
        with self._thread_lock, self._file_lock:
            state = self._read_state_unlocked()
            key = self.session_key(account, session_name)
            removed = state["pending_assigns"].pop(key, None) is not None
            if removed:
                self._write_state_unlocked(state)
            return removed

    # --- Pending OAuth Flows ---

    def _read_pending_unlocked(self) -> Dict[str, Any]:
        raw = safe_read_json(self.paths.pending_auth_path, {"flows": {}})
        if not isinstance(raw, dict) or not isinstance(raw.get("flows"), dict):
            return {"flows": {}}
        return raw

    def save_pending_auth(self, record: PendingAuthRecord) -> None:
        now = datetime.now(timezone.utc)
        with self._thread_lock, self._file_lock:
            data = self._read_pending_unlocked()
            flows = data["flows"]
            # Prune expired flows lazily
            for fid in list(flows.keys()):
                item = flows[fid]
                exp = parse_iso_datetime(item.get("expires_at") if isinstance(item, dict) else None)
                if exp is not None and exp <= now:
                    flows.pop(fid, None)
            flows[record.flow_id] = record.to_dict()
            atomic_write_json(self.paths.pending_auth_path, data)

    def get_pending_auth(self, flow_id: str) -> Optional[PendingAuthRecord]:
        now = datetime.now(timezone.utc)
        with self._thread_lock, self._file_lock:
            data = self._read_pending_unlocked()
            item = data["flows"].get(flow_id)
            if not isinstance(item, dict):
                return None
            rec = PendingAuthRecord.from_dict(item)
            exp = parse_iso_datetime(rec.expires_at)
            if exp is not None and exp <= now:
                data["flows"].pop(flow_id, None)
                atomic_write_json(self.paths.pending_auth_path, data)
                return None
            return rec

    def delete_pending_auth(self, flow_id: str) -> None:
        with self._thread_lock, self._file_lock:
            data = self._read_pending_unlocked()
            if flow_id in data["flows"]:
                data["flows"].pop(flow_id, None)
                atomic_write_json(self.paths.pending_auth_path, data)
