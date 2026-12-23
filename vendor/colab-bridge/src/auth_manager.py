"""Multi-account OAuth2 authentication manager for Google Colab."""

from __future__ import annotations

import json
import logging
import threading
import uuid
import webbrowser
from datetime import datetime, timedelta, timezone
from importlib import resources
from pathlib import Path
from typing import Any, Callable, Dict, Optional

from colab_cli.auth import PUBLIC_SCOPES, REMOTE_REDIRECT_URI
from colab_cli.client import Client, Prod
from google.auth.exceptions import RefreshError
from google.auth.transport.requests import AuthorizedSession, Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
import requests
from requests.adapters import HTTPAdapter

try:
    from .models import (
        AccountAuthError,
        AccountNotFoundError,
        AccountRecord,
        BridgeConfig,
        ColabBridgeError,
        PendingAuthRecord,
        utc_now_iso,
    )
    from .storage import (
        BridgePaths,
        StateRepository,
        TokenStore,
        sanitize_account_prefix,
        validate_account_name,
    )
except (ImportError, ValueError):
    from models import (
        AccountAuthError,
        AccountNotFoundError,
        AccountRecord,
        BridgeConfig,
        ColabBridgeError,
        PendingAuthRecord,
        utc_now_iso,
    )
    from storage import (
        BridgePaths,
        StateRepository,
        TokenStore,
        sanitize_account_prefix,
        validate_account_name,
    )


logger = logging.getLogger("colab_bridge.auth")

USERINFO_URL = "https://www.googleapis.com/oauth2/v3/userinfo"
PENDING_AUTH_TTL = timedelta(minutes=15)


def load_oauth_client_config(
    paths: BridgePaths, config: Optional[BridgeConfig] = None
) -> Dict[str, Any]:
    """Load OAuth client config from custom path, local config dir, or colab_cli bundle."""
    candidates = []
    if config and config.custom_oauth_config_path:
        candidates.append(Path(config.custom_oauth_config_path))
    if paths.custom_oauth_config_path.exists():
        candidates.append(paths.custom_oauth_config_path)

    for candidate in candidates:
        if candidate.exists():
            return json.loads(candidate.read_text(encoding="utf-8-sig"))

    bundled = resources.files("colab_cli").joinpath("oauth_config.json")
    if bundled.is_file():
        return json.loads(bundled.read_text(encoding="utf-8"))

    raise ColabBridgeError(
        "No OAuth client config found (checked config/oauth_config.json and colab_cli bundle).",
        code="OAUTH_CONFIG_MISSING",
    )


def _extract_code_from_user_input(raw_code: str) -> str:
    """Allow pasting either raw authorization code, URL-encoded code, or full redirect URL."""
    from urllib.parse import parse_qs, unquote, urlparse

    cleaned = (raw_code or "").strip().strip("\"'`")
    if not cleaned:
        raise ColabBridgeError("Authorization code is empty.", code="INVALID_AUTH_CODE")
    if cleaned.startswith(("http://", "https://")) and "code=" in cleaned:
        parsed = urlparse(cleaned)
        codes = parse_qs(parsed.query).get("code")
        if codes and codes[0].strip():
            return codes[0].strip()
    if cleaned.startswith("code="):
        codes = parse_qs(cleaned).get("code")
        if codes and codes[0].strip():
            return codes[0].strip()
    if "%2F" in cleaned or "%2f" in cleaned:
        cleaned = unquote(cleaned)
    return cleaned.strip()


class ResilientAuthorizedSession(AuthorizedSession):
    """AuthorizedSession with fast-fail connect timeout and stale pool rebuild on sleep/proxy switch."""

    def __init__(
        self,
        credentials: Credentials,
        *,
        connect_timeout: float = 15.0,
        read_timeout: float = 90.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(credentials, **kwargs)
        self._connect_timeout = max(1.0, float(connect_timeout))
        self._read_timeout = max(5.0, float(read_timeout))

    def _normalize_timeout(self, timeout: Any) -> Any:
        if timeout is None:
            return (self._connect_timeout, self._read_timeout)
        if isinstance(timeout, (int, float)):
            t = max(1.0, float(timeout))
            return (min(self._connect_timeout, t), t)
        return timeout

    def _reset_pools(self) -> None:
        """Drop pooled sockets that may be half-open after OS sleep or proxy changes."""
        for prefix in ("https://", "http://"):
            old = self.adapters.get(prefix)
            if old is not None:
                try:
                    old.close()
                except Exception as close_exc:
                    logging.getLogger(__name__).debug("Adapter pool close skipped: %s", close_exc)
            self.mount(prefix, HTTPAdapter())

    def request(self, method: str, url: str, *args: Any, **kwargs: Any) -> requests.Response:
        kwargs["timeout"] = self._normalize_timeout(kwargs.get("timeout"))
        method_upper = (method or "GET").upper()
        try:
            return super().request(method, url, *args, **kwargs)
        except requests.exceptions.RequestException as exc:
            self._reset_pools()
            safe_to_retry = isinstance(
                exc,
                (
                    requests.exceptions.ConnectTimeout,
                    requests.exceptions.ProxyError,
                    requests.exceptions.SSLError,
                ),
            ) or (
                method_upper in {"GET", "HEAD", "OPTIONS"}
                and isinstance(exc, requests.exceptions.ConnectionError)
            )
            if safe_to_retry:
                logger.info("Transient transport error on %s %s (%s); rebuilt HTTP pool and retrying once.", method_upper, url, exc)
                return super().request(method, url, *args, **kwargs)
            raise


class AuthManager:
    """Manages isolated per-account OAuth2 credentials and interactive login flows."""

    def __init__(
        self,
        paths: BridgePaths,
        repo: StateRepository,
        token_store: TokenStore,
        config: BridgeConfig,
        *,
        flow_factory: Optional[Callable[[Dict[str, Any]], Any]] = None,
        browser_opener: Optional[Callable[[str], bool]] = None,
        userinfo_fetcher: Optional[Callable[[AuthorizedSession], Dict[str, Any]]] = None,
        usage_prober: Optional[Callable[[AuthorizedSession], Dict[str, Any]]] = None,
    ) -> None:
        self.paths = paths
        self.repo = repo
        self.token_store = token_store
        self.config = config
        self._flow_factory = flow_factory or self._default_flow_factory
        self._browser_opener = browser_opener or webbrowser.open
        self._userinfo_fetcher = userinfo_fetcher or self._default_userinfo_fetcher
        self._usage_prober = usage_prober or self._default_usage_prober
        self._lock = threading.RLock()
        self._active_flows: Dict[str, Any] = {}

    @staticmethod
    def _default_flow_factory(client_config: Dict[str, Any]) -> InstalledAppFlow:
        flow = InstalledAppFlow.from_client_config(client_config, PUBLIC_SCOPES)
        flow.redirect_uri = REMOTE_REDIRECT_URI
        return flow

    @staticmethod
    def _default_userinfo_fetcher(session: AuthorizedSession) -> Dict[str, Any]:
        resp = session.get(USERINFO_URL, timeout=15)
        if not resp.ok:
            return {}
        data = resp.json()
        return data if isinstance(data, dict) else {}

    @staticmethod
    def _default_usage_prober(session: AuthorizedSession) -> Dict[str, Any]:
        client = Client(Prod(), session, logger=logger)
        info = client.get_consumption_user_info()
        balance = float(info.paid_compute_units_balance)
        rate = float(info.consumption_rate_hourly)
        count = int(info.assignments_count)
        return {
            "ccu_balance": balance,
            "consumption_rate_hourly": rate,
            "assignments_count": count,
            "tier": "pro" if balance > 0 else "free",
        }

    def start_login(
        self,
        account_hint: Optional[str] = None,
        label: Optional[str] = None,
        open_browser: bool = True,
    ) -> Dict[str, Any]:
        """Begin a copy-paste OAuth2 login flow and persist PKCE verifier across restarts."""
        if account_hint:
            account_hint = validate_account_name(account_hint)

        client_config = load_oauth_client_config(self.paths, self.config)
        flow = self._flow_factory(client_config)
        flow.redirect_uri = REMOTE_REDIRECT_URI

        auth_url, state = flow.authorization_url(
            prompt="consent select_account",
            access_type="offline",
            token_usage="remote",
        )
        flow_id = uuid.uuid4().hex[:12]
        now = datetime.now(timezone.utc)
        expires_at = (now + PENDING_AUTH_TTL).isoformat()
        code_verifier = getattr(flow, "code_verifier", None)

        pending = PendingAuthRecord(
            flow_id=flow_id,
            account_hint=account_hint,
            label=label or "",
            auth_url=auth_url,
            state=state or "",
            code_verifier=code_verifier,
            created_at=now.isoformat(),
            expires_at=expires_at,
        )
        self.repo.save_pending_auth(pending)
        with self._lock:
            self._active_flows[flow_id] = flow

        browser_opened = False
        if open_browser:
            try:
                browser_opened = bool(self._browser_opener(auth_url))
            except Exception as exc:
                logger.warning("Failed to open browser for OAuth login: %s", exc)

        return {
            "ok": True,
            "flow_id": flow_id,
            "auth_url": auth_url,
            "expires_at": expires_at,
            "browser_opened": browser_opened,
            "instructions": (
                "请在打开的浏览器中登录并授权目标 Google 账号（可同时选择不同的 Google 账号），"
                "复制页面显示的授权码（Authorization Code），然后调用 colab_login_finish(flow_id, code) 完成绑定。"
            ),
        }

    def _resolve_account_name(
        self,
        *,
        explicit_account: Optional[str],
        pending: PendingAuthRecord,
        email: str,
    ) -> str:
        existing_accounts = {acc.account: acc for acc in self.repo.list_accounts()}

        if explicit_account:
            return validate_account_name(explicit_account)
        if pending.account_hint:
            return validate_account_name(pending.account_hint)

        if email and "@" in email:
            # Reuse existing account if the same email is re-authenticating
            for acc in existing_accounts.values():
                if acc.email and acc.email.lower() == email.lower():
                    return acc.account
            base = sanitize_account_prefix(email.split("@", 1)[0])
        else:
            base = "colab"

        if base not in existing_accounts:
            return base
        idx = 2
        while f"{base}-{idx}" in existing_accounts:
            idx += 1
        return f"{base}-{idx}"

    def finish_login(
        self,
        flow_id: str,
        code: str,
        account: Optional[str] = None,
        label: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Complete OAuth2 code exchange, persist isolated token, and register account."""
        pending = self.repo.get_pending_auth(flow_id)
        if pending is None:
            raise ColabBridgeError(
                f"Login flow '{flow_id}' not found or expired. Please call colab_login_start again.",
                code="LOGIN_FLOW_EXPIRED",
                details={"flow_id": flow_id},
            )

        clean_code = _extract_code_from_user_input(code)
        with self._lock:
            flow = self._active_flows.pop(flow_id, None)

        if flow is None:
            client_config = load_oauth_client_config(self.paths, self.config)
            flow = self._flow_factory(client_config)
            flow.redirect_uri = REMOTE_REDIRECT_URI
            if pending.code_verifier is not None:
                flow.code_verifier = pending.code_verifier

        try:
            flow.fetch_token(code=clean_code)
        except Exception as exc:
            raise AccountAuthError(
                f"Failed to exchange authorization code: {exc}",
                code="OAUTH_TOKEN_EXCHANGE_FAILED",
            ) from exc

        creds = flow.credentials
        session = AuthorizedSession(creds)

        email = ""
        display_name = ""
        try:
            userinfo = self._userinfo_fetcher(session)
            if isinstance(userinfo, dict):
                email = str(userinfo.get("email") or "")
                display_name = str(userinfo.get("name") or "")
        except Exception as exc:
            logger.warning("Userinfo fetch failed after OAuth exchange: %s", exc)

        resolved_account = self._resolve_account_name(
            explicit_account=account,
            pending=pending,
            email=email,
        )

        self.token_store.save(resolved_account, creds.to_json())
        self.repo.delete_pending_auth(flow_id)

        existing = self.repo.get_account(resolved_account)
        tier = existing.tier if existing else "unknown"
        ccu_balance = existing.ccu_balance if existing else None
        consumption_rate = existing.consumption_rate_hourly if existing else None
        assignments_count = existing.assignments_count if existing else 0
        last_usage_checked_at = existing.last_usage_checked_at if existing else None

        usage_warning = None
        try:
            usage = self._usage_prober(session)
            if isinstance(usage, dict):
                ccu_balance = usage.get("ccu_balance", ccu_balance)
                consumption_rate = usage.get("consumption_rate_hourly", consumption_rate)
                assignments_count = int(usage.get("assignments_count", assignments_count) or 0)
                tier = str(usage.get("tier") or tier)
                last_usage_checked_at = utc_now_iso()
        except Exception as exc:
            usage_warning = f"Usage probe skipped/failed: {exc}"
            logger.info("Non-fatal usage probe error for %s: %s", resolved_account, exc)

        record = AccountRecord(
            account=resolved_account,
            email=email or (existing.email if existing else ""),
            display_name=display_name or (existing.display_name if existing else ""),
            label=(
                label
                if label is not None
                else (pending.label or (existing.label if existing else "") or email)
            ),
            tier=tier,
            tier_override=existing.tier_override if existing else None,
            ccu_balance=ccu_balance,
            consumption_rate_hourly=consumption_rate,
            assignments_count=assignments_count,
            created_at=existing.created_at if existing else utc_now_iso(),
            last_used_at=existing.last_used_at if existing else None,
            last_usage_checked_at=last_usage_checked_at,
            cooldowns=existing.cooldowns if existing else {},
        )
        self.repo.upsert_account(record, set_default_if_none=True)
        default_acc = self.repo.get_default_account()

        result: Dict[str, Any] = {
            "ok": True,
            "account": record.account,
            "email": record.email,
            "display_name": record.display_name,
            "label": record.label,
            "tier": record.effective_tier,
            "ccu_balance": record.ccu_balance,
            "assignments_count": record.assignments_count,
            "is_default": default_acc == record.account,
        }
        if usage_warning:
            result["warning"] = usage_warning
        return result

    def get_credentials(self, account: str) -> Credentials:
        """Load and auto-refresh isolated OAuth2 credentials for an account."""
        account = validate_account_name(account)
        if self.repo.get_account(account) is None:
            raise AccountNotFoundError(account)

        token_data = self.token_store.load(account)
        if not token_data:
            raise AccountAuthError(
                f"No saved OAuth token found for account '{account}'. Run colab_login_start to authenticate.",
                account=account,
            )

        creds = Credentials.from_authorized_user_info(token_data, PUBLIC_SCOPES)
        if not creds.valid:
            if creds.expired and creds.refresh_token:
                try:
                    creds.refresh(Request())
                    self.token_store.save(account, creds.to_json())
                except RefreshError as exc:
                    raise AccountAuthError(
                        f"OAuth refresh token expired or revoked for account '{account}': {exc}. Re-login via colab_login_start.",
                        account=account,
                    ) from exc
                except Exception as exc:
                    raise AccountAuthError(
                        f"Failed to refresh OAuth token for account '{account}': {exc}",
                        account=account,
                    ) from exc
            else:
                raise AccountAuthError(
                    f"Credentials for account '{account}' are invalid and cannot be refreshed. Re-login via colab_login_start.",
                    account=account,
                )
        return creds

    def get_authorized_session(self, account: str) -> AuthorizedSession:
        """Return a ResilientAuthorizedSession bound to the given account's isolated credentials."""
        creds = self.get_credentials(account)
        return ResilientAuthorizedSession(creds)

    def remove_account(self, account: str) -> Dict[str, Any]:
        """Delete an account's isolated token and state metadata."""
        account = validate_account_name(account)
        existed = self.repo.remove_account(account)
        token_deleted = self.token_store.delete(account)
        if not existed and not token_deleted:
            raise AccountNotFoundError(account)
        return {
            "ok": True,
            "account": account,
            "removed": True,
            "default_account": self.repo.get_default_account(),
        }
