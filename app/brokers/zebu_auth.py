from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
from typing import Any, Optional

import httpx
import pyotp
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.exceptions import BrokerAuthError
from app.core.security import SecretVault, get_secret_vault
from app.models.db_models import BrokerAccount, SystemLogRecord

logger = logging.getLogger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))
BROKER_NAME = "zebu_mynt"


def sha256_hex(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def next_0600_ist(now: Optional[datetime] = None) -> datetime:
    """Return the next 06:00 IST expiry timestamp normalized to UTC."""
    current_utc = now or datetime.now(timezone.utc)
    if current_utc.tzinfo is None:
        current_utc = current_utc.replace(tzinfo=timezone.utc)
    current_ist = current_utc.astimezone(IST)
    target_ist = current_ist.replace(hour=6, minute=0, second=0, microsecond=0)
    if current_ist >= target_ist:
        target_ist = target_ist + timedelta(days=1)
    return target_ist.astimezone(timezone.utc)


def mask_user_id(user_id: str) -> str:
    cleaned = user_id.strip()
    if len(cleaned) <= 3:
        return "*" * len(cleaned)
    return f"{cleaned[:2]}{'*' * max(2, len(cleaned) - 4)}{cleaned[-2:]}"


@dataclass(frozen=True)
class ZebuSession:
    user_id: str
    account_id: str
    susertoken: str
    expires_at: datetime


class ZebuAuthService:
    """Handles Zebu MYNT QuickAuth / session login and Fernet-encrypted token storage."""

    def __init__(
        self,
        settings: Optional[Settings] = None,
        vault: Optional[SecretVault] = None,
        http_client: Optional[httpx.AsyncClient] = None,
        broker_name: str = BROKER_NAME,
    ) -> None:
        self.settings = settings or get_settings()
        self.vault = vault or get_secret_vault(self.settings.app_encryption_key)
        self._http_client = http_client
        self.broker_name = broker_name

    @staticmethod
    def build_quick_auth_payload(
        *,
        user_id: str,
        password: str,
        factor2: str,
        vendor_code: str,
        api_secret: str,
        imei: str = "abc1234",
    ) -> dict[str, str]:
        return {
            "apkversion": "1.0.0",
            "uid": user_id,
            "pwd": sha256_hex(password),
            "factor2": factor2,
            "vc": vendor_code,
            "appkey": sha256_hex(f"{user_id}|{api_secret}"),
            "imei": imei,
            "source": "API",
        }

    async def login(
        self,
        db: AsyncSession,
        *,
        user_id: Optional[str] = None,
        password: str,
        factor2: Optional[str] = None,
        totp_secret: Optional[str] = None,
        vendor_code: Optional[str] = None,
        api_secret: Optional[str] = None,
        imei: Optional[str] = None,
    ) -> BrokerAccount:
        uid = (user_id or self.settings.zebu_user_id).strip()
        vc = (vendor_code or self.settings.zebu_vendor_code).strip()
        secret = (api_secret or self.settings.zebu_api_secret).strip()
        device_imei = (imei or self.settings.zebu_imei or "abc1234").strip()
        resolved_totp_secret = (totp_secret or self.settings.zebu_totp_secret).strip()

        if not uid or not vc or not secret:
            raise BrokerAuthError("Missing required Zebu credentials (user_id, vendor_code, api_secret).")

        resolved_factor2 = (factor2 or "").strip()
        if not resolved_factor2:
            if not resolved_totp_secret:
                raise BrokerAuthError("Provide either a 2FA/TOTP code or ZEBU_TOTP_SECRET.")
            resolved_factor2 = pyotp.TOTP(resolved_totp_secret).now()

        payload = self.build_quick_auth_payload(
            user_id=uid,
            password=password,
            factor2=resolved_factor2,
            vendor_code=vc,
            api_secret=secret,
            imei=device_imei,
        )

        url = f"{self.settings.zebu_base_url.rstrip('/')}/QuickAuth"
        form_data = f"jData={json.dumps(payload, separators=(',', ':'))}"

        raw_response = await self._post_form(url, form_data)
        if raw_response.get("stat") != "Ok" or not raw_response.get("susertoken"):
            reason = raw_response.get("emsg") or "Invalid Zebu QuickAuth response"
            logger.warning("Zebu MYNT login rejected: %s", reason)
            raise BrokerAuthError(f"Zebu MYNT login failed: {reason}")

        susertoken = str(raw_response["susertoken"])
        account_id = str(raw_response.get("actid") or uid)
        expires_at = next_0600_ist()

        # Store session bundle encrypted inside encrypted_access_token
        session_blob = json.dumps({"uid": uid, "actid": account_id, "susertoken": susertoken})
        encrypted_token = self.vault.encrypt(session_blob)

        result = await db.execute(
            select(BrokerAccount).where(BrokerAccount.broker_name == self.broker_name).limit(1)
        )
        account = result.scalar_one_or_none()
        if account is None:
            account = BrokerAccount(broker_name=self.broker_name)
            db.add(account)

        account.user_id_masked = mask_user_id(uid)
        account.encrypted_access_token = encrypted_token
        account.token_expires_at = expires_at
        account.is_connected = True

        db.add(
            SystemLogRecord(
                level="INFO",
                category="zebu_auth",
                message=f"Zebu MYNT [{self.broker_name}] session established for {account.user_id_masked}; expires {expires_at.isoformat()}",
            )
        )
        await db.commit()
        await db.refresh(account)
        logger.info("Zebu MYNT [%s] authenticated successfully for %s", self.broker_name, account.user_id_masked)
        return account

    async def get_account_status(self, db: AsyncSession) -> tuple[bool, Optional[str]]:
        session = await self.get_active_session(db)
        if session is None:
            return (False, None)
        return (True, mask_user_id(session.user_id))

    async def get_active_session(self, db: AsyncSession) -> Optional[ZebuSession]:
        result = await db.execute(
            select(BrokerAccount).where(BrokerAccount.broker_name == self.broker_name).limit(1)
        )
        account = result.scalar_one_or_none()
        if account is None or not account.is_connected or not account.encrypted_access_token:
            return None

        now = datetime.now(timezone.utc)
        expires_at = account.token_expires_at
        if expires_at is not None:
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)
            if expires_at <= now:
                account.is_connected = False
                await db.commit()
                logger.info("Zebu MYNT session expired at %s", expires_at.isoformat())
                return None

        decrypted = self.vault.decrypt(account.encrypted_access_token)
        data = json.loads(decrypted)
        return ZebuSession(
            user_id=str(data["uid"]),
            account_id=str(data.get("actid") or data["uid"]),
            susertoken=str(data["susertoken"]),
            expires_at=expires_at or next_0600_ist(),
        )

    async def clone_session_from(
        self,
        db: AsyncSession,
        source_broker_name: str = BROKER_NAME,
    ) -> BrokerAccount:
        """
        Reuse an already-authenticated Zebu MYNT session (same susertoken, no second
        QuickAuth login) so the main website feed token is never invalidated.
        """
        src_res = await db.execute(
            select(BrokerAccount).where(BrokerAccount.broker_name == source_broker_name).limit(1)
        )
        src = src_res.scalar_one_or_none()
        if src is None or not src.is_connected or not src.encrypted_access_token:
            raise BrokerAuthError("Main website Zebu MYNT account is not connected. Connect it in the top bar first.")

        now = datetime.now(timezone.utc)
        expires_at = src.token_expires_at
        if expires_at is not None:
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)
            if expires_at <= now:
                raise BrokerAuthError("Main website Zebu MYNT session has expired. Please reconnect it first.")

        dst_res = await db.execute(
            select(BrokerAccount).where(BrokerAccount.broker_name == self.broker_name).limit(1)
        )
        dst = dst_res.scalar_one_or_none()
        if dst is None:
            dst = BrokerAccount(broker_name=self.broker_name)
            db.add(dst)

        dst.user_id_masked = src.user_id_masked
        dst.encrypted_access_token = src.encrypted_access_token
        dst.token_expires_at = src.token_expires_at
        dst.is_connected = True

        db.add(
            SystemLogRecord(
                level="INFO",
                category="zebu_auth",
                message=f"Zebu MYNT [{self.broker_name}] linked to main website session ({src.user_id_masked}).",
            )
        )
        await db.commit()
        await db.refresh(dst)
        return dst

    async def disconnect(self, db: AsyncSession) -> None:
        result = await db.execute(
            select(BrokerAccount).where(BrokerAccount.broker_name == self.broker_name).limit(1)
        )
        account = result.scalar_one_or_none()
        if account is not None:
            account.is_connected = False
            account.encrypted_access_token = None
            account.encrypted_refresh_token = None
            account.token_expires_at = None
            db.add(
                SystemLogRecord(
                    level="INFO",
                    category="zebu_auth",
                    message=f"Zebu MYNT [{self.broker_name}] session disconnected by user.",
                )
            )
            await db.commit()

    async def _post_form(self, url: str, body: str) -> dict[str, Any]:
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        try:
            if self._http_client is not None:
                res = await self._http_client.post(url, content=body, headers=headers, timeout=15.0)
            else:
                async with httpx.AsyncClient(timeout=15.0) as client:
                    res = await client.post(url, content=body, headers=headers)
            if res.status_code >= 400:
                try:
                    err_json = res.json()
                    if isinstance(err_json, dict):
                        logger.warning("Zebu QuickAuth returned HTTP %s: %s", res.status_code, err_json)
                        return dict(err_json)
                except ValueError:
                    pass
                detail = res.text.strip()[:300]
                logger.error("Zebu QuickAuth HTTP %s: %s", res.status_code, detail)
                raise BrokerAuthError(
                    f"Zebu MYNT auth rejected (HTTP {res.status_code}): {detail or res.reason_phrase}"
                )
            return dict(res.json())
        except httpx.HTTPError as exc:
            logger.error("Zebu QuickAuth HTTP error: %s", exc)
            raise BrokerAuthError(f"Failed to reach Zebu MYNT auth endpoint: {exc}") from exc
