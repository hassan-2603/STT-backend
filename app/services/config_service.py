from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models.db_models import BrokerAccount, ScannerConfigRecord
from app.models.schemas import (
    BrokerStatusResponse,
    ScannerConfigSchema,
    ScannerConfigUpdateRequest,
    TradingModeResponse,
)


async def get_or_create_scanner_config(db: AsyncSession) -> ScannerConfigRecord:
    result = await db.execute(select(ScannerConfigRecord).limit(1))
    record = result.scalar_one_or_none()
    if record is None:
        record = ScannerConfigRecord(
            target_1=390.0,
            target_2=190.0,
            target_3=90.0,
            buffer=5.0,
            hold_seconds=60,
            active_expiry_index=0,
            trading_mode="PAPER",
            kill_switch_active=False,
        )
        db.add(record)
        await db.commit()
        await db.refresh(record)
    return record


async def update_scanner_config(
    db: AsyncSession,
    payload: ScannerConfigUpdateRequest,
) -> ScannerConfigRecord:
    record = await get_or_create_scanner_config(db)
    if payload.targets is not None:
        record.target_1, record.target_2, record.target_3 = payload.targets
    if payload.buffer is not None:
        record.buffer = payload.buffer
    if payload.hold_seconds is not None:
        record.hold_seconds = payload.hold_seconds
    if payload.active_expiry_index is not None:
        record.active_expiry_index = payload.active_expiry_index
    await db.commit()
    await db.refresh(record)
    return record


def to_config_schema(record: ScannerConfigRecord) -> ScannerConfigSchema:
    return ScannerConfigSchema(
        targets=(record.target_1, record.target_2, record.target_3),
        buffer=record.buffer,
        hold_seconds=record.hold_seconds,
        active_expiry_index=record.active_expiry_index,
    )


async def get_broker_status(
    db: AsyncSession,
    *,
    ws_connected: bool = False,
) -> BrokerStatusResponse:
    result = await db.execute(
        select(BrokerAccount).where(BrokerAccount.broker_name == "zebu_mynt").limit(1)
    )
    account = result.scalar_one_or_none()
    if account is None or not account.is_connected or not account.encrypted_access_token:
        return BrokerStatusResponse(
            broker="zebu_mynt",
            connected=False,
            ws_connected=False,
            user_id_masked=account.user_id_masked if account else None,
            token_expires_at=account.token_expires_at if account else None,
            message="Zebu MYNT not connected",
        )

    now = datetime.now(timezone.utc)
    expires_at = account.token_expires_at
    if expires_at is not None:
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        if expires_at <= now:
            account.is_connected = False
            await db.commit()
            return BrokerStatusResponse(
                broker="zebu_mynt",
                connected=False,
                ws_connected=False,
                user_id_masked=account.user_id_masked,
                token_expires_at=expires_at,
                message="Zebu MYNT session expired; please log in again",
            )

    return BrokerStatusResponse(
        broker="zebu_mynt",
        connected=True,
        ws_connected=ws_connected,
        user_id_masked=account.user_id_masked,
        token_expires_at=expires_at,
        message="Zebu live feed active" if ws_connected else "Connected to Zebu MYNT (read-only)",
    )


def to_trading_mode_response(
    record: ScannerConfigRecord,
    broker_connected: bool,
) -> TradingModeResponse:
    live_allowed = broker_connected and not record.kill_switch_active
    mode = "LIVE" if (record.trading_mode == "LIVE" and live_allowed) else "PAPER"
    return TradingModeResponse(
        mode=mode,
        kill_switch_active=record.kill_switch_active,
        live_allowed=live_allowed,
    )
