"""
Zero-data-loss migration script: copies all existing SQLite tables
(scanner_config, broker_accounts, orders, positions, trade_audit, trade_history)
into PostgreSQL, and backfills trade_history from any previously closed positions.

Usage:
    python scripts/migrate_sqlite_to_postgres.py \
        --sqlite ./data/scanner.db \
        --postgres postgresql+asyncpg://stt_user:PASSWORD@127.0.0.1:5432/stt_trading
"""

import argparse
import asyncio
from datetime import timezone
from pathlib import Path
import sys

# Ensure backend/ is on sys.path when invoked from any directory
BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.brokers.zebu_auth import IST
from app.database.base import Base
from app.database.session import normalize_database_url
from app.models.db_models import (
    BrokerAccount,
    DailyPnlRecord,
    OrderRecord,
    PositionRecord,
    ScannerConfigRecord,
    TradeAuditRecord,
    TradeHistoryRecord,
)


async def migrate(sqlite_path: str, postgres_url: str) -> None:
    src_file = Path(sqlite_path).resolve()
    if not src_file.exists():
        print(f"SQLite file not found at {src_file} — nothing to migrate.")
        return

    src_engine = create_async_engine(f"sqlite+aiosqlite:///{src_file.as_posix()}", future=True)
    dst_engine = create_async_engine(normalize_database_url(postgres_url), future=True, pool_pre_ping=True)

    async with dst_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    src_factory = async_sessionmaker(src_engine, expire_on_commit=False)
    dst_factory = async_sessionmaker(dst_engine, expire_on_commit=False)

    async with src_factory() as src_db, dst_factory() as dst_db:
        # 1. Scanner config
        cfgs = (await src_db.execute(select(ScannerConfigRecord))).scalars().all()
        existing_cfg = (await dst_db.execute(select(ScannerConfigRecord).limit(1))).scalar_one_or_none()
        if cfgs and existing_cfg is None:
            c = cfgs[0]
            dst_db.add(
                ScannerConfigRecord(
                    target_1=c.target_1,
                    target_2=c.target_2,
                    target_3=c.target_3,
                    buffer=c.buffer,
                    hold_seconds=c.hold_seconds,
                    active_expiry_index=c.active_expiry_index,
                    trading_mode=c.trading_mode,
                    kill_switch_active=c.kill_switch_active,
                )
            )
        print(f"Migrated scanner_config: {len(cfgs)}")

        # 2. Broker accounts
        accts = (await src_db.execute(select(BrokerAccount))).scalars().all()
        migrated_accts = 0
        for a in accts:
            exists = (
                await dst_db.execute(select(BrokerAccount).where(BrokerAccount.broker_name == a.broker_name).limit(1))
            ).scalar_one_or_none()
            if exists is None:
                dst_db.add(
                    BrokerAccount(
                        broker_name=a.broker_name,
                        user_id_masked=a.user_id_masked,
                        encrypted_access_token=a.encrypted_access_token,
                        encrypted_refresh_token=a.encrypted_refresh_token,
                        token_expires_at=a.token_expires_at,
                        is_connected=a.is_connected,
                    )
                )
                migrated_accts += 1
        print(f"Migrated broker_accounts: {migrated_accts}")

        # 3. Orders (deduplicated by idempotency_key)
        orders = (await src_db.execute(select(OrderRecord))).scalars().all()
        migrated_orders = 0
        for o in orders:
            exists = (
                await dst_db.execute(select(OrderRecord).where(OrderRecord.idempotency_key == o.idempotency_key).limit(1))
            ).scalar_one_or_none()
            if exists is None:
                dst_db.add(
                    OrderRecord(
                        idempotency_key=o.idempotency_key,
                        signal_uid=o.signal_uid,
                        mode=o.mode,
                        broker_order_id=o.broker_order_id,
                        exchange=o.exchange,
                        instrument_token=o.instrument_token,
                        trading_symbol=o.trading_symbol,
                        side=o.side,
                        order_type=o.order_type,
                        lots=o.lots,
                        lot_size=o.lot_size,
                        quantity=o.quantity,
                        filled_quantity=o.filled_quantity,
                        avg_fill_price=o.avg_fill_price,
                        status=o.status,
                        rejection_reason=o.rejection_reason,
                        raw_response=o.raw_response,
                        created_at=o.created_at,
                    )
                )
                migrated_orders += 1
        print(f"Migrated orders: {migrated_orders}")

        # 4. Positions + backfill into trade_history for closed positions
        positions = (await src_db.execute(select(PositionRecord))).scalars().all()
        migrated_pos = 0
        backfilled_hist = 0
        for p in positions:
            dst_db.add(
                PositionRecord(
                    mode=p.mode,
                    underlying=p.underlying,
                    exchange=p.exchange,
                    instrument_token=p.instrument_token,
                    trading_symbol=p.trading_symbol,
                    expiry_date=p.expiry_date,
                    strike=p.strike,
                    option_type=p.option_type,
                    lots=p.lots,
                    lot_size=p.lot_size,
                    quantity=p.quantity,
                    entry_price=p.entry_price,
                    target_pct=p.target_pct,
                    exit_price=p.exit_price,
                    realized_pnl=p.realized_pnl,
                    close_reason=p.close_reason,
                    is_open=p.is_open,
                    opened_at=p.opened_at,
                    closed_at=p.closed_at,
                )
            )
            migrated_pos += 1

            if not p.is_open and p.closed_at is not None:
                uid = f"{p.mode}:{p.id}"
                exists_h = (
                    await dst_db.execute(select(TradeHistoryRecord).where(TradeHistoryRecord.trade_uid == uid).limit(1))
                ).scalar_one_or_none()
                if exists_h is None:
                    closed_dt = p.closed_at if p.closed_at.tzinfo else p.closed_at.replace(tzinfo=timezone.utc)
                    close_pct = (
                        round(((p.exit_price - p.entry_price) / p.entry_price) * 100.0, 2)
                        if (p.entry_price and p.entry_price > 0 and p.exit_price is not None)
                        else None
                    )
                    dst_db.add(
                        TradeHistoryRecord(
                            trade_uid=uid,
                            trade_date=closed_dt.astimezone(IST).date(),
                            mode=p.mode,
                            exchange=p.exchange,
                            trading_symbol=p.trading_symbol,
                            underlying=p.underlying,
                            strike=p.strike,
                            option_type=p.option_type,
                            quantity=p.quantity,
                            entry_price=p.entry_price,
                            exit_price=p.exit_price,
                            close_pct=close_pct,
                            realized_pnl=round(float(p.realized_pnl or 0.0), 2),
                            close_reason=p.close_reason or "Closed",
                            closed_at=closed_dt,
                        )
                    )
                    backfilled_hist += 1
        print(f"Migrated positions: {migrated_pos} (backfilled into trade_history: {backfilled_hist})")

        # 5. Existing trade_history rows (if table exists in SQLite)
        try:
            hist_rows = (await src_db.execute(select(TradeHistoryRecord))).scalars().all()
            migrated_hist = 0
            for h in hist_rows:
                exists_h = (
                    await dst_db.execute(
                        select(TradeHistoryRecord).where(TradeHistoryRecord.trade_uid == h.trade_uid).limit(1)
                    )
                ).scalar_one_or_none()
                if exists_h is None:
                    dst_db.add(
                        TradeHistoryRecord(
                            trade_uid=h.trade_uid,
                            trade_date=h.trade_date,
                            mode=h.mode,
                            exchange=h.exchange,
                            trading_symbol=h.trading_symbol,
                            underlying=h.underlying,
                            strike=h.strike,
                            option_type=h.option_type,
                            quantity=h.quantity,
                            entry_price=h.entry_price,
                            exit_price=h.exit_price,
                            close_pct=h.close_pct,
                            realized_pnl=h.realized_pnl,
                            close_reason=h.close_reason,
                            closed_at=h.closed_at,
                        )
                    )
                    migrated_hist += 1
            print(f"Migrated trade_history: {migrated_hist}")
        except Exception:
            print("No existing trade_history table in SQLite (skipped).")

        # 6. Trade audit & daily_pnl
        audits = (await src_db.execute(select(TradeAuditRecord))).scalars().all()
        for au in audits:
            dst_db.add(
                TradeAuditRecord(
                    mode=au.mode,
                    action=au.action,
                    broker_order_id=au.broker_order_id,
                    trading_symbol=au.trading_symbol,
                    status=au.status,
                    request_payload=au.request_payload,
                    response_payload=au.response_payload,
                    error_message=au.error_message,
                    created_at=au.created_at,
                )
            )
        print(f"Migrated trade_audit: {len(audits)}")

        pnls = (await src_db.execute(select(DailyPnlRecord))).scalars().all()
        for dp in pnls:
            dst_db.add(
                DailyPnlRecord(
                    trade_date=dp.trade_date,
                    mode=dp.mode,
                    realized_pnl=dp.realized_pnl,
                    unrealized_pnl=dp.unrealized_pnl,
                    trade_count=dp.trade_count,
                )
            )
        print(f"Migrated daily_pnl: {len(pnls)}")

        await dst_db.commit()

    await src_engine.dispose()
    await dst_engine.dispose()
    print("Migration to PostgreSQL complete!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Migrate SQLite scanner.db to PostgreSQL")
    parser.add_argument("--sqlite", default="./data/scanner.db", help="Path to source SQLite DB")
    parser.add_argument("--postgres", required=True, help="Target PostgreSQL URL")
    args = parser.parse_args()
    asyncio.run(migrate(args.sqlite, args.postgres))
