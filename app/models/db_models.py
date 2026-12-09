from datetime import date, datetime, timezone
from typing import Optional

from sqlalchemy import Boolean, Date, DateTime, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.database.base import Base


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class BrokerAccount(Base):
    __tablename__ = "broker_accounts"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    broker_name: Mapped[str] = mapped_column(String(32), unique=True, nullable=False, default="zebu_mynt")
    user_id_masked: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    encrypted_access_token: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    encrypted_refresh_token: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    token_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    is_connected: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class ScannerConfigRecord(Base):
    __tablename__ = "scanner_configs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    target_1: Mapped[float] = mapped_column(Float, nullable=False, default=390.0)
    target_2: Mapped[float] = mapped_column(Float, nullable=False, default=190.0)
    target_3: Mapped[float] = mapped_column(Float, nullable=False, default=90.0)
    buffer: Mapped[float] = mapped_column(Float, nullable=False, default=5.0)
    hold_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=60)
    active_expiry_index: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    trading_mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    kill_switch_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class InstrumentRecord(Base):
    __tablename__ = "instruments_cache"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    token: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    trading_symbol: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    underlying: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    expiry_date: Mapped[Optional[date]] = mapped_column(Date, nullable=True, index=True)
    strike: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    option_type: Mapped[Optional[str]] = mapped_column(String(4), nullable=True)
    lot_size: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    tick_size: Mapped[float] = mapped_column(Float, nullable=False, default=0.05)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class ScannerSignalRecord(Base):
    __tablename__ = "scanner_signals"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    signal_uid: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    underlying: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    expiry_date: Mapped[date] = mapped_column(Date, nullable=False)
    target_value: Mapped[float] = mapped_column(Float, nullable=False)
    strike: Mapped[float] = mapped_column(Float, nullable=False)
    option_type: Mapped[str] = mapped_column(String(4), nullable=False)
    instrument_token: Mapped[str] = mapped_column(String(64), nullable=False)
    ltp_at_signal: Mapped[float] = mapped_column(Float, nullable=False)
    state: Mapped[str] = mapped_column(String(24), nullable=False, default="IN_BUFFER")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class OrderRecord(Base):
    __tablename__ = "orders"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    idempotency_key: Mapped[str] = mapped_column(String(128), unique=True, nullable=False, index=True)
    signal_uid: Mapped[Optional[str]] = mapped_column(String(64), nullable=True, index=True)
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    broker_order_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True, index=True)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    instrument_token: Mapped[str] = mapped_column(String(64), nullable=False)
    trading_symbol: Mapped[str] = mapped_column(String(64), nullable=False)
    side: Mapped[str] = mapped_column(String(8), nullable=False)
    order_type: Mapped[str] = mapped_column(String(16), nullable=False, default="MARKET")
    lots: Mapped[int] = mapped_column(Integer, nullable=False)
    lot_size: Mapped[int] = mapped_column(Integer, nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    filled_quantity: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    avg_fill_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING")
    rejection_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    raw_response: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class OrderAuditEvent(Base):
    __tablename__ = "order_audit_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    order_id: Mapped[int] = mapped_column(ForeignKey("orders.id", ondelete="CASCADE"), nullable=False, index=True)
    event_type: Mapped[str] = mapped_column(String(48), nullable=False)
    detail: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class PositionRecord(Base):
    __tablename__ = "positions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    underlying: Mapped[str] = mapped_column(String(32), nullable=False)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    instrument_token: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    trading_symbol: Mapped[str] = mapped_column(String(64), nullable=False)
    expiry_date: Mapped[date] = mapped_column(Date, nullable=False)
    strike: Mapped[float] = mapped_column(Float, nullable=False)
    option_type: Mapped[str] = mapped_column(String(4), nullable=False)
    lots: Mapped[int] = mapped_column(Integer, nullable=False)
    lot_size: Mapped[int] = mapped_column(Integer, nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    entry_price: Mapped[float] = mapped_column(Float, nullable=False)
    target_pct: Mapped[float] = mapped_column(Float, nullable=False, default=5.0)
    exit_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    realized_pnl: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    close_reason: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    is_open: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, index=True)
    opened_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    closed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class DailyPnlRecord(Base):
    __tablename__ = "daily_pnl"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    realized_pnl: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    unrealized_pnl: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    trade_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class SystemLogRecord(Base):
    __tablename__ = "system_logs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    level: Mapped[str] = mapped_column(String(16), nullable=False, default="INFO")
    category: Mapped[str] = mapped_column(String(48), nullable=False, index=True)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class TradeAuditRecord(Base):
    __tablename__ = "trade_audit"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    action: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    broker_order_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True, index=True)
    trading_symbol: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="SUBMITTED")
    request_payload: Mapped[str] = mapped_column(Text, nullable=False)
    response_payload: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class TradeHistoryRecord(Base):
    """Permanent calendar-indexed archive of every closed LIVE and PAPER trade."""

    __tablename__ = "trade_history"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    trade_uid: Mapped[str] = mapped_column(String(160), unique=True, nullable=False, index=True)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="LIVE", index=True)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False, default="NFO")
    trading_symbol: Mapped[str] = mapped_column(String(64), nullable=False)
    underlying: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    strike: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    option_type: Mapped[Optional[str]] = mapped_column(String(4), nullable=True)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    entry_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    exit_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    close_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    realized_pnl: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    close_reason: Mapped[str] = mapped_column(String(128), nullable=False, default="Closed")
    closed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


# =============================================================================
# ISOLATED NIFTY 390 AVERAGING AUTO-STRATEGY TABLES
# =============================================================================


class Auto390ConfigRecord(Base):
    """Persisted configuration for the isolated NIFTY 390 Averaging Strategy."""

    __tablename__ = "auto390_config"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # PAPER (simulated/dry-run) by default; LIVE requires explicit activation after tests pass
    execution_mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    base_lots: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    product: Mapped[str] = mapped_column(String(8), nullable=False, default="NRML")
    # NSE NIFTY freeze limit in units (default 1800; dynamically respected during order slicing)
    freeze_qty_units: Mapped[int] = mapped_column(Integer, nullable=False, default=1800)
    target_exit_cushion: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    averaging_buffer: Mapped[float] = mapped_column(Float, nullable=False, default=5.0)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class Auto390LegStateRecord(Base):
    """Independent persisted state for NIFTY CE and NIFTY PE strategy engines (2 rows: CE, PE)."""

    __tablename__ = "auto390_leg_state"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    side: Mapped[str] = mapped_column(String(4), unique=True, nullable=False, index=True)  # "CE" | "PE"
    # SEARCHING | ENTRY_PENDING | STAGE_0 | STAGE_1_PENDING | STAGE_1 | STAGE_2_PENDING | STAGE_2 | EXIT_PENDING | CLOSED_TODAY | RECONCILIATION_REQUIRED
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="SEARCHING")
    averaging_stage: Mapped[int] = mapped_column(Integer, nullable=False, default=0)  # 0, 1, 2
    stop_loss_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)

    # Attached contract (remains locked for the entire life of the trade)
    exchange: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    token: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    trading_symbol: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    expiry_date: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    strike: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    lot_size: Mapped[int] = mapped_column(Integer, nullable=False, default=65)
    tick_size: Mapped[float] = mapped_column(Float, nullable=False, default=0.05)

    # Position accounting (actual confirmed fills only)
    base_lots_locked: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    entry_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    entry_qty_units: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_qty_units: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_lots: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_cost_value: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    avg_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    theoretical_target: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    executable_target: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    stop_loss_price: Mapped[float] = mapped_column(Float, nullable=False, default=75.0)
    last_ltp: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    # Active broker order tracking & daily trade gates
    active_entry_group_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    active_target_group_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    active_exit_group_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    buffer_window_started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_trade_date: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    locked_until_next_day: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    reconciliation_note: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    opened_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class Auto390OrderRecord(Base):
    """Every broker order (including freeze-quantity slices) submitted by the NIFTY 390 Auto engine."""

    __tablename__ = "auto390_orders"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    idempotency_key: Mapped[str] = mapped_column(String(128), unique=True, nullable=False, index=True)
    order_group_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    side: Mapped[str] = mapped_column(String(4), nullable=False, index=True)  # "CE" | "PE"
    purpose: Mapped[str] = mapped_column(String(32), nullable=False)  # ENTRY | AVG_1 | AVG_2 | TARGET_EXIT | SL_EXIT | EXPIRY_EXIT | GAP_EXIT
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    broker_order_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True, index=True)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False, default="NFO")
    trading_symbol: Mapped[str] = mapped_column(String(64), nullable=False)
    trantype: Mapped[str] = mapped_column(String(4), nullable=False)  # "B" | "S"
    order_type: Mapped[str] = mapped_column(String(16), nullable=False)  # "LMT" | "MKT"
    intended_qty: Mapped[int] = mapped_column(Integer, nullable=False)
    filled_qty: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    remaining_qty: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    limit_price: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    avg_fill_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # SUBMITTED | ACCEPTED | OPEN | PARTIAL | COMPLETE | REJECTED | CANCELLED | UNCERTAIN
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="SUBMITTED", index=True)
    rejection_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    raw_response: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    submitted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class Auto390TradeHistoryRecord(Base):
    """Completed trade archive for the NIFTY 390 Averaging Strategy (independent CE & PE)."""

    __tablename__ = "auto390_trade_history"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    side: Mapped[str] = mapped_column(String(4), nullable=False, index=True)  # "CE" | "PE"
    trading_symbol: Mapped[str] = mapped_column(String(64), nullable=False)
    expiry_date: Mapped[date] = mapped_column(Date, nullable=False)
    strike: Mapped[float] = mapped_column(Float, nullable=False)
    base_lots: Mapped[int] = mapped_column(Integer, nullable=False)
    max_stage_reached: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_lots: Mapped[int] = mapped_column(Integer, nullable=False)
    total_qty_units: Mapped[int] = mapped_column(Integer, nullable=False)
    avg_entry_price: Mapped[float] = mapped_column(Float, nullable=False)
    exit_price: Mapped[float] = mapped_column(Float, nullable=False)
    realized_pnl: Mapped[float] = mapped_column(Float, nullable=False)
    close_pct: Mapped[float] = mapped_column(Float, nullable=False)
    exit_reason: Mapped[str] = mapped_column(String(64), nullable=False)
    opened_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    closed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


# =============================================================================
# ISOLATED NIFTY 390 -> 800 AVERAGING STRATEGY TABLES (FIXED ₹800 TARGET)
# =============================================================================


class N390800ConfigRecord(Base):
    """Persisted configuration for the isolated NIFTY 390 -> 800 Fixed-Target Strategy."""

    __tablename__ = "n390_800_config"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # PAPER by default; LIVE requires explicit user activation
    execution_mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    kill_switch_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # BASE QUANTITY in exchange units (validated as exact multiple of NIFTY lot_size; never silently rounded)
    base_quantity: Mapped[int] = mapped_column(Integer, nullable=False, default=65)
    product: Mapped[str] = mapped_column(String(8), nullable=False, default="NRML")
    freeze_qty_units: Mapped[int] = mapped_column(Integer, nullable=False, default=1800)
    max_capital_exposure: Mapped[float] = mapped_column(Float, nullable=False, default=1000000.0)
    stale_quote_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=15)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class N390800LegStateRecord(Base):
    """Independent persisted state machine for NIFTY CE and NIFTY PE (fixed ₹800 target)."""

    __tablename__ = "n390_800_leg_state"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    side: Mapped[str] = mapped_column(String(4), unique=True, nullable=False, index=True)  # "CE" | "PE"
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="WAITING_FOR_ENTRY")
    position_uid: Mapped[Optional[str]] = mapped_column(String(64), nullable=True, index=True)

    # Locked contract for the life of the trade (Expiry 2 NIFTY only)
    exchange: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    token: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    trading_symbol: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    expiry_date: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    strike: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    lot_size: Mapped[int] = mapped_column(Integer, nullable=False, default=65)
    tick_size: Mapped[float] = mapped_column(Float, nullable=False, default=0.05)

    # Actual confirmed fill accounting
    base_quantity_locked: Mapped[int] = mapped_column(Integer, nullable=False, default=65)
    entry_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    initial_filled_qty: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_filled_qty: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_cost_value: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    weighted_avg_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    first_avg_done: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    second_avg_done: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    target_price: Mapped[float] = mapped_column(Float, nullable=False, default=800.0)
    stop_loss_price: Mapped[float] = mapped_column(Float, nullable=False, default=75.0)
    last_ltp: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    last_tick_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    # Order groups & daily gates
    active_entry_group_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    active_target_group_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    active_exit_group_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    buffer_window_started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    exit_reason_pending: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    locked_until_next_day: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    reconciliation_note: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    last_broker_sync_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    opened_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class N390800OrderRecord(Base):
    """Every order slice submitted by the NIFTY 390 -> 800 strategy."""

    __tablename__ = "n390_800_orders"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    internal_order_id: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    idempotency_key: Mapped[str] = mapped_column(String(128), unique=True, nullable=False, index=True)
    order_group_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    position_uid: Mapped[Optional[str]] = mapped_column(String(64), nullable=True, index=True)
    side: Mapped[str] = mapped_column(String(4), nullable=False, index=True)
    purpose: Mapped[str] = mapped_column(String(32), nullable=False)  # ENTRY | AVG_1 | AVG_2 | TARGET_800 | SL_75 | PROFIT_329 | EXPIRY_329 | EMERGENCY_FLATTEN
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    broker_order_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True, index=True)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False, default="NFO")
    trading_symbol: Mapped[str] = mapped_column(String(64), nullable=False)
    trantype: Mapped[str] = mapped_column(String(4), nullable=False)
    order_type: Mapped[str] = mapped_column(String(16), nullable=False)
    requested_qty: Mapped[int] = mapped_column(Integer, nullable=False)
    filled_qty: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    remaining_qty: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    requested_price: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    avg_fill_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="SUBMITTED", index=True)
    rejection_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    raw_response: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    submitted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    executed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class N390800TradeHistoryRecord(Base):
    """Completed trade archive with Gross P&L, Charges, and Net P&L."""

    __tablename__ = "n390_800_trade_history"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    position_uid: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="PAPER")
    side: Mapped[str] = mapped_column(String(4), nullable=False, index=True)
    trading_symbol: Mapped[str] = mapped_column(String(64), nullable=False)
    expiry_date: Mapped[date] = mapped_column(Date, nullable=False)
    strike: Mapped[float] = mapped_column(Float, nullable=False)
    base_quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    first_avg_done: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    second_avg_done: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    total_qty: Mapped[int] = mapped_column(Integer, nullable=False)
    weighted_avg_entry: Mapped[float] = mapped_column(Float, nullable=False)
    exit_price: Mapped[float] = mapped_column(Float, nullable=False)
    gross_pnl: Mapped[float] = mapped_column(Float, nullable=False)
    estimated_charges: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    net_pnl: Mapped[float] = mapped_column(Float, nullable=False)
    close_pct: Mapped[float] = mapped_column(Float, nullable=False)
    exit_reason: Mapped[str] = mapped_column(String(64), nullable=False)
    opened_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    closed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class N390800EventLogRecord(Base):
    """Immutable chronological audit trail for every strategy decision and broker event."""

    __tablename__ = "n390_800_event_log"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    ts: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, index=True)
    side: Mapped[str] = mapped_column(String(8), nullable=False, index=True)  # CE | PE | SYSTEM
    instrument: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    premium: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    state: Mapped[str] = mapped_column(String(32), nullable=False)
    trigger_condition: Mapped[str] = mapped_column(String(128), nullable=False)
    action: Mapped[str] = mapped_column(String(64), nullable=False)
    requested_qty: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    actual_execution: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    broker_order_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    result: Mapped[str] = mapped_column(String(32), nullable=False, default="OK")
    error_detail: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
