"""
Independent CE and PE State Machine Engine for the Automated NIFTY 390 Averaging Strategy.

Key guarantees:
- Trades ONLY NIFTY (Expiry 2 — second upcoming weekly expiry).
- NIFTY CE and NIFTY PE run simultaneously and completely independently.
- All state is persisted in PostgreSQL/SQLite (`auto390_*` tables) so browser
  refreshes, server restarts, and WebSocket drops never lose an open trade.
- Startup broker reconciliation verifies Zebu PositionBook & OrderBook before
  resuming live automation.
- Implements all 6 user-approved Part 17 decisions verbatim.
"""

import asyncio
from datetime import date, datetime, timezone
import logging
from typing import Any, Optional
import uuid

from sqlalchemy import delete, desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.brokers.zebu_auth import IST, ZebuAuthService, ZebuSession, mask_user_id
from app.brokers.zebu_broker import ZebuMyntBroker, zebu_broker
from app.brokers.zebu_orders import ZebuOrderClient
from app.core.config import Settings, get_settings
from app.models.db_models import (
    Auto390ConfigRecord,
    Auto390LegStateRecord,
    Auto390OrderRecord,
    Auto390TradeHistoryRecord,
    InstrumentRecord,
    TradeHistoryRecord,
)
from app.brokers.zebu_instruments import to_subscription_tokens
from app.services.config_service import get_or_create_scanner_config
from app.services.order_manager import SebiOrderRateLimiter
from app.strategies.nifty_390_auto.math_rules import (
    EXPIRY_EXIT_TIME,
    FIRST_AVG_TRIGGER_PRICE,
    INITIAL_ENTRY_PRICE,
    SECOND_AVG_TRIGGER_PRICE,
    STOP_LOSS_PRICE,
    UNDERLYING_SYMBOL,
    StrikeCandidate,
    compute_buy_limit_in_buffer,
    compute_targets,
    compute_weighted_average,
    is_averaging_or_exit_allowed_time,
    is_expiry_exit_time,
    is_fresh_entry_allowed_time,
    is_within_buy_buffer,
    select_second_upcoming_expiry,
    select_simultaneous_390_candidate,
    stage_lots_for_base,
    to_ist,
)
from app.strategies.nifty_390_auto.order_executor import Auto390OrderExecutor

logger = logging.getLogger(__name__)

SIDES: tuple[str, str] = ("CE", "PE")


class Nifty390AutoEngine:
    """
    Isolated controller for the Automated NIFTY 390 Averaging Strategy.
    Does not touch manual trading, scanner_engine, or BANKNIFTY/SENSEX.
    """

    def __init__(
        self,
        *,
        broker: ZebuMyntBroker = zebu_broker,
        order_client: Optional[ZebuOrderClient] = None,
        settings: Optional[Settings] = None,
        rate_limiter: Optional[SebiOrderRateLimiter] = None,
        auth_service: Optional[ZebuAuthService] = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.broker = broker
        self.auth = auth_service or ZebuAuthService(settings=self.settings, broker_name="zebu_auto_40")
        self.order_client = order_client or ZebuOrderClient(settings=self.settings)
        self.executor = Auto390OrderExecutor(
            order_client=self.order_client,
            rate_limiter=rate_limiter or SebiOrderRateLimiter(self.settings.max_orders_per_second),
        )
        self._task: Optional[asyncio.Task[None]] = None
        self._running: bool = False
        self._reconciled: bool = False
        self._last_tick_at: Optional[datetime] = None
        self._eval_lock = asyncio.Lock()
        self._tick_scheduled: bool = False

    def notify_live_tick(self, exchange: str, token: str) -> None:
        """
        Called directly from Zebu WebSocket on_tick callback so target exits
        and ₹75 stop-loss trigger immediately on live ticks (no candle wait).
        """
        if not self._running or exchange.upper() != "NFO" or self._tick_scheduled:
            return
        self._tick_scheduled = True

        async def _run_tick() -> None:
            from app.database.session import get_session_factory

            try:
                async with get_session_factory()() as db:
                    cfg = await self.get_or_create_config(db)
                    if cfg.enabled:
                        await self.evaluate_cycle(db)
            except Exception as exc:
                logger.debug("Auto390 live tick eval skipped: %s", exc)
            finally:
                self._tick_scheduled = False

        try:
            asyncio.get_running_loop().create_task(_run_tick(), name=f"auto390-tick-{token}")
        except RuntimeError:
            self._tick_scheduled = False

    async def _get_first_upcoming_expiry(self, db: AsyncSession, *, today: date) -> Optional[date]:
        """Return the nearest (1st upcoming) valid NIFTY weekly expiry >= today."""
        exp_rows = (
            await db.execute(
                select(InstrumentRecord.expiry_date)
                .where(
                    InstrumentRecord.underlying == UNDERLYING_SYMBOL,
                    InstrumentRecord.option_type.in_(("CE", "PE")),
                    InstrumentRecord.expiry_date.is_not(None),
                    InstrumentRecord.expiry_date >= today,
                )
                .distinct()
            )
        ).scalars().all()
        valid = sorted({d for d in exp_rows if d is not None and d >= today})
        return valid[0] if valid else None

    async def ensure_expiry2_subscribed(self, db: AsyncSession) -> int:
        """
        Subscribe NIFTY Expiry 2 CE/PE contracts on the existing Zebu WebSocket
        without disturbing existing scanner subscriptions.
        """
        if not self.broker.ws_client.is_connected:
            return 0
        today = datetime.now(IST).date()
        exp_rows = (
            await db.execute(
                select(InstrumentRecord.expiry_date)
                .where(
                    InstrumentRecord.underlying == UNDERLYING_SYMBOL,
                    InstrumentRecord.option_type.in_(("CE", "PE")),
                    InstrumentRecord.expiry_date.is_not(None),
                    InstrumentRecord.expiry_date >= today,
                )
                .distinct()
            )
        ).scalars().all()
        expiry_2 = select_second_upcoming_expiry([d for d in exp_rows if d is not None], today=today)
        if expiry_2 is None:
            return 0
        spot_q = self.broker.quote_cache.get_by_token("NSE|26000")
        spot = spot_q.ltp if (spot_q and spot_q.ltp and spot_q.ltp > 0) else None
        contracts = list(
            (
                await db.execute(
                    select(InstrumentRecord).where(
                        InstrumentRecord.underlying == UNDERLYING_SYMBOL,
                        InstrumentRecord.option_type.in_(("CE", "PE")),
                        InstrumentRecord.expiry_date == expiry_2,
                    )
                )
            )
            .scalars()
            .all()
        )
        if spot is not None:
            contracts = [c for c in contracts if c.strike is not None and abs(float(c.strike) - spot) <= 1000.0]
        tokens = to_subscription_tokens(contracts)
        if tokens:
            await self.broker.ws_client.subscribe(tokens)
        return len(tokens)

    # ------------------------------------------------------------------
    # Config & State Persistence Helpers
    # ------------------------------------------------------------------

    async def get_or_create_config(self, db: AsyncSession) -> Auto390ConfigRecord:
        cfg = (await db.execute(select(Auto390ConfigRecord).limit(1))).scalar_one_or_none()
        if cfg is None:
            cfg = Auto390ConfigRecord(
                enabled=False,
                execution_mode="PAPER",
                base_lots=1,
                product="NRML",
                freeze_qty_units=1800,
                target_exit_cushion=1.0,
                averaging_buffer=5.0,
            )
            db.add(cfg)
            await db.commit()
            await db.refresh(cfg)
        return cfg

    async def get_or_create_leg(self, db: AsyncSession, side: str) -> Auto390LegStateRecord:
        norm_side = side.upper()
        if norm_side not in SIDES:
            raise ValueError(f"Invalid option side: {side}")
        leg = (
            await db.execute(
                select(Auto390LegStateRecord).where(Auto390LegStateRecord.side == norm_side).limit(1)
            )
        ).scalar_one_or_none()
        if leg is None:
            leg = Auto390LegStateRecord(
                side=norm_side,
                status="SEARCHING",
                averaging_stage=0,
                stop_loss_active=False,
                stop_loss_price=STOP_LOSS_PRICE,
            )
            db.add(leg)
            await db.commit()
            await db.refresh(leg)
        return leg

    async def update_config(
        self,
        db: AsyncSession,
        *,
        base_lots: Optional[int] = None,
        execution_mode: Optional[str] = None,
        product: Optional[str] = None,
        freeze_qty_units: Optional[int] = None,
        target_exit_cushion: Optional[float] = None,
        averaging_buffer: Optional[float] = None,
    ) -> Auto390ConfigRecord:
        cfg = await self.get_or_create_config(db)
        if base_lots is not None:
            cfg.base_lots = max(1, int(base_lots))
        if execution_mode is not None and execution_mode.upper() in ("PAPER", "LIVE"):
            cfg.execution_mode = execution_mode.upper()
        if product is not None and product.upper() in ("NRML", "MIS"):
            cfg.product = product.upper()
        if freeze_qty_units is not None:
            cfg.freeze_qty_units = max(65, int(freeze_qty_units))
        if target_exit_cushion is not None:
            cfg.target_exit_cushion = max(0.0, float(target_exit_cushion))
        if averaging_buffer is not None:
            cfg.averaging_buffer = max(0.0, float(averaging_buffer))
        await db.commit()
        await db.refresh(cfg)
        return cfg

    async def set_enabled(self, db: AsyncSession, enabled: bool) -> Auto390ConfigRecord:
        cfg = await self.get_or_create_config(db)
        if enabled:
            if cfg.execution_mode == "LIVE":
                session = await self.auth.get_active_session(db)
                if session is None:
                    raise ValueError(
                        "Connect a dedicated Zebu MYNT account inside NIFTY 390 (40%) before starting LIVE mode."
                    )
                # Hard block: never allow both 40% and ₹800 LIVE on the exact same Zebu Client ID
                from app.models.db_models import N390800ConfigRecord

                other_cfg = (await db.execute(select(N390800ConfigRecord).limit(1))).scalar_one_or_none()
                if other_cfg and other_cfg.enabled and other_cfg.execution_mode == "LIVE":
                    other_auth = ZebuAuthService(settings=self.settings, broker_name="zebu_auto_800")
                    other_sess = await other_auth.get_active_session(db)
                    if other_sess is not None and other_sess.user_id.strip().upper() == session.user_id.strip().upper():
                        raise ValueError(
                            f"Cannot run both NIFTY 390 (40%) and NIFTY 390 (₹800) LIVE on the same Zebu account "
                            f"({mask_user_id(session.user_id)}). Connect a different Zebu account in one box first."
                        )
                await self.reconcile_with_broker(db)
            await self.ensure_expiry2_subscribed(db)
        cfg.enabled = bool(enabled)
        await db.commit()
        await db.refresh(cfg)
        return cfg

    # ------------------------------------------------------------------
    # Background Loop Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._monitor_loop(), name="nifty-390-auto-engine")
        logger.info("Started isolated NIFTY 390 Averaging Strategy engine loop")

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        logger.info("Stopped isolated NIFTY 390 Averaging Strategy engine loop")

    async def _monitor_loop(self) -> None:
        from app.database.session import get_session_factory

        while self._running:
            try:
                await asyncio.sleep(1.0)
                async with get_session_factory()() as db:
                    cfg = await self.get_or_create_config(db)
                    if not cfg.enabled:
                        continue
                    await self.evaluate_cycle(db)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("NIFTY 390 Auto monitor cycle error: %s", exc)

    # ------------------------------------------------------------------
    # Startup & Broker Reconciliation (Part 13)
    # ------------------------------------------------------------------

    async def connect_account(
        self,
        db: AsyncSession,
        *,
        user_id: str,
        password: str,
        factor2: Optional[str] = None,
        totp_secret: Optional[str] = None,
        vendor_code: str,
        api_secret: str,
        imei: Optional[str] = None,
    ) -> dict[str, Any]:
        account = await self.auth.login(
            db,
            user_id=user_id,
            password=password,
            factor2=factor2,
            totp_secret=totp_secret,
            vendor_code=vendor_code,
            api_secret=api_secret,
            imei=imei,
        )
        return {
            "connected": True,
            "user_id_masked": account.user_id_masked,
            "expires_at": account.token_expires_at.isoformat() if account.token_expires_at else None,
        }

    async def use_main_account(self, db: AsyncSession) -> dict[str, Any]:
        account = await self.auth.clone_session_from(db)
        return {
            "connected": True,
            "user_id_masked": account.user_id_masked,
            "expires_at": account.token_expires_at.isoformat() if account.token_expires_at else None,
        }

    async def disconnect_account(self, db: AsyncSession) -> None:
        cfg = await self.get_or_create_config(db)
        if cfg.execution_mode == "LIVE" and cfg.enabled:
            cfg.enabled = False
        await self.auth.disconnect(db)
        await db.commit()

    async def reconcile_with_broker(self, db: AsyncSession) -> dict[str, Any]:
        """
        Compare persisted CE & PE leg states against live Zebu PositionBook and OrderBook.
        Resolves any UNCERTAIN orders and flags mismatches as RECONCILIATION_REQUIRED
        so duplicate or blind orders are never submitted.
        """
        cfg = await self.get_or_create_config(db)
        session = await self.auth.get_active_session(db)
        report: dict[str, Any] = {
            "mode": cfg.execution_mode,
            "broker_connected": session is not None,
            "broker_user_id_masked": mask_user_id(session.user_id) if session is not None else None,
            "legs": {},
        }

        if cfg.execution_mode != "LIVE":
            self._reconciled = True
            for side in SIDES:
                leg = await self.get_or_create_leg(db, side)
                report["legs"][side] = {"status": leg.status, "matched": True}
            return report

        if session is None:
            self._reconciled = False
            for side in SIDES:
                leg = await self.get_or_create_leg(db, side)
                report["legs"][side] = {"status": leg.status, "matched": False, "reason": "No active Zebu session"}
            return report

        broker_positions = await self.order_client.get_positions(session=session)
        broker_orders = await self.order_client.get_order_book(session=session)

        pos_by_sym: dict[str, int] = {}
        for p in broker_positions:
            tsym = str(p.get("tsym") or "")
            if tsym:
                pos_by_sym[tsym] = pos_by_sym.get(tsym, 0) + int(p.get("netqty") or 0)

        ord_by_id: dict[str, dict[str, Any]] = {
            str(o.get("norenordno")): o for o in broker_orders if o.get("norenordno")
        }

        # Reconcile any UNCERTAIN / OPEN orders against broker OrderBook
        open_ord_rows = list(
            (
                await db.execute(
                    select(Auto390OrderRecord).where(
                        Auto390OrderRecord.mode == "LIVE",
                        Auto390OrderRecord.status.in_(("UNCERTAIN", "SUBMITTED", "ACCEPTED", "OPEN", "PARTIAL")),
                    )
                )
            )
            .scalars()
            .all()
        )
        for rec in open_ord_rows:
            if rec.broker_order_id and rec.broker_order_id in ord_by_id:
                bo = ord_by_id[rec.broker_order_id]
                st = str(bo.get("status") or "").upper()
                rec.filled_qty = int(bo.get("fillshares") or 0)
                rec.remaining_qty = max(0, rec.intended_qty - rec.filled_qty)
                if float(bo.get("avgprc") or 0.0) > 0:
                    rec.avg_fill_price = float(bo["avgprc"])
                rec.status = (
                    "COMPLETE"
                    if st == "COMPLETE"
                    else ("CANCELLED" if st in ("CANCELED", "CANCELLED") else ("REJECTED" if st == "REJECTED" else "OPEN"))
                )
            elif rec.status == "UNCERTAIN":
                # Check if broker OrderBook contains a matching remarks + tsym + qty order
                match = next(
                    (
                        o
                        for o in broker_orders
                        if str(o.get("tsym")) == rec.trading_symbol
                        and int(o.get("qty") or 0) == rec.intended_qty
                        and str(o.get("trantype")) == rec.trantype
                    ),
                    None,
                )
                if match is not None:
                    rec.broker_order_id = str(match.get("norenordno"))
                    rec.filled_qty = int(match.get("fillshares") or 0)
                    rec.remaining_qty = max(0, rec.intended_qty - rec.filled_qty)
                    rec.status = str(match.get("status") or "OPEN").upper()

        all_ok = True
        for side in SIDES:
            leg = await self.get_or_create_leg(db, side)
            # Reconcile pending orders across restarts so no duplicate orders are ever placed
            if leg.status in ("ENTRY_PENDING", "STAGE_1_PENDING", "STAGE_2_PENDING") and leg.active_entry_group_id:
                g_sum = await self.executor.summarize_group(db, leg.active_entry_group_id)
                if g_sum.status == "UNCERTAIN":
                    leg.status = "RECONCILIATION_REQUIRED"
                    leg.reconciliation_note = (
                        f"Pending order group {leg.active_entry_group_id} has UNCERTAIN broker status after restart."
                    )
                    all_ok = False
                elif g_sum.status in ("REJECTED", "CANCELLED") and g_sum.filled_qty == 0:
                    if leg.status == "ENTRY_PENDING":
                        self._reset_leg_to_searching(leg)
                    else:
                        leg.status = "STAGE_0" if leg.status == "STAGE_1_PENDING" else "STAGE_1"
                        leg.active_entry_group_id = None
                elif g_sum.status == "COMPLETE" and g_sum.filled_qty > 0:
                    if leg.status == "ENTRY_PENDING":
                        fill_px = g_sum.avg_fill_price or INITIAL_ENTRY_PRICE
                        leg.entry_price = fill_px
                        leg.entry_qty_units = g_sum.filled_qty
                        leg.total_qty_units = g_sum.filled_qty
                        leg.total_lots = g_sum.filled_qty // max(1, leg.lot_size)
                        leg.total_cost_value = round(g_sum.filled_qty * fill_px, 6)
                        leg.avg_price = round(fill_px, 4)
                        leg.averaging_stage = 0
                        leg.stop_loss_active = False
                        theo, exec_tgt = compute_targets(
                            leg.avg_price, tick_size=leg.tick_size, exit_cushion=cfg.target_exit_cushion
                        )
                        leg.theoretical_target = theo
                        leg.executable_target = exec_tgt
                        leg.status = "STAGE_0"
                        leg.active_entry_group_id = None
                    else:
                        stage_num = 1 if leg.status == "STAGE_1_PENDING" else 2
                        new_qty, new_cost, new_avg = compute_weighted_average(
                            leg.total_qty_units,
                            leg.total_cost_value,
                            g_sum.filled_qty,
                            g_sum.avg_fill_price or 0.0,
                        )
                        leg.total_qty_units = new_qty
                        leg.total_lots = new_qty // max(1, leg.lot_size)
                        leg.total_cost_value = new_cost
                        leg.avg_price = new_avg
                        leg.averaging_stage = stage_num
                        leg.stop_loss_active = stage_num >= 2
                        theo, exec_tgt = compute_targets(
                            new_avg, tick_size=leg.tick_size, exit_cushion=cfg.target_exit_cushion
                        )
                        leg.theoretical_target = theo
                        leg.executable_target = exec_tgt
                        leg.status = f"STAGE_{stage_num}"
                        leg.active_entry_group_id = None

            if leg.status in ("STAGE_0", "STAGE_1", "STAGE_2") and leg.trading_symbol:
                broker_qty = pos_by_sym.get(leg.trading_symbol, 0)
                if broker_qty != leg.total_qty_units:
                    leg.status = "RECONCILIATION_REQUIRED"
                    leg.reconciliation_note = (
                        f"Broker netqty ({broker_qty}) != persisted qty ({leg.total_qty_units}) "
                        f"for {leg.trading_symbol}. Verify before resuming."
                    )
                    all_ok = False
                    report["legs"][side] = {
                        "status": leg.status,
                        "matched": False,
                        "broker_qty": broker_qty,
                        "local_qty": leg.total_qty_units,
                    }
                    continue
                # Broker qty matches local qty: ensure resting target SELL LIMIT exists without duplicating
                has_live_broker_sell = any(
                    str(o.get("tsym")) == leg.trading_symbol
                    and str(o.get("trantype") or "").upper() == "S"
                    and str(o.get("status") or "").upper() in ("OPEN", "PENDING", "TRIGGER_PENDING")
                    for o in broker_orders
                )
                if not has_live_broker_sell and leg.total_lots > 0 and leg.executable_target:
                    # Covers crash-between-cancel-and-place AND expired overnight NSE DAY target order
                    leg.active_target_group_id = None
                    await self._place_or_replace_target_order(db, cfg=cfg, leg=leg, session=session)
            report["legs"][side] = {"status": leg.status, "matched": leg.status != "RECONCILIATION_REQUIRED"}

        await db.commit()
        self._reconciled = all_ok
        report["reconciled"] = all_ok
        return report

    # ------------------------------------------------------------------
    # Expiry 2 Candidate Resolution (NIFTY ONLY)
    # ------------------------------------------------------------------

    async def get_nifty_expiry2_candidates(
        self,
        db: AsyncSession,
        *,
        side: str,
        today: date,
    ) -> tuple[Optional[date], list[StrikeCandidate]]:
        """
        Query instruments_cache for NIFTY options strictly on Expiry 2
        (second upcoming weekly expiry) and attach live LTP/Open from QuoteStateCache.
        """
        exp_rows = (
            await db.execute(
                select(InstrumentRecord.expiry_date)
                .where(
                    InstrumentRecord.underlying == UNDERLYING_SYMBOL,
                    InstrumentRecord.option_type.in_(("CE", "PE")),
                    InstrumentRecord.expiry_date.is_not(None),
                    InstrumentRecord.expiry_date >= today,
                )
                .distinct()
            )
        ).scalars().all()
        valid_expiries = [d for d in exp_rows if d is not None]
        expiry_2 = select_second_upcoming_expiry(valid_expiries, today=today)
        if expiry_2 is None:
            return (None, [])

        contracts = list(
            (
                await db.execute(
                    select(InstrumentRecord).where(
                        InstrumentRecord.underlying == UNDERLYING_SYMBOL,
                        InstrumentRecord.option_type == side.upper(),
                        InstrumentRecord.expiry_date == expiry_2,
                    )
                )
            )
            .scalars()
            .all()
        )
        candidates: list[StrikeCandidate] = []
        for c in contracts:
            if c.strike is None or c.expiry_date is None:
                continue
            q = self.broker.quote_cache.get(c.exchange, c.token)
            if q is None or q.ltp is None or q.ltp <= 0:
                continue
            candidates.append(
                StrikeCandidate(
                    exchange=c.exchange,
                    token=c.token,
                    trading_symbol=c.trading_symbol,
                    expiry_date=c.expiry_date,
                    strike=float(c.strike),
                    option_type=side.upper(),
                    lot_size=max(1, int(c.lot_size)),
                    tick_size=float(c.tick_size or 0.05),
                    ltp=float(q.ltp),
                    open_price=float(q.open) if (q.open is not None and q.open > 0) else None,
                )
            )
        return (expiry_2, candidates)

    # ------------------------------------------------------------------
    # Core Independent Per-Side Evaluation Cycle
    # ------------------------------------------------------------------

    async def evaluate_cycle(
        self,
        db: AsyncSession,
        *,
        now_ist: Optional[datetime] = None,
        is_market_open_tick: bool = False,
    ) -> dict[str, Any]:
        """
        Run one deterministic evaluation pass independently for NIFTY CE and NIFTY PE.
        Accepts injectable `now_ist` and `is_market_open_tick` for exact unit testing.
        """
        cfg = await self.get_or_create_config(db)
        scanner_cfg = await get_or_create_scanner_config(db)
        buy_buffer = max(0.0, float(scanner_cfg.buffer))
        hold_seconds = max(1, int(scanner_cfg.hold_seconds))
        ist_now = to_ist(now_ist)
        self._last_tick_at = ist_now

        session: Optional[ZebuSession] = None
        if cfg.execution_mode == "LIVE":
            session = await self.auth.get_active_session(db)
            if session is None:
                logger.warning("NIFTY 390 Auto paused: Zebu MYNT session expired/disconnected")
                return {"skipped": "broker_not_authenticated"}

        async with self._eval_lock:
            results: dict[str, Any] = {}
            for side in SIDES:
                results[side] = await self._evaluate_leg(
                    db,
                    cfg=cfg,
                    side=side,
                    session=session,
                    now_ist=ist_now,
                    buy_buffer=buy_buffer,
                    hold_seconds=hold_seconds,
                    is_market_open_tick=is_market_open_tick,
                )
            return results

    async def _evaluate_leg(
        self,
        db: AsyncSession,
        *,
        cfg: Auto390ConfigRecord,
        side: str,
        session: Optional[ZebuSession],
        now_ist: datetime,
        buy_buffer: float = 5.0,
        hold_seconds: int = 60,
        is_market_open_tick: bool = False,
    ) -> dict[str, Any]:
        leg = await self.get_or_create_leg(db, side)
        today = now_ist.date()
        now_utc = now_ist.astimezone(timezone.utc)

        # Unlock daily gate on the next trading day
        if leg.status == "CLOSED_TODAY" and leg.locked_until_next_day is not None and today > leg.locked_until_next_day:
            self._reset_leg_to_searching(leg)
            await db.commit()

        if leg.status in ("RECONCILIATION_REQUIRED", "CLOSED_TODAY"):
            return {"side": side, "status": leg.status}

        # Refresh live LTP for attached contract if any
        ltp: Optional[float] = None
        open_px: Optional[float] = None
        if leg.exchange and leg.token:
            q = self.broker.quote_cache.get(leg.exchange, leg.token)
            if q is not None and q.ltp is not None and q.ltp > 0:
                ltp = float(q.ltp)
                open_px = float(q.open) if (q.open is not None and q.open > 0) else None
                leg.last_ltp = ltp

        # Helper to check 60s buffer validity window
        def _buffer_expired() -> bool:
            if leg.buffer_window_started_at is None:
                return False
            started = leg.buffer_window_started_at
            if started.tzinfo is None:
                started = started.replace(tzinfo=timezone.utc)
            return (now_utc - started).total_seconds() > hold_seconds

        # 1. Handle ENTRY_PENDING (resting BUY LIMIT within ₹385-₹395, 60s validity window)
        if leg.status == "ENTRY_PENDING" and leg.active_entry_group_id:
            summary = await self.executor.poll_group_status(
                db,
                order_group_id=leg.active_entry_group_id,
                mode=cfg.execution_mode,
                session=session,
                current_ltp=ltp,
            )
            if summary.status == "COMPLETE" and summary.filled_qty > 0:
                fill_px = summary.avg_fill_price or INITIAL_ENTRY_PRICE
                leg.entry_price = fill_px
                leg.entry_qty_units = summary.filled_qty
                leg.total_qty_units = summary.filled_qty
                leg.total_lots = summary.filled_qty // max(1, leg.lot_size)
                leg.total_cost_value = round(summary.filled_qty * fill_px, 6)
                leg.avg_price = round(fill_px, 4)
                leg.averaging_stage = 0
                leg.stop_loss_active = False
                leg.buffer_window_started_at = None
                theo, exec_tgt = compute_targets(
                    leg.avg_price,
                    tick_size=leg.tick_size,
                    exit_cushion=cfg.target_exit_cushion,
                )
                leg.theoretical_target = theo
                leg.executable_target = exec_tgt
                leg.status = "STAGE_0"
                leg.active_entry_group_id = None
                leg.opened_at = now_utc
                leg.last_trade_date = today
                await db.commit()
                await self._place_or_replace_target_order(db, cfg=cfg, leg=leg, session=session)
                return {"side": side, "status": leg.status, "event": "ENTRY_FILLED"}

            if summary.status in ("REJECTED", "CANCELLED"):
                self._reset_leg_to_searching(leg)
                await db.commit()
                return {"side": side, "status": leg.status, "event": "ENTRY_REJECTED_OR_CANCELLED"}

            # Cancel if 60s BUY buffer window expired OR past 15:15 IST while unfilled
            if (_buffer_expired() or not is_fresh_entry_allowed_time(now_ist)) and summary.filled_qty == 0:
                cancel_res = await self.executor.cancel_group_orders(
                    db,
                    order_group_id=leg.active_entry_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                )
                if cancel_res.status == "COMPLETE" and cancel_res.filled_qty > 0:
                    # Cancel-vs-fill race: actually filled! Advance cleanly to STAGE_0
                    fill_px = cancel_res.avg_fill_price or INITIAL_ENTRY_PRICE
                    leg.entry_price = fill_px
                    leg.entry_qty_units = cancel_res.filled_qty
                    leg.total_qty_units = cancel_res.filled_qty
                    leg.total_lots = cancel_res.filled_qty // max(1, leg.lot_size)
                    leg.total_cost_value = round(cancel_res.filled_qty * fill_px, 6)
                    leg.avg_price = round(fill_px, 4)
                    leg.averaging_stage = 0
                    leg.stop_loss_active = False
                    leg.buffer_window_started_at = None
                    theo, exec_tgt = compute_targets(
                        leg.avg_price, tick_size=leg.tick_size, exit_cushion=cfg.target_exit_cushion
                    )
                    leg.theoretical_target = theo
                    leg.executable_target = exec_tgt
                    leg.status = "STAGE_0"
                    leg.active_entry_group_id = None
                    leg.opened_at = now_utc
                    leg.last_trade_date = today
                    await db.commit()
                    await self._place_or_replace_target_order(db, cfg=cfg, leg=leg, session=session)
                    return {"side": side, "status": leg.status, "event": "ENTRY_FILLED_IN_CANCEL_RACE"}
                if cancel_res.status == "UNCERTAIN":
                    leg.status = "RECONCILIATION_REQUIRED"
                    leg.reconciliation_note = "Entry order cancel status UNCERTAIN; reconcile before continuing."
                    await db.commit()
                    return {"side": side, "status": leg.status, "event": "ENTRY_CANCEL_UNCERTAIN"}

                reason_ev = "ENTRY_BUFFER_60S_TIMEOUT" if _buffer_expired() else "ENTRY_CANCELLED_AFTER_315"
                self._reset_leg_to_searching(leg)
                await db.commit()
                return {"side": side, "status": leg.status, "event": reason_ev}

            await db.commit()
            return {"side": side, "status": leg.status}

        # 2. Handle STAGE_1_PENDING / STAGE_2_PENDING (averaging orders in flight)
        if leg.status in ("STAGE_1_PENDING", "STAGE_2_PENDING") and leg.active_entry_group_id:
            target_stage = 1 if leg.status == "STAGE_1_PENDING" else 2
            summary = await self.executor.poll_group_status(
                db,
                order_group_id=leg.active_entry_group_id,
                mode=cfg.execution_mode,
                session=session,
                current_ltp=ltp,
            )
            # Guard: do NOT fire Market BUY for remaining lots if premium already crashed <= ₹75 SL
            if summary.status == "PARTIAL" and summary.remaining_qty > 0 and (ltp is None or ltp > STOP_LOSS_PRICE):
                confirmed_orig, mkt_rem = await self.executor.complete_partial_group_at_market(
                    db,
                    order_group_id=leg.active_entry_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                    lot_size=leg.lot_size,
                    freeze_qty_units=cfg.freeze_qty_units,
                    product=cfg.product,
                    current_ltp=ltp,
                )
                if confirmed_orig.status == "UNCERTAIN":
                    leg.status = "RECONCILIATION_REQUIRED"
                    leg.reconciliation_note = "Averaging partial cancel UNCERTAIN; reconcile before MKT completion."
                    await db.commit()
                    return {"side": side, "status": leg.status, "event": f"STAGE_{target_stage}_UNCERTAIN"}

                mkt_filled = mkt_rem.filled_qty if mkt_rem else 0
                mkt_px = (mkt_rem.avg_fill_price if mkt_rem else None) or (ltp or 0.0)
                total_added_qty = confirmed_orig.filled_qty + mkt_filled
                total_added_cost = (confirmed_orig.filled_qty * (confirmed_orig.avg_fill_price or 0.0)) + (
                    mkt_filled * mkt_px
                )
                if total_added_qty > 0:
                    avg_add_px = total_added_cost / total_added_qty
                    leg.buffer_window_started_at = None
                    await self._finalize_averaging_stage(
                        db,
                        cfg=cfg,
                        leg=leg,
                        session=session,
                        stage=target_stage,
                        added_qty=total_added_qty,
                        added_price=avg_add_px,
                    )
                    return {"side": side, "status": leg.status, "event": f"STAGE_{target_stage}_PARTIAL_COMPLETED_MKT"}

            if summary.status == "COMPLETE" and summary.filled_qty > 0:
                leg.buffer_window_started_at = None
                await self._finalize_averaging_stage(
                    db,
                    cfg=cfg,
                    leg=leg,
                    session=session,
                    stage=target_stage,
                    added_qty=summary.filled_qty,
                    added_price=summary.avg_fill_price or (ltp or 0.0),
                )
                return {"side": side, "status": leg.status, "event": f"STAGE_{target_stage}_FILLED"}

            if summary.status in ("REJECTED", "CANCELLED") or (_buffer_expired() and summary.filled_qty == 0):
                if summary.status not in ("REJECTED", "CANCELLED"):
                    cancel_res = await self.executor.cancel_group_orders(
                        db,
                        order_group_id=leg.active_entry_group_id,
                        mode=cfg.execution_mode,
                        session=session,
                    )
                    if cancel_res.status == "COMPLETE" and cancel_res.filled_qty > 0:
                        leg.buffer_window_started_at = None
                        await self._finalize_averaging_stage(
                            db,
                            cfg=cfg,
                            leg=leg,
                            session=session,
                            stage=target_stage,
                            added_qty=cancel_res.filled_qty,
                            added_price=cancel_res.avg_fill_price or (ltp or 0.0),
                        )
                        return {"side": side, "status": leg.status, "event": f"STAGE_{target_stage}_FILLED_IN_CANCEL_RACE"}
                    if cancel_res.status == "UNCERTAIN":
                        leg.status = "RECONCILIATION_REQUIRED"
                        leg.reconciliation_note = f"Stage {target_stage} cancel UNCERTAIN; reconcile before resuming."
                        await db.commit()
                        return {"side": side, "status": leg.status, "event": f"STAGE_{target_stage}_UNCERTAIN"}

                # Revert safely to previous active stage without losing existing position
                leg.status = "STAGE_0" if target_stage == 1 else "STAGE_1"
                leg.active_entry_group_id = None
                leg.buffer_window_started_at = None
                await db.commit()
                await self._place_or_replace_target_order(db, cfg=cfg, leg=leg, session=session)
                return {
                    "side": side,
                    "status": leg.status,
                    "event": f"STAGE_{target_stage}_TIMEOUT_OR_REJECTED",
                }

            return {"side": side, "status": leg.status}

        # 3. Handle EXIT_PENDING (SL / Expiry / Gap / Target exit in flight)
        if leg.status == "EXIT_PENDING" and leg.active_exit_group_id:
            summary = await self.executor.poll_group_status(
                db,
                order_group_id=leg.active_exit_group_id,
                mode=cfg.execution_mode,
                session=session,
                current_ltp=ltp,
            )
            if summary.status == "COMPLETE" and summary.filled_qty > 0:
                exit_px = summary.avg_fill_price or (ltp or leg.avg_price or 0.0)
                reason = leg.reconciliation_note or "Exit"
                allow_reentry = (
                    reason.startswith("Target hit") or reason.startswith("Stop-loss hit")
                ) and self._can_reenter_after_target(leg, now_ist)
                await self._record_trade_closure(
                    db,
                    cfg=cfg,
                    leg=leg,
                    exit_price=exit_px,
                    exit_reason=reason,
                    now_ist=now_ist,
                    allow_same_day_reentry=allow_reentry,
                )
                return {"side": side, "status": leg.status, "event": "EXIT_COMPLETE"}
            return {"side": side, "status": leg.status}

        # 4. SEARCHING: look for fresh ₹390 entry within existing ±₹5 buffer (₹385-₹395) on NIFTY Expiry 2
        if leg.status == "SEARCHING":
            if not is_fresh_entry_allowed_time(now_ist):
                return {"side": side, "status": "SEARCHING", "note": "Outside fresh entry window (09:15-15:15 IST)"}
            expiry_2, candidates = await self.get_nifty_expiry2_candidates(db, side=side, today=today)
            if expiry_2 is None or not candidates:
                return {"side": side, "status": "SEARCHING", "note": "Waiting for Expiry 2 quotes"}

            # Reuse existing website ±buffer rule (₹385–₹395); never chase above ₹395 or below ₹385
            in_buffer = [c for c in candidates if is_within_buy_buffer(c.ltp, INITIAL_ENTRY_PRICE, buy_buffer)]
            chosen = select_simultaneous_390_candidate(in_buffer)
            if chosen is None:
                return {"side": side, "status": "SEARCHING", "expiry": expiry_2.isoformat()}

            limit_px = compute_buy_limit_in_buffer(
                chosen.ltp,
                INITIAL_ENTRY_PRICE,
                buffer=buy_buffer,
                tick_size=chosen.tick_size,
            )

            # Lock contract & submit BUY LIMIT strictly within permitted buffer (never above ₹395)
            leg.exchange = chosen.exchange
            leg.token = chosen.token
            leg.trading_symbol = chosen.trading_symbol
            leg.expiry_date = chosen.expiry_date
            leg.strike = chosen.strike
            leg.lot_size = chosen.lot_size
            leg.tick_size = chosen.tick_size
            leg.base_lots_locked = cfg.base_lots
            leg.last_ltp = chosen.ltp
            leg.buffer_window_started_at = now_utc

            summary = await self.executor.submit_group_order(
                db,
                mode=cfg.execution_mode,
                session=session,
                side=side,
                purpose="ENTRY",
                exchange=chosen.exchange,
                trading_symbol=chosen.trading_symbol,
                trantype="B",
                order_type="LMT",
                total_lots=cfg.base_lots,
                lot_size=chosen.lot_size,
                freeze_qty_units=cfg.freeze_qty_units,
                limit_price=limit_px,
                tick_size=chosen.tick_size,
                product=cfg.product,
            )
            leg.active_entry_group_id = summary.order_group_id
            leg.status = "ENTRY_PENDING"
            await db.commit()

            if summary.status == "COMPLETE" and summary.filled_qty > 0:
                return await self._evaluate_leg(
                    db,
                    cfg=cfg,
                    side=side,
                    session=session,
                    now_ist=now_ist,
                    buy_buffer=buy_buffer,
                    hold_seconds=hold_seconds,
                )
            return {"side": side, "status": leg.status, "symbol": chosen.trading_symbol, "event": "ENTRY_SUBMITTED"}

        # 5. ACTIVE POSITION MONITORING (STAGE_0, STAGE_1, STAGE_2)
        if leg.status in ("STAGE_0", "STAGE_1", "STAGE_2"):
            if not is_averaging_or_exit_allowed_time(now_ist):
                return {"side": side, "status": leg.status, "note": "Carry-forward / market closed"}

            # 5a. Check Expiry-Day 3:29 PM mandatory exit first (contract's own expiry date)
            if is_expiry_exit_time(now_ist, leg.expiry_date):
                return await self._trigger_immediate_exit(
                    db,
                    cfg=cfg,
                    leg=leg,
                    session=session,
                    now_ist=now_ist,
                    purpose="EXPIRY_EXIT",
                    reason="Expiry day 3:29 PM exit",
                    current_ltp=ltp,
                )

            # 5b. STRICT IMMEDIATE TARGET EXIT (Section 2: NO candle wait, NO 60s buffer, ALWAYS before averaging)
            if leg.active_target_group_id:
                t_sum = await self.executor.poll_group_status(
                    db,
                    order_group_id=leg.active_target_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                    current_ltp=ltp,
                )
                if t_sum.status == "COMPLETE" and t_sum.filled_qty > 0:
                    exit_px = t_sum.avg_fill_price or (leg.executable_target or ltp or 0.0)
                    allow_reentry = self._can_reenter_after_target(leg, now_ist)
                    await self._record_trade_closure(
                        db,
                        cfg=cfg,
                        leg=leg,
                        exit_price=exit_px,
                        exit_reason=f"Target hit (Stage {leg.averaging_stage})",
                        now_ist=now_ist,
                        allow_same_day_reentry=allow_reentry,
                    )
                    return {"side": side, "status": leg.status, "event": "TARGET_HIT"}

            if ltp is None or ltp <= 0:
                return {"side": side, "status": leg.status}

            # If live tick >= executable_target and resting limit order didn't fill yet, initiate immediate exit
            if leg.executable_target is not None and ltp >= leg.executable_target:
                allow_reentry = self._can_reenter_after_target(leg, now_ist)
                return await self._trigger_immediate_exit(
                    db,
                    cfg=cfg,
                    leg=leg,
                    session=session,
                    now_ist=now_ist,
                    purpose="TARGET_EXIT",
                    reason=f"Target hit (Stage {leg.averaging_stage})",
                    current_ltp=ltp,
                    allow_same_day_reentry=allow_reentry,
                )

            # 5c. STRICT <= ₹75 STOP-LOSS EXIT (ONLY exits SL when price touches <= ₹75; NEVER exits SL above ₹75!)
            if ltp <= STOP_LOSS_PRICE:
                return await self._trigger_immediate_exit(
                    db,
                    cfg=cfg,
                    leg=leg,
                    session=session,
                    now_ist=now_ist,
                    purpose="SL_EXIT",
                    reason="Stop-loss hit (<= ₹75)" if ltp >= STOP_LOSS_PRICE else f"Stop-loss hit (<= ₹75 @ ₹{ltp:.2f})",
                    current_ltp=ltp,
                    allow_same_day_reentry=self._can_reenter_after_target(leg, now_ist),
                )

            gap_px = open_px if (is_market_open_tick and open_px is not None) else ltp

            # 5f. Stage 1 Averaging: ₹85.00–₹195.00 (no averaging between ₹75 and ₹85 until it reaches ₹85)
            stage1_triggered = (SECOND_AVG_TRIGGER_PRICE - buy_buffer - 1e-9) <= ltp <= (FIRST_AVG_TRIGGER_PRICE + buy_buffer + 1e-9)
            if leg.status == "STAGE_0" and stage1_triggered:
                if leg.active_target_group_id:
                    cancel_t = await self.executor.cancel_group_orders(
                        db,
                        order_group_id=leg.active_target_group_id,
                        mode=cfg.execution_mode,
                        session=session,
                    )
                    leg.active_target_group_id = None
                    if cancel_t.status == "COMPLETE" and cancel_t.filled_qty > 0:
                        await self._record_trade_closure(
                            db,
                            cfg=cfg,
                            leg=leg,
                            exit_price=cancel_t.avg_fill_price or (leg.executable_target or ltp),
                            exit_reason="Target hit (Stage 0)",
                            now_ist=now_ist,
                            allow_same_day_reentry=self._can_reenter_after_target(leg, now_ist),
                        )
                        return {"side": side, "status": leg.status, "event": "TARGET_HIT_DURING_CANCEL"}

                avg1_lots = stage_lots_for_base(leg.base_lots_locked, 1)
                avg_px = compute_buy_limit_in_buffer(
                    gap_px if is_market_open_tick else ltp,
                    FIRST_AVG_TRIGGER_PRICE,
                    buffer=buy_buffer,
                    tick_size=leg.tick_size,
                )
                summary = await self.executor.submit_group_order(
                    db,
                    mode=cfg.execution_mode,
                    session=session,
                    side=side,
                    purpose="AVG_1",
                    exchange=leg.exchange or "NFO",
                    trading_symbol=leg.trading_symbol or "",
                    trantype="B",
                    order_type="LMT",
                    total_lots=avg1_lots,
                    lot_size=leg.lot_size,
                    freeze_qty_units=cfg.freeze_qty_units,
                    limit_price=avg_px,
                    tick_size=leg.tick_size,
                    product=cfg.product,
                    simulated_fill_price=avg_px,
                )
                leg.active_entry_group_id = summary.order_group_id
                leg.buffer_window_started_at = now_utc
                leg.status = "STAGE_1_PENDING"
                await db.commit()
                # Poll immediately so an instantly executable limit fill advances cleanly
                summary = await self.executor.poll_group_status(
                    db,
                    order_group_id=summary.order_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                    current_ltp=ltp,
                )
                if summary.status == "COMPLETE" and summary.filled_qty > 0:
                    leg.buffer_window_started_at = None
                    await self._finalize_averaging_stage(
                        db,
                        cfg=cfg,
                        leg=leg,
                        session=session,
                        stage=1,
                        added_qty=summary.filled_qty,
                        added_price=summary.avg_fill_price or avg_px,
                    )
                    return {"side": side, "status": leg.status, "event": "STAGE_1_FILLED"}
                return {"side": side, "status": leg.status, "event": "STAGE_1_SUBMITTED"}

            # 5g. Stage 2 Averaging: strictly within ±₹5 buffer (₹85–₹95); NO averaging between ₹75 and ₹85
            stage2_triggered = is_within_buy_buffer(ltp, SECOND_AVG_TRIGGER_PRICE, buy_buffer) and ltp > STOP_LOSS_PRICE
            if leg.status == "STAGE_1" and stage2_triggered:
                if leg.active_target_group_id:
                    cancel_t = await self.executor.cancel_group_orders(
                        db,
                        order_group_id=leg.active_target_group_id,
                        mode=cfg.execution_mode,
                        session=session,
                    )
                    leg.active_target_group_id = None
                    if cancel_t.status == "COMPLETE" and cancel_t.filled_qty > 0:
                        await self._record_trade_closure(
                            db,
                            cfg=cfg,
                            leg=leg,
                            exit_price=cancel_t.avg_fill_price or (leg.executable_target or ltp),
                            exit_reason="Target hit (Stage 1)",
                            now_ist=now_ist,
                            allow_same_day_reentry=self._can_reenter_after_target(leg, now_ist),
                        )
                        return {"side": side, "status": leg.status, "event": "TARGET_HIT_DURING_CANCEL"}

                avg2_lots = stage_lots_for_base(leg.base_lots_locked, 2)
                avg_px = compute_buy_limit_in_buffer(
                    ltp,
                    SECOND_AVG_TRIGGER_PRICE,
                    buffer=buy_buffer,
                    tick_size=leg.tick_size,
                )
                summary = await self.executor.submit_group_order(
                    db,
                    mode=cfg.execution_mode,
                    session=session,
                    side=side,
                    purpose="AVG_2",
                    exchange=leg.exchange or "NFO",
                    trading_symbol=leg.trading_symbol or "",
                    trantype="B",
                    order_type="LMT",
                    total_lots=avg2_lots,
                    lot_size=leg.lot_size,
                    freeze_qty_units=cfg.freeze_qty_units,
                    limit_price=avg_px,
                    tick_size=leg.tick_size,
                    product=cfg.product,
                    simulated_fill_price=avg_px,
                )
                leg.active_entry_group_id = summary.order_group_id
                leg.buffer_window_started_at = now_utc
                leg.status = "STAGE_2_PENDING"
                await db.commit()
                summary = await self.executor.poll_group_status(
                    db,
                    order_group_id=summary.order_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                    current_ltp=ltp,
                )
                if summary.status == "COMPLETE" and summary.filled_qty > 0:
                    leg.buffer_window_started_at = None
                    await self._finalize_averaging_stage(
                        db,
                        cfg=cfg,
                        leg=leg,
                        session=session,
                        stage=2,
                        added_qty=summary.filled_qty,
                        added_price=summary.avg_fill_price or avg_px,
                    )
                    return {"side": side, "status": leg.status, "event": "STAGE_2_FILLED"}
                return {"side": side, "status": leg.status, "event": "STAGE_2_SUBMITTED"}

            await db.commit()
            return {"side": side, "status": leg.status}

        return {"side": side, "status": leg.status}

    async def _finalize_averaging_stage(
        self,
        db: AsyncSession,
        *,
        cfg: Auto390ConfigRecord,
        leg: Auto390LegStateRecord,
        session: Optional[ZebuSession],
        stage: int,
        added_qty: int,
        added_price: float,
    ) -> None:
        new_qty, new_cost, new_avg = compute_weighted_average(
            leg.total_qty_units,
            leg.total_cost_value,
            added_qty,
            added_price,
        )
        leg.total_qty_units = new_qty
        leg.total_lots = new_qty // max(1, leg.lot_size)
        leg.total_cost_value = new_cost
        leg.avg_price = new_avg
        leg.averaging_stage = stage
        leg.stop_loss_active = stage >= 2
        theo, exec_tgt = compute_targets(
            new_avg,
            tick_size=leg.tick_size,
            exit_cushion=cfg.target_exit_cushion,
        )
        leg.theoretical_target = theo
        leg.executable_target = exec_tgt
        leg.status = f"STAGE_{stage}"
        leg.active_entry_group_id = None
        await db.commit()
        await self._place_or_replace_target_order(db, cfg=cfg, leg=leg, session=session)

    async def _place_or_replace_target_order(
        self,
        db: AsyncSession,
        *,
        cfg: Auto390ConfigRecord,
        leg: Auto390LegStateRecord,
        session: Optional[ZebuSession],
    ) -> None:
        if leg.active_target_group_id:
            await self.executor.cancel_group_orders(
                db,
                order_group_id=leg.active_target_group_id,
                mode=cfg.execution_mode,
                session=session,
            )
            leg.active_target_group_id = None

        if not leg.executable_target or leg.total_lots <= 0 or not leg.trading_symbol:
            await db.commit()
            return

        t_sum = await self.executor.submit_group_order(
            db,
            mode=cfg.execution_mode,
            session=session,
            side=leg.side,
            purpose="TARGET_EXIT",
            exchange=leg.exchange or "NFO",
            trading_symbol=leg.trading_symbol,
            trantype="S",
            order_type="LMT",
            total_lots=leg.total_lots,
            lot_size=leg.lot_size,
            freeze_qty_units=cfg.freeze_qty_units,
            limit_price=leg.executable_target,
            tick_size=leg.tick_size,
            product=cfg.product,
        )
        leg.active_target_group_id = t_sum.order_group_id
        await db.commit()

    async def _trigger_immediate_exit(
        self,
        db: AsyncSession,
        *,
        cfg: Auto390ConfigRecord,
        leg: Auto390LegStateRecord,
        session: Optional[ZebuSession],
        now_ist: datetime,
        purpose: str,
        reason: str,
        current_ltp: Optional[float],
        allow_same_day_reentry: bool = False,
    ) -> dict[str, Any]:
        # Cancel any resting target SELL LIMIT before sending Market exit (handling fill-during-cancel race)
        remaining_lots_to_exit = leg.total_lots
        if leg.active_target_group_id:
            cancel_t = await self.executor.cancel_group_orders(
                db,
                order_group_id=leg.active_target_group_id,
                mode=cfg.execution_mode,
                session=session,
            )
            leg.active_target_group_id = None
            if cancel_t.status == "UNCERTAIN":
                leg.status = "RECONCILIATION_REQUIRED"
                leg.reconciliation_note = (
                    f"Target order cancel UNCERTAIN before {purpose}; reconcile broker PositionBook to avoid double-sell."
                )
                await db.commit()
                return {"side": leg.side, "status": leg.status, "event": f"{purpose}_CANCEL_UNCERTAIN"}
            if cancel_t.status == "COMPLETE" and cancel_t.filled_qty >= leg.total_qty_units:
                await self._record_trade_closure(
                    db,
                    cfg=cfg,
                    leg=leg,
                    exit_price=cancel_t.avg_fill_price or (current_ltp or leg.avg_price or 0.0),
                    exit_reason=reason,
                    now_ist=now_ist,
                    allow_same_day_reentry=allow_same_day_reentry,
                )
                return {"side": leg.side, "status": leg.status, "event": f"{purpose}_FILLED_BY_RESTING_TARGET"}
            if cancel_t.filled_qty > 0:
                rem_units = max(0, leg.total_qty_units - cancel_t.filled_qty)
                remaining_lots_to_exit = rem_units // max(1, leg.lot_size)
                if remaining_lots_to_exit <= 0:
                    await self._record_trade_closure(
                        db,
                        cfg=cfg,
                        leg=leg,
                        exit_price=cancel_t.avg_fill_price or (current_ltp or leg.avg_price or 0.0),
                        exit_reason=reason,
                        now_ist=now_ist,
                        allow_same_day_reentry=allow_same_day_reentry,
                    )
                    return {"side": leg.side, "status": leg.status, "event": f"{purpose}_FILLED_BY_RESTING_TARGET"}

        summary = await self.executor.submit_group_order(
            db,
            mode=cfg.execution_mode,
            session=session,
            side=leg.side,
            purpose=purpose,
            exchange=leg.exchange or "NFO",
            trading_symbol=leg.trading_symbol or "",
            trantype="S",
            order_type="MKT",
            total_lots=remaining_lots_to_exit,
            lot_size=leg.lot_size,
            freeze_qty_units=cfg.freeze_qty_units,
            tick_size=leg.tick_size,
            product=cfg.product,
            simulated_fill_price=current_ltp,
        )
        leg.active_exit_group_id = summary.order_group_id
        leg.reconciliation_note = reason
        if summary.status == "COMPLETE" and summary.filled_qty > 0:
            exit_px = summary.avg_fill_price or (current_ltp or leg.avg_price or 0.0)
            await self._record_trade_closure(
                db,
                cfg=cfg,
                leg=leg,
                exit_price=exit_px,
                exit_reason=reason,
                now_ist=now_ist,
                allow_same_day_reentry=allow_same_day_reentry,
            )
            return {"side": leg.side, "status": leg.status, "event": purpose}

        leg.status = "EXIT_PENDING"
        await db.commit()
        return {"side": leg.side, "status": leg.status, "event": f"{purpose}_SUBMITTED"}

    async def _record_trade_closure(
        self,
        db: AsyncSession,
        *,
        cfg: Auto390ConfigRecord,
        leg: Auto390LegStateRecord,
        exit_price: float,
        exit_reason: str,
        now_ist: datetime,
        allow_same_day_reentry: bool,
    ) -> None:
        avg_entry = float(leg.avg_price or leg.entry_price or 0.0)
        qty = int(leg.total_qty_units or 0)
        realized = round((exit_price - avg_entry) * qty, 2)
        close_pct = round(((exit_price - avg_entry) / avg_entry) * 100.0, 2) if avg_entry > 0 else 0.0

        db.add(
            Auto390TradeHistoryRecord(
                trade_date=now_ist.date(),
                mode=cfg.execution_mode,
                side=leg.side,
                trading_symbol=leg.trading_symbol or "",
                expiry_date=leg.expiry_date or now_ist.date(),
                strike=float(leg.strike or 0.0),
                base_lots=leg.base_lots_locked,
                max_stage_reached=leg.averaging_stage,
                total_lots=leg.total_lots,
                total_qty_units=qty,
                avg_entry_price=round(avg_entry, 2),
                exit_price=round(exit_price, 2),
                realized_pnl=realized,
                close_pct=close_pct,
                exit_reason=exit_reason,
                opened_at=leg.opened_at or now_ist.astimezone(timezone.utc),
                closed_at=now_ist.astimezone(timezone.utc),
            )
        )
        if cfg.execution_mode == "LIVE" and leg.trading_symbol:
            await db.execute(
                delete(TradeHistoryRecord).where(
                    TradeHistoryRecord.trade_date == now_ist.date(),
                    TradeHistoryRecord.mode == "LIVE",
                    TradeHistoryRecord.trading_symbol == leg.trading_symbol,
                    TradeHistoryRecord.trade_uid.like("LIVE:%"),
                )
            )
        db.add(
            TradeHistoryRecord(
                trade_uid=f"AUTO40-{cfg.execution_mode}-{leg.side}-{uuid.uuid4().hex[:10].upper()}",
                trade_date=now_ist.date(),
                mode=cfg.execution_mode,
                exchange=leg.exchange or "NFO",
                trading_symbol=leg.trading_symbol or "",
                underlying="NIFTY",
                strike=float(leg.strike or 0.0),
                option_type=leg.side,
                quantity=qty,
                entry_price=round(avg_entry, 2),
                exit_price=round(exit_price, 2),
                close_pct=close_pct,
                realized_pnl=realized,
                close_reason=f"[Auto 40%] {exit_reason}"[:128],
                closed_at=now_ist.astimezone(timezone.utc),
            )
        )

        self._reset_leg_to_searching(leg)
        if not allow_same_day_reentry:
            leg.status = "CLOSED_TODAY"
            leg.locked_until_next_day = now_ist.date()
        await db.commit()

    @staticmethod
    def _can_reenter_after_target(leg: Auto390LegStateRecord, now_ist: datetime) -> bool:
        """Allow same-day re-entry after any +40% target hit (with or without averaging), except on the expiry date."""
        return leg.expiry_date is None or now_ist.date() < leg.expiry_date

    @staticmethod
    def _reset_leg_to_searching(leg: Auto390LegStateRecord) -> None:
        leg.status = "SEARCHING"
        leg.averaging_stage = 0
        leg.stop_loss_active = False
        leg.exchange = None
        leg.token = None
        leg.trading_symbol = None
        leg.expiry_date = None
        leg.strike = None
        leg.entry_price = None
        leg.entry_qty_units = 0
        leg.total_qty_units = 0
        leg.total_lots = 0
        leg.total_cost_value = 0.0
        leg.avg_price = None
        leg.theoretical_target = None
        leg.executable_target = None
        leg.last_ltp = None
        leg.active_entry_group_id = None
        leg.active_target_group_id = None
        leg.active_exit_group_id = None
        leg.buffer_window_started_at = None
        leg.locked_until_next_day = None
        leg.reconciliation_note = None
        leg.opened_at = None

    # ------------------------------------------------------------------
    # State Snapshot for Isolated Frontend UI (Part 14)
    # ------------------------------------------------------------------

    async def get_state_snapshot(self, db: AsyncSession) -> dict[str, Any]:
        cfg = await self.get_or_create_config(db)
        session = await self.auth.get_active_session(db)
        today = datetime.now(IST).date()

        legs_payload: dict[str, Any] = {}
        for side in SIDES:
            leg = await self.get_or_create_leg(db, side)
            ltp = leg.last_ltp
            if leg.exchange and leg.token:
                q = self.broker.quote_cache.get(leg.exchange, leg.token)
                if q is not None and q.ltp is not None and q.ltp > 0:
                    ltp = float(q.ltp)

            urmtom = (
                round((ltp - leg.avg_price) * leg.total_qty_units, 2)
                if (ltp is not None and leg.avg_price is not None and leg.total_qty_units > 0)
                else 0.0
            )
            expiry_2, _ = await self.get_nifty_expiry2_candidates(db, side=side, today=today)
            legs_payload[side] = {
                "side": side,
                "status": leg.status,
                "averaging_stage": leg.averaging_stage,
                "stop_loss_active": leg.stop_loss_active,
                "stop_loss_price": leg.stop_loss_price,
                "selected_expiry": (leg.expiry_date or expiry_2).isoformat() if (leg.expiry_date or expiry_2) else None,
                "trading_symbol": leg.trading_symbol,
                "strike": leg.strike,
                "lot_size": leg.lot_size,
                "tick_size": leg.tick_size,
                "current_premium": ltp,
                "entry_price": leg.entry_price,
                "base_lots": leg.base_lots_locked if leg.total_qty_units > 0 else cfg.base_lots,
                "current_total_lots": leg.total_lots,
                "current_total_qty": leg.total_qty_units,
                "avg_price": leg.avg_price,
                "theoretical_target": leg.theoretical_target,
                "executable_target": leg.executable_target,
                "unrealized_pnl": urmtom,
                "active_entry_group_id": leg.active_entry_group_id,
                "active_target_group_id": leg.active_target_group_id,
                "reconciliation_note": leg.reconciliation_note,
                "locked_until_next_day": leg.locked_until_next_day.isoformat() if leg.locked_until_next_day else None,
            }

        recent_orders = list(
            (
                await db.execute(
                    select(Auto390OrderRecord).order_by(desc(Auto390OrderRecord.submitted_at)).limit(25)
                )
            )
            .scalars()
            .all()
        )
        history_rows = list(
            (
                await db.execute(
                    select(Auto390TradeHistoryRecord)
                    .order_by(desc(Auto390TradeHistoryRecord.closed_at))
                    .limit(50)
                )
            )
            .scalars()
            .all()
        )

        return {
            "config": {
                "enabled": cfg.enabled,
                "execution_mode": cfg.execution_mode,
                "base_lots": cfg.base_lots,
                "product": cfg.product,
                "freeze_qty_units": cfg.freeze_qty_units,
                "target_exit_cushion": cfg.target_exit_cushion,
                "averaging_buffer": cfg.averaging_buffer,
                "max_total_lots": cfg.base_lots * 31,
            },
            "broker_connected": session is not None,
            "broker_user_id_masked": mask_user_id(session.user_id) if session is not None else None,
            "reconciled": self._reconciled,
            "last_tick_at": self._last_tick_at.isoformat() if self._last_tick_at else None,
            "legs": legs_payload,
            "orders": [
                {
                    "id": o.id,
                    "order_group_id": o.order_group_id,
                    "side": o.side,
                    "purpose": o.purpose,
                    "mode": o.mode,
                    "broker_order_id": o.broker_order_id,
                    "trading_symbol": o.trading_symbol,
                    "trantype": o.trantype,
                    "order_type": o.order_type,
                    "intended_qty": o.intended_qty,
                    "filled_qty": o.filled_qty,
                    "remaining_qty": o.remaining_qty,
                    "limit_price": o.limit_price,
                    "avg_fill_price": o.avg_fill_price,
                    "status": o.status,
                    "rejection_reason": o.rejection_reason,
                    "submitted_at": o.submitted_at.isoformat() if o.submitted_at else "",
                }
                for o in recent_orders
            ],
            "history": [
                {
                    "id": h.id,
                    "trade_date": h.trade_date.isoformat(),
                    "mode": h.mode,
                    "side": h.side,
                    "trading_symbol": h.trading_symbol,
                    "expiry_date": h.expiry_date.isoformat(),
                    "strike": h.strike,
                    "base_lots": h.base_lots,
                    "max_stage_reached": h.max_stage_reached,
                    "total_lots": h.total_lots,
                    "total_qty_units": h.total_qty_units,
                    "avg_entry_price": h.avg_entry_price,
                    "exit_price": h.exit_price,
                    "realized_pnl": h.realized_pnl,
                    "close_pct": h.close_pct,
                    "exit_reason": h.exit_reason,
                    "closed_at": h.closed_at.isoformat() if h.closed_at else "",
                }
                for h in history_rows
            ],
        }


nifty_390_auto_engine = Nifty390AutoEngine()
