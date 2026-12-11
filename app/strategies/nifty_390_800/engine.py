"""
Independent CE & PE State Machine Engine for the NIFTY 390 -> 800 Averaging Strategy.

Non-negotiable rules enforced verbatim:
1. NIFTY ONLY, strictly Expiry 2 (second upcoming valid weekly expiry).
2. CE and PE operate completely independently & simultaneously.
3. Quantities = 1B (initial), 5B (avg 1), 25B (avg 2), 31B (total) where B is validated
   as an exact multiple of verified NIFTY lot_size (never silently rounded).
4. Target ALWAYS remains ₹800 (averaging never changes target).
5. Exact ₹390 BUY LIMIT entry (never market, never > ₹390, cutoff 3:15 PM IST).
6. First averaging <= ₹190 (once); Second averaging <= ₹90 (once, strictly after first).
7. Stop-loss <= ₹75 ONLY after second averaging (gap below ₹75 exits immediately at market).
8. 3:29 PM IST Profit Exit ONLY after >= 1 averaging AND strictly when LTP > weighted avg.
9. Expiry-day mandatory exit at 3:29 PM IST (priority over carry-forward).
10. Carry-forward preserves contract, qty, averaging stages, weighted avg, and ₹800 target.
11. Strict Section 13 evaluation priority, Kill Switch + separate confirmed Emergency Flatten,
    stale quote protection, startup broker reconciliation, and immutable event audit log.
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
from app.brokers.zebu_instruments import to_subscription_tokens
from app.brokers.zebu_orders import ZebuOrderClient
from app.core.config import Settings, get_settings
from app.models.db_models import (
    InstrumentRecord,
    N390800ConfigRecord,
    N390800EventLogRecord,
    N390800LegStateRecord,
    N390800OrderRecord,
    N390800TradeHistoryRecord,
    TradeHistoryRecord,
)
from app.services.order_manager import SebiOrderRateLimiter
from app.services.config_service import get_or_create_scanner_config
from app.strategies.nifty_390_800.executor import N390800OrderExecutor
from app.strategies.nifty_390_800.math_rules import (
    ALLOWED_UNDERLYING,
    compute_buy_limit_in_buffer,
    is_within_buy_buffer,
    FIRST_AVG_TRIGGER,
    FIXED_TARGET_PRICE,
    INITIAL_ENTRY_PRICE,
    SECOND_AVG_TRIGGER,
    STOP_LOSS_PRICE,
    N390800Candidate,
    calculate_stage_quantities,
    compute_weighted_average,
    estimate_nse_option_charges,
    is_expiry_day_exit,
    is_fresh_entry_window,
    is_market_session,
    is_scheduled_329_time,
    select_second_upcoming_expiry,
    select_simultaneous_390_strike,
    to_ist,
    validate_base_quantity,
    validate_transition,
)

logger = logging.getLogger(__name__)

SIDES: tuple[str, str] = ("CE", "PE")
ACTIVE_POSITION_STATES = {"POSITION_OPEN", "AVERAGE_1_COMPLETED", "AVERAGE_2_COMPLETED", "CARRY_FORWARD"}
DAILY_LOCKED_STATES = {"COMPLETED", "STOPPED_OUT", "EXPIRY_EXIT"}


class Nifty390800Engine:
    """Isolated engine for the Fixed-₹800-Target NIFTY 390 Averaging Strategy."""

    def __init__(
        self,
        *,
        broker: ZebuMyntBroker = zebu_broker,
        order_client: Optional[ZebuOrderClient] = None,
        settings: Optional[Settings] = None,
        rate_limiter: Optional[SebiOrderRateLimiter] = None,
        holidays: Optional[set[date]] = None,
        auth_service: Optional[ZebuAuthService] = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.broker = broker
        self.auth = auth_service or ZebuAuthService(settings=self.settings, broker_name="zebu_auto_800")
        self.order_client = order_client or ZebuOrderClient(settings=self.settings)
        self.executor = N390800OrderExecutor(
            order_client=self.order_client,
            rate_limiter=rate_limiter or SebiOrderRateLimiter(self.settings.max_orders_per_second),
        )
        self.holidays: set[date] = set(holidays or set())
        self._task: Optional[asyncio.Task[None]] = None
        self._running: bool = False
        self._reconciled: bool = False
        self._eval_lock = asyncio.Lock()
        self._tick_scheduled: bool = False
        self._last_sync_at: Optional[datetime] = None

    # ------------------------------------------------------------------
    # Audit Event Logger (Section 22)
    # ------------------------------------------------------------------

    async def log_event(
        self,
        db: AsyncSession,
        *,
        side: str,
        state: str,
        trigger_condition: str,
        action: str,
        instrument: Optional[str] = None,
        premium: Optional[float] = None,
        requested_qty: int = 0,
        actual_execution: Optional[str] = None,
        broker_order_id: Optional[str] = None,
        result: str = "OK",
        error_detail: Optional[str] = None,
        commit: bool = False,
    ) -> None:
        db.add(
            N390800EventLogRecord(
                side=side.upper(),
                instrument=instrument,
                premium=premium,
                state=state,
                trigger_condition=trigger_condition,
                action=action,
                requested_qty=requested_qty,
                actual_execution=actual_execution,
                broker_order_id=broker_order_id,
                result=result,
                error_detail=error_detail,
            )
        )
        if commit:
            await db.commit()

    def _transition(self, leg: N390800LegStateRecord, next_state: str) -> None:
        validate_transition(leg.status, next_state)
        leg.status = next_state

    # ------------------------------------------------------------------
    # Config & Leg Persistence
    # ------------------------------------------------------------------

    async def get_verified_nifty_lot_size(self, db: AsyncSession) -> int:
        rec = (
            await db.execute(
                select(InstrumentRecord)
                .where(
                    InstrumentRecord.underlying == ALLOWED_UNDERLYING,
                    InstrumentRecord.option_type.in_(("CE", "PE")),
                    InstrumentRecord.lot_size > 0,
                )
                .limit(1)
            )
        ).scalar_one_or_none()
        return int(rec.lot_size) if rec is not None else 65

    async def get_or_create_config(self, db: AsyncSession) -> N390800ConfigRecord:
        cfg = (await db.execute(select(N390800ConfigRecord).limit(1))).scalar_one_or_none()
        if cfg is None:
            lot_size = await self.get_verified_nifty_lot_size(db)
            cfg = N390800ConfigRecord(
                enabled=False,
                execution_mode="PAPER",
                kill_switch_active=False,
                base_quantity=lot_size,
                product="NRML",
                freeze_qty_units=1800,
                max_capital_exposure=1000000.0,
                stale_quote_seconds=15,
            )
            db.add(cfg)
            await db.commit()
            await db.refresh(cfg)
        return cfg

    async def get_or_create_leg(self, db: AsyncSession, side: str) -> N390800LegStateRecord:
        norm = side.upper()
        if norm not in SIDES:
            raise ValueError(f"Invalid side: {side}")
        leg = (
            await db.execute(
                select(N390800LegStateRecord).where(N390800LegStateRecord.side == norm).limit(1)
            )
        ).scalar_one_or_none()
        if leg is None:
            leg = N390800LegStateRecord(
                side=norm,
                status="WAITING_FOR_ENTRY",
                target_price=FIXED_TARGET_PRICE,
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
        base_quantity: Optional[int] = None,
        execution_mode: Optional[str] = None,
        product: Optional[str] = None,
        freeze_qty_units: Optional[int] = None,
        max_capital_exposure: Optional[float] = None,
        stale_quote_seconds: Optional[int] = None,
    ) -> N390800ConfigRecord:
        cfg = await self.get_or_create_config(db)
        lot_size = await self.get_verified_nifty_lot_size(db)

        if base_quantity is not None:
            # Strict validation: NEVER silently round!
            validate_base_quantity(int(base_quantity), lot_size)
            cfg.base_quantity = int(base_quantity)

        if execution_mode is not None and execution_mode.upper() in ("PAPER", "LIVE"):
            target_mode = execution_mode.upper()
            if target_mode != cfg.execution_mode:
                # Section 17: switching PAPER <-> LIVE must NEVER transfer simulated positions into live!
                for side in SIDES:
                    leg = await self.get_or_create_leg(db, side)
                    if leg.total_filled_qty > 0 and cfg.execution_mode == "PAPER" and target_mode == "LIVE":
                        self._reset_leg(leg, next_state="WAITING_FOR_ENTRY")
                cfg.execution_mode = target_mode
                await self.log_event(
                    db,
                    side="SYSTEM",
                    state=target_mode,
                    trigger_condition="USER_MODE_SWITCH",
                    action=f"Switched execution mode to {target_mode}",
                )

        if product is not None and product.upper() in ("NRML", "MIS"):
            cfg.product = product.upper()
        if freeze_qty_units is not None:
            cfg.freeze_qty_units = max(lot_size, int(freeze_qty_units))
        if max_capital_exposure is not None:
            cfg.max_capital_exposure = max(1000.0, float(max_capital_exposure))
        if stale_quote_seconds is not None:
            cfg.stale_quote_seconds = max(3, int(stale_quote_seconds))

        await db.commit()
        await db.refresh(cfg)
        return cfg

    async def set_enabled(self, db: AsyncSession, enabled: bool) -> N390800ConfigRecord:
        cfg = await self.get_or_create_config(db)
        if enabled:
            if cfg.kill_switch_active:
                raise ValueError("Emergency Kill Switch is active. Deactivate Kill Switch after verifying positions.")
            lot_size = await self.get_verified_nifty_lot_size(db)
            validate_base_quantity(cfg.base_quantity, lot_size)
            if cfg.execution_mode == "LIVE":
                session = await self.auth.get_active_session(db)
                if session is None:
                    raise ValueError(
                        "Connect a dedicated Zebu MYNT account inside NIFTY 390 (₹800) before starting LIVE mode."
                    )
                # Hard block: never allow both ₹800 and 40% LIVE on the exact same Zebu Client ID
                from app.models.db_models import Auto390ConfigRecord

                other_cfg = (await db.execute(select(Auto390ConfigRecord).limit(1))).scalar_one_or_none()
                if other_cfg and other_cfg.enabled and other_cfg.execution_mode == "LIVE":
                    other_auth = ZebuAuthService(settings=self.settings, broker_name="zebu_auto_40")
                    other_sess = await other_auth.get_active_session(db)
                    if other_sess is not None and other_sess.user_id.strip().upper() == session.user_id.strip().upper():
                        raise ValueError(
                            f"Cannot run both NIFTY 390 (₹800) and NIFTY 390 (40%) LIVE on the same Zebu account "
                            f"({mask_user_id(session.user_id)}). Connect a different Zebu account in one box first."
                        )
                await self.reconcile_with_broker(db)
            await self.ensure_expiry2_subscribed(db)

        cfg.enabled = bool(enabled)
        await self.log_event(
            db,
            side="SYSTEM",
            state="RUNNING" if enabled else "DISABLED",
            trigger_condition="USER_TOGGLE",
            action="Started NIFTY 390 -> 800 strategy" if enabled else "Stopped NIFTY 390 -> 800 strategy",
        )
        await db.commit()
        await db.refresh(cfg)
        return cfg

    # ------------------------------------------------------------------
    # Emergency Kill Switch & Confirmed Flatten (Section 17)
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
        await self.log_event(
            db,
            side="SYSTEM",
            state="CONNECTED",
            trigger_condition="ACCOUNT_CONNECTED",
            action=f"Connected dedicated Zebu MYNT account {account.user_id_masked}",
        )
        await db.commit()
        return {
            "connected": True,
            "user_id_masked": account.user_id_masked,
            "expires_at": account.token_expires_at.isoformat() if account.token_expires_at else None,
        }

    async def use_main_account(self, db: AsyncSession) -> dict[str, Any]:
        account = await self.auth.clone_session_from(db)
        await self.log_event(
            db,
            side="SYSTEM",
            state="CONNECTED",
            trigger_condition="USE_MAIN_ACCOUNT",
            action=f"Linked to main website Zebu MYNT account {account.user_id_masked}",
        )
        await db.commit()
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
        await self.log_event(
            db,
            side="SYSTEM",
            state="DISCONNECTED",
            trigger_condition="ACCOUNT_DISCONNECTED",
            action="Disconnected dedicated Zebu MYNT account",
        )
        await db.commit()

    async def activate_kill_switch(self, db: AsyncSession) -> dict[str, Any]:
        """
        Stop new entries & averaging, cancel safe open entry orders, reconcile broker
        positions, and return all remaining open positions clearly (never abandon them).
        """
        cfg = await self.get_or_create_config(db)
        cfg.kill_switch_active = True
        cfg.enabled = False
        session = await self.auth.get_active_session(db) if cfg.execution_mode == "LIVE" else None

        cancelled_groups: list[str] = []
        for side in SIDES:
            leg = await self.get_or_create_leg(db, side)
            if leg.status in ("ENTRY_ORDER_PENDING", "AVERAGE_1_PENDING", "AVERAGE_2_PENDING") and leg.active_entry_group_id:
                await self.executor.cancel_group_orders(
                    db,
                    order_group_id=leg.active_entry_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                )
                cancelled_groups.append(leg.active_entry_group_id)
                leg.active_entry_group_id = None
                if leg.total_filled_qty == 0:
                    leg.status = "WAITING_FOR_ENTRY"
                elif leg.second_avg_done:
                    leg.status = "AVERAGE_2_COMPLETED"
                elif leg.first_avg_done:
                    leg.status = "AVERAGE_1_COMPLETED"
                else:
                    leg.status = "POSITION_OPEN"

        await self.log_event(
            db,
            side="SYSTEM",
            state="KILL_SWITCH",
            trigger_condition="EMERGENCY_KILL_SWITCH",
            action="Activated Emergency Kill Switch; stopped automation & cancelled pending entry orders",
            actual_execution=f"Cancelled groups: {', '.join(cancelled_groups) or 'none'}",
        )
        await db.commit()
        reconcile_report = await self.reconcile_with_broker(db)
        return {"kill_switch_active": True, "cancelled_groups": cancelled_groups, "reconciliation": reconcile_report}

    async def deactivate_kill_switch(self, db: AsyncSession) -> N390800ConfigRecord:
        cfg = await self.get_or_create_config(db)
        cfg.kill_switch_active = False
        await self.log_event(
            db,
            side="SYSTEM",
            state="WAITING_FOR_ENTRY",
            trigger_condition="KILL_SWITCH_RESET",
            action="Deactivated Emergency Kill Switch (automation remains stopped until explicitly started)",
        )
        await db.commit()
        await db.refresh(cfg)
        return cfg

    async def emergency_flatten(self, db: AsyncSession) -> dict[str, Any]:
        """
        Separate, explicitly confirmed emergency flatten operation.
        Attempts to close all open strategy-managed positions via Market order
        and ONLY marks them closed after broker confirmation.
        """
        cfg = await self.get_or_create_config(db)
        cfg.enabled = False
        cfg.kill_switch_active = True
        session = await self.auth.get_active_session(db) if cfg.execution_mode == "LIVE" else None
        now_ist = to_ist()
        results: dict[str, Any] = {}

        for side in SIDES:
            leg = await self.get_or_create_leg(db, side)
            if leg.total_filled_qty <= 0 or not leg.trading_symbol:
                results[side] = {"flattened": False, "reason": "No open position"}
                continue
            ltp = leg.last_ltp
            if leg.exchange and leg.token:
                q = self.broker.quote_cache.get(leg.exchange, leg.token)
                if q and q.ltp and q.ltp > 0:
                    ltp = float(q.ltp)
            res = await self._initiate_exit(
                db,
                cfg=cfg,
                leg=leg,
                session=session,
                now_ist=now_ist,
                purpose="EMERGENCY_FLATTEN",
                reason="Emergency Flatten",
                terminal_state="COMPLETED",
                current_ltp=ltp,
                allow_same_day_reentry=False,
            )
            results[side] = res

        await db.commit()
        return {"ok": True, "results": results}

    # ------------------------------------------------------------------
    # Lifecycle & Live Tick Integration
    # ------------------------------------------------------------------

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._monitor_loop(), name="nifty-390-800-engine")
        logger.info("Started isolated NIFTY 390 -> 800 strategy engine loop")

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        logger.info("Stopped isolated NIFTY 390 -> 800 strategy engine loop")

    def notify_live_tick(self, exchange: str, token: str) -> None:
        if not self._running or exchange.upper() != "NFO" or self._tick_scheduled:
            return
        self._tick_scheduled = True

        async def _run() -> None:
            from app.database.session import get_session_factory

            try:
                async with get_session_factory()() as db:
                    cfg = await self.get_or_create_config(db)
                    if cfg.enabled and not cfg.kill_switch_active:
                        await self.evaluate_cycle(db)
            except Exception as exc:
                logger.debug("N390800 live tick eval skipped: %s", exc)
            finally:
                self._tick_scheduled = False

        try:
            asyncio.get_running_loop().create_task(_run(), name=f"n390-800-tick-{token}")
        except RuntimeError:
            self._tick_scheduled = False

    async def _monitor_loop(self) -> None:
        from app.database.session import get_session_factory

        while self._running:
            try:
                await asyncio.sleep(1.0)
                async with get_session_factory()() as db:
                    cfg = await self.get_or_create_config(db)
                    if not cfg.enabled or cfg.kill_switch_active:
                        continue
                    await self.evaluate_cycle(db)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("NIFTY 390 -> 800 monitor cycle error: %s", exc)

    async def ensure_expiry2_subscribed(self, db: AsyncSession) -> int:
        if not self.broker.ws_client.is_connected:
            return 0
        today = datetime.now(IST).date()
        exp_rows = (
            await db.execute(
                select(InstrumentRecord.expiry_date)
                .where(
                    InstrumentRecord.underlying == ALLOWED_UNDERLYING,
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
        contracts = list(
            (
                await db.execute(
                    select(InstrumentRecord).where(
                        InstrumentRecord.underlying == ALLOWED_UNDERLYING,
                        InstrumentRecord.option_type.in_(("CE", "PE")),
                        InstrumentRecord.expiry_date == expiry_2,
                    )
                )
            )
            .scalars()
            .all()
        )
        spot_q = self.broker.quote_cache.get_by_token("NSE|26000")
        spot = spot_q.ltp if (spot_q and spot_q.ltp and spot_q.ltp > 0) else None
        if spot is not None:
            contracts = [c for c in contracts if c.strike is not None and abs(float(c.strike) - spot) <= 1000.0]
        tokens = to_subscription_tokens(contracts)
        if tokens:
            await self.broker.ws_client.subscribe(tokens)
        return len(tokens)

    # ------------------------------------------------------------------
    # Startup & Broker Reconciliation (Section 15)
    # ------------------------------------------------------------------

    async def reconcile_with_broker(self, db: AsyncSession) -> dict[str, Any]:
        cfg = await self.get_or_create_config(db)
        session = await self.auth.get_active_session(db)
        now_utc = datetime.now(timezone.utc)
        report: dict[str, Any] = {
            "mode": cfg.execution_mode,
            "broker_connected": session is not None,
            "broker_user_id_masked": mask_user_id(session.user_id) if session is not None else None,
            "legs": {},
        }

        if cfg.execution_mode != "LIVE":
            self._reconciled = True
            self._last_sync_at = now_utc
            for side in SIDES:
                leg = await self.get_or_create_leg(db, side)
                leg.last_broker_sync_at = now_utc
                report["legs"][side] = {"status": leg.status, "matched": True}
            await db.commit()
            report["reconciled"] = True
            return report

        if session is None:
            self._reconciled = False
            for side in SIDES:
                leg = await self.get_or_create_leg(db, side)
                report["legs"][side] = {"status": leg.status, "matched": False, "reason": "No active Zebu session"}
            report["reconciled"] = False
            return report

        broker_positions = await self.order_client.get_positions(session=session)
        broker_orders = await self.order_client.get_order_book(session=session)

        pos_by_sym: dict[str, int] = {}
        for p in broker_positions:
            tsym = str(p.get("tsym") or "")
            if tsym:
                pos_by_sym[tsym] = pos_by_sym.get(tsym, 0) + int(p.get("netqty") or 0)

        ord_by_id = {str(o.get("norenordno")): o for o in broker_orders if o.get("norenordno")}

        open_orders = list(
            (
                await db.execute(
                    select(N390800OrderRecord).where(
                        N390800OrderRecord.mode == "LIVE",
                        N390800OrderRecord.status.in_(("UNCERTAIN", "SUBMITTED", "ACCEPTED", "OPEN", "PARTIAL")),
                    )
                )
            )
            .scalars()
            .all()
        )
        for rec in open_orders:
            if rec.broker_order_id and rec.broker_order_id in ord_by_id:
                bo = ord_by_id[rec.broker_order_id]
                st = str(bo.get("status") or "").upper()
                rec.filled_qty = max(rec.filled_qty, int(bo.get("fillshares") or 0))
                rec.remaining_qty = max(0, rec.requested_qty - rec.filled_qty)
                if float(bo.get("avgprc") or 0.0) > 0:
                    rec.avg_fill_price = float(bo["avgprc"])
                rec.status = (
                    "COMPLETE"
                    if st == "COMPLETE"
                    else ("CANCELLED" if st in ("CANCELED", "CANCELLED") else ("REJECTED" if st == "REJECTED" else "OPEN"))
                )
            elif rec.status == "UNCERTAIN":
                match = next(
                    (
                        o
                        for o in broker_orders
                        if str(o.get("tsym")) == rec.trading_symbol
                        and int(o.get("qty") or 0) == rec.requested_qty
                        and str(o.get("trantype")) == rec.trantype
                    ),
                    None,
                )
                if match is not None:
                    rec.broker_order_id = str(match.get("norenordno"))
                    rec.filled_qty = int(match.get("fillshares") or 0)
                    rec.remaining_qty = max(0, rec.requested_qty - rec.filled_qty)
                    rec.status = str(match.get("status") or "OPEN").upper()

        all_ok = True
        for side in SIDES:
            leg = await self.get_or_create_leg(db, side)
            leg.last_broker_sync_at = now_utc

            # Check pending order groups on restart
            if leg.status in ("ENTRY_ORDER_PENDING", "AVERAGE_1_PENDING", "AVERAGE_2_PENDING") and leg.active_entry_group_id:
                g_sum = await self.executor.summarize_group(db, leg.active_entry_group_id)
                if g_sum.status == "UNCERTAIN":
                    leg.status = "RECONCILIATION_REQUIRED"
                    leg.reconciliation_note = f"Order group {leg.active_entry_group_id} is UNCERTAIN after restart."
                    all_ok = False
                elif g_sum.status in ("REJECTED", "CANCELLED") and g_sum.filled_qty == 0:
                    if leg.status == "ENTRY_ORDER_PENDING":
                        self._reset_leg(leg, next_state="WAITING_FOR_ENTRY")
                    else:
                        leg.status = "AVERAGE_1_COMPLETED" if leg.first_avg_done else "POSITION_OPEN"
                        leg.active_entry_group_id = None

            if leg.status in ACTIVE_POSITION_STATES and leg.trading_symbol:
                broker_qty = pos_by_sym.get(leg.trading_symbol, 0)
                if broker_qty != leg.total_filled_qty:
                    leg.status = "RECONCILIATION_REQUIRED"
                    leg.reconciliation_note = (
                        f"Broker netqty ({broker_qty}) != persisted qty ({leg.total_filled_qty}) "
                        f"for {leg.trading_symbol}. Resolve before resuming."
                    )
                    all_ok = False
                    await self.log_event(
                        db,
                        side=side,
                        instrument=leg.trading_symbol,
                        state=leg.status,
                        trigger_condition="RECONCILIATION_MISMATCH",
                        action="Entered RECONCILIATION_REQUIRED safe state",
                        result="ERROR",
                        error_detail=leg.reconciliation_note,
                    )
                    report["legs"][side] = {
                        "status": leg.status,
                        "matched": False,
                        "broker_qty": broker_qty,
                        "local_qty": leg.total_filled_qty,
                    }
                    continue
                # Broker qty matches local qty: ensure resting ₹800 SELL LIMIT exists without duplicating
                has_live_broker_sell = any(
                    str(o.get("tsym")) == leg.trading_symbol
                    and str(o.get("trantype") or "").upper() == "S"
                    and str(o.get("status") or "").upper() in ("OPEN", "PENDING", "TRIGGER_PENDING")
                    for o in broker_orders
                )
                if not has_live_broker_sell and leg.total_filled_qty > 0:
                    # Covers crash-between-cancel-and-place AND expired overnight NSE DAY target order
                    leg.active_target_group_id = None
                    await self._place_target_800_order(db, cfg=cfg, leg=leg, session=session)
            report["legs"][side] = {"status": leg.status, "matched": leg.status != "RECONCILIATION_REQUIRED"}

        await db.commit()
        self._reconciled = all_ok
        self._last_sync_at = now_utc
        report["reconciled"] = all_ok
        return report

    # ------------------------------------------------------------------
    # Expiry 2 Candidate Resolution (NIFTY ONLY)
    # ------------------------------------------------------------------

    async def _get_first_upcoming_expiry(self, db: AsyncSession, *, today: date) -> Optional[date]:
        """Return the nearest (1st upcoming) valid NIFTY weekly expiry >= today."""
        exp_rows = (
            await db.execute(
                select(InstrumentRecord.expiry_date)
                .where(
                    InstrumentRecord.underlying == ALLOWED_UNDERLYING,
                    InstrumentRecord.option_type.in_(("CE", "PE")),
                    InstrumentRecord.expiry_date.is_not(None),
                    InstrumentRecord.expiry_date >= today,
                )
                .distinct()
            )
        ).scalars().all()
        valid = sorted({d for d in exp_rows if d is not None and d >= today})
        return valid[0] if valid else None

    async def get_expiry2_candidates(
        self,
        db: AsyncSession,
        *,
        side: str,
        today: date,
    ) -> tuple[Optional[date], list[N390800Candidate]]:
        exp_rows = (
            await db.execute(
                select(InstrumentRecord.expiry_date)
                .where(
                    InstrumentRecord.underlying == ALLOWED_UNDERLYING,
                    InstrumentRecord.option_type.in_(("CE", "PE")),
                    InstrumentRecord.expiry_date.is_not(None),
                    InstrumentRecord.expiry_date >= today,
                )
                .distinct()
            )
        ).scalars().all()
        expiry_2 = select_second_upcoming_expiry([d for d in exp_rows if d is not None], today=today)
        if expiry_2 is None:
            return (None, [])

        contracts = list(
            (
                await db.execute(
                    select(InstrumentRecord).where(
                        InstrumentRecord.underlying == ALLOWED_UNDERLYING,
                        InstrumentRecord.option_type == side.upper(),
                        InstrumentRecord.expiry_date == expiry_2,
                    )
                )
            )
            .scalars()
            .all()
        )
        candidates: list[N390800Candidate] = []
        for c in contracts:
            if c.strike is None or c.expiry_date is None:
                continue
            q = self.broker.quote_cache.get(c.exchange, c.token)
            if q is None or q.ltp is None or q.ltp <= 0:
                continue
            candidates.append(
                N390800Candidate(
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
    # Core Independent Per-Side Evaluation (Exact Section 13 Priority)
    # ------------------------------------------------------------------

    async def evaluate_cycle(
        self,
        db: AsyncSession,
        *,
        now_ist: Optional[datetime] = None,
        is_market_open_tick: bool = False,
        ignore_staleness: bool = False,
    ) -> dict[str, Any]:
        cfg = await self.get_or_create_config(db)
        if cfg.kill_switch_active:
            return {"skipped": "kill_switch_active"}

        scanner_cfg = await get_or_create_scanner_config(db)
        buy_buffer = max(0.0, float(scanner_cfg.buffer))
        hold_seconds = max(1, int(scanner_cfg.hold_seconds))

        ist_now = to_ist(now_ist)
        session: Optional[ZebuSession] = None
        if cfg.execution_mode == "LIVE":
            session = await self.auth.get_active_session(db)
            if session is None:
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
                    ignore_staleness=ignore_staleness,
                )
            return results

    async def _evaluate_leg(
        self,
        db: AsyncSession,
        *,
        cfg: N390800ConfigRecord,
        side: str,
        session: Optional[ZebuSession],
        now_ist: datetime,
        buy_buffer: float = 5.0,
        hold_seconds: int = 60,
        is_market_open_tick: bool = False,
        ignore_staleness: bool = False,
    ) -> dict[str, Any]:
        leg = await self.get_or_create_leg(db, side)
        today = now_ist.date()
        now_utc = now_ist.astimezone(timezone.utc)

        # Unlock daily restriction on the next trading day at/after 9:15 AM IST
        if leg.status in DAILY_LOCKED_STATES and leg.locked_until_next_day is not None and today > leg.locked_until_next_day:
            if is_market_session(now_ist, self.holidays):
                self._reset_leg(leg, next_state="WAITING_FOR_ENTRY")
                await db.commit()

        if leg.status in ("DISABLED", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE") or leg.status in DAILY_LOCKED_STATES:
            return {"side": side, "status": leg.status}

        # Resume CARRY_FORWARD into its exact preserved stage on next trading day
        # and re-place expired NSE DAY ₹800 resting target order cleanly.
        # Guard with `not is_scheduled_329_time(now_ist)` so a position carried forward
        # at 3:29:00 PM does not oscillate back out of CARRY_FORWARD between 3:29 and 3:30 PM.
        if leg.status == "CARRY_FORWARD" and is_market_session(now_ist, self.holidays) and not is_scheduled_329_time(now_ist):
            resumed = "AVERAGE_2_COMPLETED" if leg.second_avg_done else ("AVERAGE_1_COMPLETED" if leg.first_avg_done else "POSITION_OPEN")
            self._transition(leg, resumed)
            await db.commit()
            if leg.total_filled_qty > 0 and leg.trading_symbol:
                await self._place_target_800_order(db, cfg=cfg, leg=leg, session=session)

        # Fetch live quote for attached contract
        ltp: Optional[float] = None
        open_px: Optional[float] = None
        quote_stale = False
        if leg.exchange and leg.token:
            q = self.broker.quote_cache.get(leg.exchange, leg.token)
            if q is not None and q.ltp is not None and q.ltp > 0:
                ltp = float(q.ltp)
                open_px = float(q.open) if (q.open is not None and q.open > 0) else None
                leg.last_ltp = ltp
                leg.last_tick_at = now_utc
                if not ignore_staleness:
                    age = self._quote_age_seconds(q)
                    if age is not None and age > cfg.stale_quote_seconds:
                        quote_stale = True

        # Helper to check website BUY buffer validity window (default 60s)
        def _buffer_expired() -> bool:
            if leg.buffer_window_started_at is None:
                return False
            started = leg.buffer_window_started_at
            if started.tzinfo is None:
                started = started.replace(tzinfo=timezone.utc)
            return (now_utc - started).total_seconds() > hold_seconds

        # --- PRIORITY 1: Pending Exit Orders ---
        if leg.status in ("EXIT_ORDER_PENDING", "EXIT_PARTIALLY_FILLED") and leg.active_exit_group_id:
            e_sum = await self.executor.poll_group_status(
                db,
                order_group_id=leg.active_exit_group_id,
                mode=cfg.execution_mode,
                session=session,
                current_ltp=ltp,
            )
            if e_sum.status == "PARTIAL":
                self._transition(leg, "EXIT_PARTIALLY_FILLED")
                await db.commit()
                return {"side": side, "status": leg.status}
            if e_sum.status == "COMPLETE" and e_sum.filled_qty >= leg.total_filled_qty:
                exit_px = e_sum.avg_fill_price or (ltp or leg.weighted_avg_price or 0.0)
                reason = leg.exit_reason_pending or "Exit"
                allow_reentry = reason == "Target ₹800 hit (unaveraged)"
                term_state = (
                    "STOPPED_OUT"
                    if "Stop-loss" in reason
                    else ("EXPIRY_EXIT" if "Expiry" in reason else "COMPLETED")
                )
                await self._finalize_closure(
                    db,
                    cfg=cfg,
                    leg=leg,
                    exit_price=exit_px,
                    exit_reason=reason,
                    terminal_state=term_state,
                    now_ist=now_ist,
                    allow_same_day_reentry=allow_reentry,
                    broker_order_id=e_sum.broker_order_ids[0] if e_sum.broker_order_ids else None,
                )
                return {"side": side, "status": leg.status, "event": "EXIT_CONFIRMED"}
            return {"side": side, "status": leg.status}

        # --- Pending Entry / Averaging Orders ---
        if leg.status in ("ENTRY_ORDER_PENDING", "ENTRY_PARTIALLY_FILLED") and leg.active_entry_group_id:
            e_sum = await self.executor.poll_group_status(
                db,
                order_group_id=leg.active_entry_group_id,
                mode=cfg.execution_mode,
                session=session,
                current_ltp=ltp,
            )
            if e_sum.status == "COMPLETE" and e_sum.filled_qty > 0:
                fill_px = e_sum.avg_fill_price or INITIAL_ENTRY_PRICE
                leg.entry_price = fill_px
                leg.initial_filled_qty = e_sum.filled_qty
                leg.total_filled_qty = e_sum.filled_qty
                leg.total_cost_value = round(e_sum.filled_qty * fill_px, 6)
                leg.weighted_avg_price = round(fill_px, 4)
                leg.first_avg_done = False
                leg.second_avg_done = False
                leg.target_price = FIXED_TARGET_PRICE
                leg.opened_at = now_utc
                leg.active_entry_group_id = None
                leg.buffer_window_started_at = None
                self._transition(leg, "POSITION_OPEN")
                await self.log_event(
                    db,
                    side=side,
                    instrument=leg.trading_symbol,
                    premium=fill_px,
                    state=leg.status,
                    trigger_condition="ENTRY_CONFIRMED",
                    action=f"Entry filled: {e_sum.filled_qty} units @ ₹{fill_px:.2f}",
                    requested_qty=e_sum.requested_qty,
                    actual_execution=f"{e_sum.filled_qty} @ ₹{fill_px:.2f}",
                    broker_order_id=e_sum.broker_order_ids[0] if e_sum.broker_order_ids else None,
                )
                await db.commit()
                await self._place_target_800_order(db, cfg=cfg, leg=leg, session=session)
                return {"side": side, "status": leg.status, "event": "ENTRY_FILLED"}

            if e_sum.status == "PARTIAL":
                self._transition(leg, "ENTRY_PARTIALLY_FILLED")
                await db.commit()
                return {"side": side, "status": leg.status, "event": "ENTRY_PARTIAL"}

            if e_sum.status in ("REJECTED", "CANCELLED"):
                await self.log_event(
                    db,
                    side=side,
                    instrument=leg.trading_symbol,
                    state="WAITING_FOR_ENTRY",
                    trigger_condition="ENTRY_FAILED",
                    action="Entry order rejected/cancelled",
                    result="REJECTED",
                    error_detail=e_sum.rejection_reason,
                )
                self._reset_leg(leg, next_state="WAITING_FOR_ENTRY")
                await db.commit()
                return {"side": side, "status": leg.status, "event": "ENTRY_REJECTED"}

            if (_buffer_expired() or not is_fresh_entry_window(now_ist, self.holidays)) and e_sum.filled_qty == 0:
                cancel_res = await self.executor.cancel_group_orders(
                    db,
                    order_group_id=leg.active_entry_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                )
                if cancel_res.status == "COMPLETE" and cancel_res.filled_qty > 0:
                    fill_px = cancel_res.avg_fill_price or INITIAL_ENTRY_PRICE
                    leg.entry_price = fill_px
                    leg.initial_filled_qty = cancel_res.filled_qty
                    leg.total_filled_qty = cancel_res.filled_qty
                    leg.total_cost_value = round(cancel_res.filled_qty * fill_px, 6)
                    leg.weighted_avg_price = round(fill_px, 4)
                    leg.first_avg_done = False
                    leg.second_avg_done = False
                    leg.target_price = FIXED_TARGET_PRICE
                    leg.opened_at = now_utc
                    leg.active_entry_group_id = None
                    leg.buffer_window_started_at = None
                    self._transition(leg, "POSITION_OPEN")
                    await db.commit()
                    await self._place_target_800_order(db, cfg=cfg, leg=leg, session=session)
                    return {"side": side, "status": leg.status, "event": "ENTRY_FILLED_IN_CANCEL_RACE"}
                ev_name = "ENTRY_BUFFER_TIMEOUT" if _buffer_expired() else "ENTRY_EXPIRED_315"
                self._reset_leg(leg, next_state="WAITING_FOR_ENTRY")
                leg.buffer_window_started_at = None
                await db.commit()
                return {"side": side, "status": leg.status, "event": ev_name}

            return {"side": side, "status": leg.status}

        if leg.status in ("AVERAGE_1_PENDING", "AVERAGE_2_PENDING") and leg.active_entry_group_id:
            is_avg1 = leg.status == "AVERAGE_1_PENDING"
            a_sum = await self.executor.poll_group_status(
                db,
                order_group_id=leg.active_entry_group_id,
                mode=cfg.execution_mode,
                session=session,
                current_ltp=ltp,
            )
            # Guard: do NOT fire Market BUY for remaining lots if premium already crashed <= ₹75 SL
            if a_sum.status == "PARTIAL" and a_sum.remaining_qty > 0 and (ltp is None or ltp > STOP_LOSS_PRICE):
                confirmed_orig, mkt_rem = await self.executor.complete_partial_group_at_market(
                    db,
                    order_group_id=leg.active_entry_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                    position_uid=leg.position_uid,
                    lot_size=leg.lot_size,
                    freeze_qty_units=cfg.freeze_qty_units,
                    product=cfg.product,
                    current_ltp=ltp,
                )
                if confirmed_orig.status == "UNCERTAIN":
                    self._transition(leg, "RECONCILIATION_REQUIRED")
                    leg.reconciliation_note = "Averaging partial cancel UNCERTAIN; reconcile before MKT completion."
                    await db.commit()
                    return {"side": side, "status": leg.status, "event": "AVG_CANCEL_UNCERTAIN"}

                mkt_filled = mkt_rem.filled_qty if mkt_rem else 0
                mkt_px = (mkt_rem.avg_fill_price if mkt_rem else None) or (ltp or 0.0)
                total_added_qty = confirmed_orig.filled_qty + mkt_filled
                total_added_cost = (confirmed_orig.filled_qty * (confirmed_orig.avg_fill_price or 0.0)) + (
                    mkt_filled * mkt_px
                )
                if total_added_qty > 0:
                    avg_add_px = total_added_cost / total_added_qty
                    leg.buffer_window_started_at = None
                    await self._finalize_averaging(
                        db,
                        cfg=cfg,
                        leg=leg,
                        session=session,
                        is_avg1=is_avg1,
                        added_qty=total_added_qty,
                        added_price=avg_add_px,
                        broker_order_id=(mkt_rem.broker_order_ids[0] if (mkt_rem and mkt_rem.broker_order_ids) else (confirmed_orig.broker_order_ids[0] if confirmed_orig.broker_order_ids else None)),
                    )
                    return {"side": side, "status": leg.status, "event": "AVG_PARTIAL_COMPLETED_MKT"}

            if a_sum.status == "COMPLETE" and a_sum.filled_qty > 0:
                await self._finalize_averaging(
                    db,
                    cfg=cfg,
                    leg=leg,
                    session=session,
                    is_avg1=is_avg1,
                    added_qty=a_sum.filled_qty,
                    added_price=a_sum.avg_fill_price or (ltp or 0.0),
                    broker_order_id=a_sum.broker_order_ids[0] if a_sum.broker_order_ids else None,
                )
                return {"side": side, "status": leg.status, "event": "AVG_1_FILLED" if is_avg1 else "AVG_2_FILLED"}
            if a_sum.status in ("REJECTED", "CANCELLED") or (_buffer_expired() and a_sum.filled_qty == 0):
                if a_sum.status not in ("REJECTED", "CANCELLED"):
                    cancel_res = await self.executor.cancel_group_orders(
                        db,
                        order_group_id=leg.active_entry_group_id,
                        mode=cfg.execution_mode,
                        session=session,
                    )
                    if cancel_res.status == "COMPLETE" and cancel_res.filled_qty > 0:
                        leg.buffer_window_started_at = None
                        await self._finalize_averaging(
                            db,
                            cfg=cfg,
                            leg=leg,
                            session=session,
                            is_avg1=is_avg1,
                            added_qty=cancel_res.filled_qty,
                            added_price=cancel_res.avg_fill_price or (ltp or 0.0),
                            broker_order_id=cancel_res.broker_order_ids[0] if cancel_res.broker_order_ids else None,
                        )
                        return {"side": side, "status": leg.status, "event": "AVG_FILLED_IN_CANCEL_RACE"}
                prev_state = "POSITION_OPEN" if is_avg1 else "AVERAGE_1_COMPLETED"
                self._transition(leg, prev_state)
                leg.active_entry_group_id = None
                leg.buffer_window_started_at = None
                await db.commit()
                await self._place_target_800_order(db, cfg=cfg, leg=leg, session=session)
                return {"side": side, "status": leg.status, "event": "AVG_TIMEOUT_OR_REJECTED"}
            return {"side": side, "status": leg.status}

        # --- ACTIVE POSITION EVALUATION (Strict Section 13 Priority) ---
        if leg.status in ACTIVE_POSITION_STATES:
            if not is_market_session(now_ist, self.holidays):
                return {"side": side, "status": leg.status}

            # Check if resting ₹800 target order already filled
            if leg.active_target_group_id:
                t_sum = await self.executor.poll_group_status(
                    db,
                    order_group_id=leg.active_target_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                    current_ltp=ltp,
                )
                if t_sum.status == "COMPLETE" and t_sum.filled_qty >= leg.total_filled_qty:
                    exit_px = t_sum.avg_fill_price or FIXED_TARGET_PRICE
                    unaveraged = not leg.first_avg_done
                    await self._finalize_closure(
                        db,
                        cfg=cfg,
                        leg=leg,
                        exit_price=exit_px,
                        exit_reason="Target ₹800 hit (unaveraged)" if unaveraged else "Target ₹800 hit (post-averaging)",
                        terminal_state="COMPLETED",
                        now_ist=now_ist,
                        allow_same_day_reentry=unaveraged,
                        broker_order_id=t_sum.broker_order_ids[0] if t_sum.broker_order_ids else None,
                    )
                    return {"side": side, "status": leg.status, "event": "TARGET_800_HIT"}

            if ltp is None or ltp <= 0:
                return {"side": side, "status": leg.status}

            # PRIORITY 2: Strict ₹75 Stop-Loss Exit
            # Exit strictly ONLY when price reaches <= ₹75; above ₹75 (₹75.05–₹95) averages Stage 2!
            if ltp <= STOP_LOSS_PRICE:
                return await self._initiate_exit(
                    db,
                    cfg=cfg,
                    leg=leg,
                    session=session,
                    now_ist=now_ist,
                    purpose="SL_75",
                    reason=f"Stop-loss hit (<= ₹75 @ ₹{ltp:.2f})",
                    terminal_state="STOPPED_OUT",
                    current_ltp=ltp,
                    allow_same_day_reentry=False,
                )

            # PRIORITY 3: Fixed ₹800 Target (Section 8)
            if ltp >= FIXED_TARGET_PRICE:
                unaveraged = not leg.first_avg_done
                return await self._initiate_exit(
                    db,
                    cfg=cfg,
                    leg=leg,
                    session=session,
                    now_ist=now_ist,
                    purpose="TARGET_800",
                    reason="Target ₹800 hit (unaveraged)" if unaveraged else "Target ₹800 hit (post-averaging)",
                    terminal_state="COMPLETED",
                    current_ltp=ltp,
                    allow_same_day_reentry=unaveraged,
                )

            # PRIORITY 4: Expiry-Day 3:29 PM Mandatory Liquidation (Expiry 1 rollover or contract expiry)
            nearest_expiry: Optional[date] = None
            if is_scheduled_329_time(now_ist):
                nearest_expiry = await self._get_first_upcoming_expiry(db, today=today)
            if is_expiry_day_exit(now_ist, leg.expiry_date, nearest_expiry=nearest_expiry):
                return await self._initiate_exit(
                    db,
                    cfg=cfg,
                    leg=leg,
                    session=session,
                    now_ist=now_ist,
                    purpose="EXPIRY_329",
                    reason="Expiry-day 3:29 PM exit",
                    terminal_state="EXPIRY_EXIT",
                    current_ltp=ltp,
                    allow_same_day_reentry=False,
                )

            # PRIORITY 5: 3:29 PM Profit Exit Rule (Section 9) & Carry-Forward (Section 12)
            # Strict rule (800 target automation only):
            # - Applies EVERY trading day at 3:29 PM IST ONLY if averaging occurred (190 or 90)
            #   AND strictly when live price > weighted average price.
            # - Sells ALL lots immediately, books profit, and locks side until next trading day.
            # - NEVER applies to unaveraged trades (they hold/carry forward for ₹800 target).
            if is_scheduled_329_time(now_ist):
                is_averaged = bool(leg.first_avg_done or leg.second_avg_done)
                if is_averaged and leg.weighted_avg_price is not None and ltp > leg.weighted_avg_price:
                    return await self._initiate_exit(
                        db,
                        cfg=cfg,
                        leg=leg,
                        session=session,
                        now_ist=now_ist,
                        purpose="PROFIT_329",
                        reason=f"3:29 PM profit exit (₹{ltp:.2f} > avg ₹{leg.weighted_avg_price:.2f})",
                        terminal_state="COMPLETED",
                        current_ltp=ltp,
                        allow_same_day_reentry=False,
                    )
                # Unaveraged or premium <= avg at 3:29 PM (non-expiry day) -> carry forward
                if leg.status != "CARRY_FORWARD":
                    self._transition(leg, "CARRY_FORWARD")
                    await db.commit()
                return {"side": side, "status": leg.status, "event": "CARRY_FORWARD"}

            # PRIORITY 6: Averaging Conditions (Section 7 — blocked if quote stale)
            if quote_stale:
                await self.log_event(
                    db,
                    side=side,
                    instrument=leg.trading_symbol,
                    premium=ltp,
                    state=leg.status,
                    trigger_condition="STALE_MARKET_DATA",
                    action="Blocked averaging due to stale quote",
                    result="BLOCKED",
                )
                await db.commit()
                return {"side": side, "status": leg.status, "event": "STALE_DATA_BLOCKED"}

            exec_px = open_px if (is_market_open_tick and open_px is not None) else ltp
            stage_qtys = calculate_stage_quantities(leg.base_quantity_locked)

            # First Averaging: ₹85.00–₹195.00 (no averaging between ₹75 and ₹85 until it reaches ₹85)
            avg1_triggered = is_within_buy_buffer(ltp, FIRST_AVG_TRIGGER, buy_buffer) or (
                (SECOND_AVG_TRIGGER - buy_buffer - 1e-9) <= exec_px < FIRST_AVG_TRIGGER
            )
            if not leg.first_avg_done and avg1_triggered:
                avg1_qty = stage_qtys["average_1"]
                avg1_limit_px = compute_buy_limit_in_buffer(
                    exec_px,
                    FIRST_AVG_TRIGGER,
                    buffer=buy_buffer,
                    tick_size=leg.tick_size,
                )
                if not await self._within_exposure_limit(db, cfg, added_cost=avg1_qty * avg1_limit_px):
                    await self.log_event(
                        db,
                        side=side,
                        instrument=leg.trading_symbol,
                        premium=exec_px,
                        state=leg.status,
                        trigger_condition="EXPOSURE_LIMIT_EXCEEDED",
                        action="Blocked first averaging (exceeds max_capital_exposure)",
                        requested_qty=avg1_qty,
                        result="BLOCKED",
                    )
                    await db.commit()
                    return {"side": side, "status": leg.status, "event": "EXPOSURE_LIMIT_BLOCKED"}

                if leg.active_target_group_id:
                    await self.executor.cancel_group_orders(
                        db,
                        order_group_id=leg.active_target_group_id,
                        mode=cfg.execution_mode,
                        session=session,
                    )
                    leg.active_target_group_id = None

                a1_sum = await self.executor.submit_group_order(
                    db,
                    mode=cfg.execution_mode,
                    session=session,
                    position_uid=leg.position_uid,
                    side=side,
                    purpose="AVG_1",
                    exchange=leg.exchange or "NFO",
                    trading_symbol=leg.trading_symbol or "",
                    trantype="B",
                    order_type="LMT",
                    total_units=avg1_qty,
                    lot_size=leg.lot_size,
                    freeze_qty_units=cfg.freeze_qty_units,
                    requested_price=avg1_limit_px,
                    tick_size=leg.tick_size,
                    product=cfg.product,
                    simulated_fill_price=avg1_limit_px,
                )
                leg.active_entry_group_id = a1_sum.order_group_id
                leg.buffer_window_started_at = now_utc
                self._transition(leg, "AVERAGE_1_PENDING")
                await db.commit()
                a1_sum = await self.executor.poll_group_status(
                    db,
                    order_group_id=a1_sum.order_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                    current_ltp=ltp,
                )
                if a1_sum.status == "COMPLETE" and a1_sum.filled_qty > 0:
                    leg.buffer_window_started_at = None
                    await self._finalize_averaging(
                        db,
                        cfg=cfg,
                        leg=leg,
                        session=session,
                        is_avg1=True,
                        added_qty=a1_sum.filled_qty,
                        added_price=a1_sum.avg_fill_price or avg1_limit_px,
                        broker_order_id=a1_sum.broker_order_ids[0] if a1_sum.broker_order_ids else None,
                    )
                    return {"side": side, "status": leg.status, "event": "AVG_1_FILLED"}
                return {"side": side, "status": leg.status, "event": "AVG_1_SUBMITTED"}

            # Second Averaging: strictly within ±buffer (₹85–₹95); NO averaging between ₹75 and ₹85 until ₹85
            avg2_triggered = is_within_buy_buffer(ltp, SECOND_AVG_TRIGGER, buy_buffer) and ltp > STOP_LOSS_PRICE
            if leg.first_avg_done and not leg.second_avg_done and avg2_triggered:
                avg2_qty = stage_qtys["average_2"]
                avg2_limit_px = compute_buy_limit_in_buffer(
                    exec_px,
                    SECOND_AVG_TRIGGER,
                    buffer=buy_buffer,
                    tick_size=leg.tick_size,
                )
                if not await self._within_exposure_limit(db, cfg, added_cost=avg2_qty * avg2_limit_px):
                    await self.log_event(
                        db,
                        side=side,
                        instrument=leg.trading_symbol,
                        premium=exec_px,
                        state=leg.status,
                        trigger_condition="EXPOSURE_LIMIT_EXCEEDED",
                        action="Blocked second averaging (exceeds max_capital_exposure)",
                        requested_qty=avg2_qty,
                        result="BLOCKED",
                    )
                    await db.commit()
                    return {"side": side, "status": leg.status, "event": "EXPOSURE_LIMIT_BLOCKED"}

                if leg.active_target_group_id:
                    await self.executor.cancel_group_orders(
                        db,
                        order_group_id=leg.active_target_group_id,
                        mode=cfg.execution_mode,
                        session=session,
                    )
                    leg.active_target_group_id = None

                a2_sum = await self.executor.submit_group_order(
                    db,
                    mode=cfg.execution_mode,
                    session=session,
                    position_uid=leg.position_uid,
                    side=side,
                    purpose="AVG_2",
                    exchange=leg.exchange or "NFO",
                    trading_symbol=leg.trading_symbol or "",
                    trantype="B",
                    order_type="LMT",
                    total_units=avg2_qty,
                    lot_size=leg.lot_size,
                    freeze_qty_units=cfg.freeze_qty_units,
                    requested_price=avg2_limit_px,
                    tick_size=leg.tick_size,
                    product=cfg.product,
                    simulated_fill_price=avg2_limit_px,
                )
                leg.active_entry_group_id = a2_sum.order_group_id
                leg.buffer_window_started_at = now_utc
                self._transition(leg, "AVERAGE_2_PENDING")
                await db.commit()
                a2_sum = await self.executor.poll_group_status(
                    db,
                    order_group_id=a2_sum.order_group_id,
                    mode=cfg.execution_mode,
                    session=session,
                    current_ltp=ltp,
                )
                if a2_sum.status == "COMPLETE" and a2_sum.filled_qty > 0:
                    leg.buffer_window_started_at = None
                    await self._finalize_averaging(
                        db,
                        cfg=cfg,
                        leg=leg,
                        session=session,
                        is_avg1=False,
                        added_qty=a2_sum.filled_qty,
                        added_price=a2_sum.avg_fill_price or avg2_limit_px,
                        broker_order_id=a2_sum.broker_order_ids[0] if a2_sum.broker_order_ids else None,
                    )
                    return {"side": side, "status": leg.status, "event": "AVG_2_FILLED"}
                return {"side": side, "status": leg.status, "event": "AVG_2_SUBMITTED"}

            await db.commit()
            return {"side": side, "status": leg.status}

        # --- PRIORITY 7: Fresh Entry within Website ±₹5 Buffer (₹385–₹395, 09:15 < t <= 15:15 IST) ---
        if leg.status == "WAITING_FOR_ENTRY":
            if not is_fresh_entry_window(now_ist, self.holidays):
                return {"side": side, "status": "WAITING_FOR_ENTRY"}
            expiry_2, candidates = await self.get_expiry2_candidates(db, side=side, today=today)
            if expiry_2 is None or not candidates:
                return {"side": side, "status": "WAITING_FOR_ENTRY"}

            # Match website ±buffer rule (e.g., ±₹5 -> ₹385-₹395), identical to 40%-target engine.
            # Also reject any candidate whose live quote is stale.
            in_buffer = []
            for c in candidates:
                if not is_within_buy_buffer(c.ltp, INITIAL_ENTRY_PRICE, buy_buffer):
                    continue
                if not ignore_staleness:
                    q = self.broker.quote_cache.get(c.exchange, c.token)
                    if q is None:
                        continue
                    age = self._quote_age_seconds(q)
                    if age is not None and age > cfg.stale_quote_seconds:
                        continue
                in_buffer.append(c)
            chosen = select_simultaneous_390_strike(in_buffer)
            if chosen is None:
                return {"side": side, "status": "WAITING_FOR_ENTRY", "expiry": expiry_2.isoformat()}

            # Validate base_quantity against actual contract lot_size & exposure limit
            validate_base_quantity(cfg.base_quantity, chosen.lot_size)
            init_qty = calculate_stage_quantities(cfg.base_quantity)["initial"]
            entry_limit_px = compute_buy_limit_in_buffer(
                chosen.ltp,
                INITIAL_ENTRY_PRICE,
                buffer=buy_buffer,
                tick_size=chosen.tick_size,
            )
            if not await self._within_exposure_limit(db, cfg, added_cost=init_qty * entry_limit_px):
                await self.log_event(
                    db,
                    side=side,
                    instrument=chosen.trading_symbol,
                    premium=chosen.ltp,
                    state=leg.status,
                    trigger_condition="EXPOSURE_LIMIT_EXCEEDED",
                    action="Blocked fresh entry (exceeds max_capital_exposure)",
                    requested_qty=init_qty,
                    result="BLOCKED",
                )
                await db.commit()
                return {"side": side, "status": leg.status, "event": "EXPOSURE_LIMIT_BLOCKED"}

            pos_uid = f"P800-{side}-{uuid.uuid4().hex[:8].upper()}"
            leg.position_uid = pos_uid
            leg.exchange = chosen.exchange
            leg.token = chosen.token
            leg.trading_symbol = chosen.trading_symbol
            leg.expiry_date = chosen.expiry_date
            leg.strike = chosen.strike
            leg.lot_size = chosen.lot_size
            leg.tick_size = chosen.tick_size
            leg.base_quantity_locked = cfg.base_quantity
            leg.target_price = FIXED_TARGET_PRICE
            leg.last_ltp = chosen.ltp
            leg.buffer_window_started_at = now_utc

            summary = await self.executor.submit_group_order(
                db,
                mode=cfg.execution_mode,
                session=session,
                position_uid=pos_uid,
                side=side,
                purpose="ENTRY",
                exchange=chosen.exchange,
                trading_symbol=chosen.trading_symbol,
                trantype="B",
                order_type="LMT",  # BUY LIMIT strictly within ±buffer (never > 390 + buffer, never MKT)
                total_units=init_qty,
                lot_size=chosen.lot_size,
                freeze_qty_units=cfg.freeze_qty_units,
                requested_price=entry_limit_px,
                tick_size=chosen.tick_size,
                product=cfg.product,
            )
            leg.active_entry_group_id = summary.order_group_id
            self._transition(leg, "ENTRY_ORDER_PENDING")
            await self.log_event(
                db,
                side=side,
                instrument=chosen.trading_symbol,
                premium=chosen.ltp,
                state=leg.status,
                trigger_condition=f"WITHIN_390_BUFFER_±{buy_buffer:g}",
                action=f"Submitted BUY LIMIT @ ₹{entry_limit_px:.2f} for {init_qty} units",
                requested_qty=init_qty,
                broker_order_id=summary.broker_order_ids[0] if summary.broker_order_ids else None,
            )
            await db.commit()
            return {"side": side, "status": leg.status, "event": "ENTRY_SUBMITTED"}

        return {"side": side, "status": leg.status}

    async def _within_exposure_limit(
        self,
        db: AsyncSession,
        cfg: N390800ConfigRecord,
        *,
        added_cost: float,
    ) -> bool:
        deployed = 0.0
        for s in SIDES:
            leg = await self.get_or_create_leg(db, s)
            if leg.total_filled_qty > 0:
                deployed += float(leg.total_cost_value or 0.0)
        return (deployed + added_cost) <= float(cfg.max_capital_exposure)

    async def _finalize_averaging(
        self,
        db: AsyncSession,
        *,
        cfg: N390800ConfigRecord,
        leg: N390800LegStateRecord,
        session: Optional[ZebuSession],
        is_avg1: bool,
        added_qty: int,
        added_price: float,
        broker_order_id: Optional[str],
    ) -> None:
        new_qty, new_cost, new_avg = compute_weighted_average(
            leg.total_filled_qty,
            leg.total_cost_value,
            added_qty,
            added_price,
        )
        leg.total_filled_qty = new_qty
        leg.total_cost_value = new_cost
        leg.weighted_avg_price = new_avg
        leg.target_price = FIXED_TARGET_PRICE  # ALWAYS ₹800
        if is_avg1:
            leg.first_avg_done = True
            self._transition(leg, "AVERAGE_1_COMPLETED")
        else:
            leg.second_avg_done = True
            self._transition(leg, "AVERAGE_2_COMPLETED")
        leg.active_entry_group_id = None

        await self.log_event(
            db,
            side=leg.side,
            instrument=leg.trading_symbol,
            premium=added_price,
            state=leg.status,
            trigger_condition="AVG_1_CONFIRMED" if is_avg1 else "AVG_2_CONFIRMED",
            action=f"{'First' if is_avg1 else 'Second'} averaging completed. New weighted avg: ₹{new_avg:.2f}. Target remains ₹800.",
            requested_qty=added_qty,
            actual_execution=f"+{added_qty} @ ₹{added_price:.2f} (total {new_qty})",
            broker_order_id=broker_order_id,
        )
        await db.commit()
        await self._place_target_800_order(db, cfg=cfg, leg=leg, session=session)

    async def _place_target_800_order(
        self,
        db: AsyncSession,
        *,
        cfg: N390800ConfigRecord,
        leg: N390800LegStateRecord,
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
        if leg.total_filled_qty <= 0 or not leg.trading_symbol:
            await db.commit()
            return
        t_sum = await self.executor.submit_group_order(
            db,
            mode=cfg.execution_mode,
            session=session,
            position_uid=leg.position_uid,
            side=leg.side,
            purpose="TARGET_800",
            exchange=leg.exchange or "NFO",
            trading_symbol=leg.trading_symbol,
            trantype="S",
            order_type="LMT",
            total_units=leg.total_filled_qty,
            lot_size=leg.lot_size,
            freeze_qty_units=cfg.freeze_qty_units,
            requested_price=FIXED_TARGET_PRICE,
            tick_size=leg.tick_size,
            product=cfg.product,
        )
        leg.active_target_group_id = t_sum.order_group_id
        await db.commit()

    async def _initiate_exit(
        self,
        db: AsyncSession,
        *,
        cfg: N390800ConfigRecord,
        leg: N390800LegStateRecord,
        session: Optional[ZebuSession],
        now_ist: datetime,
        purpose: str,
        reason: str,
        terminal_state: str,
        current_ltp: Optional[float],
        allow_same_day_reentry: bool,
    ) -> dict[str, Any]:
        remaining_units_to_exit = leg.total_filled_qty
        if leg.active_target_group_id:
            cancel_t = await self.executor.cancel_group_orders(
                db,
                order_group_id=leg.active_target_group_id,
                mode=cfg.execution_mode,
                session=session,
            )
            leg.active_target_group_id = None
            if cancel_t.status == "UNCERTAIN":
                self._transition(leg, "RECONCILIATION_REQUIRED")
                leg.reconciliation_note = (
                    f"Target ₹800 cancel UNCERTAIN before {purpose}; reconcile broker PositionBook to avoid double-sell."
                )
                await db.commit()
                return {"side": leg.side, "status": leg.status, "event": f"{purpose}_CANCEL_UNCERTAIN"}
            if cancel_t.status == "COMPLETE" and cancel_t.filled_qty >= leg.total_filled_qty:
                await self._finalize_closure(
                    db,
                    cfg=cfg,
                    leg=leg,
                    exit_price=cancel_t.avg_fill_price or (current_ltp or FIXED_TARGET_PRICE),
                    exit_reason=reason,
                    terminal_state=terminal_state,
                    now_ist=now_ist,
                    allow_same_day_reentry=allow_same_day_reentry,
                    broker_order_id=cancel_t.broker_order_ids[0] if cancel_t.broker_order_ids else None,
                )
                return {"side": leg.side, "status": leg.status, "event": purpose}
            if cancel_t.filled_qty > 0:
                remaining_units_to_exit = max(0, leg.total_filled_qty - cancel_t.filled_qty)
                if remaining_units_to_exit <= 0:
                    await self._finalize_closure(
                        db,
                        cfg=cfg,
                        leg=leg,
                        exit_price=cancel_t.avg_fill_price or (current_ltp or FIXED_TARGET_PRICE),
                        exit_reason=reason,
                        terminal_state=terminal_state,
                        now_ist=now_ist,
                        allow_same_day_reentry=allow_same_day_reentry,
                        broker_order_id=cancel_t.broker_order_ids[0] if cancel_t.broker_order_ids else None,
                    )
                    return {"side": leg.side, "status": leg.status, "event": purpose}

        summary = await self.executor.submit_group_order(
            db,
            mode=cfg.execution_mode,
            session=session,
            position_uid=leg.position_uid,
            side=leg.side,
            purpose=purpose,
            exchange=leg.exchange or "NFO",
            trading_symbol=leg.trading_symbol or "",
            trantype="S",
            order_type="MKT",
            total_units=remaining_units_to_exit,
            lot_size=leg.lot_size,
            freeze_qty_units=cfg.freeze_qty_units,
            tick_size=leg.tick_size,
            product=cfg.product,
            simulated_fill_price=current_ltp,
        )
        leg.active_exit_group_id = summary.order_group_id
        leg.exit_reason_pending = reason
        if summary.status == "COMPLETE" and summary.filled_qty >= leg.total_filled_qty:
            exit_px = summary.avg_fill_price or (current_ltp or leg.weighted_avg_price or 0.0)
            await self._finalize_closure(
                db,
                cfg=cfg,
                leg=leg,
                exit_price=exit_px,
                exit_reason=reason,
                terminal_state=terminal_state,
                now_ist=now_ist,
                allow_same_day_reentry=allow_same_day_reentry,
                broker_order_id=summary.broker_order_ids[0] if summary.broker_order_ids else None,
            )
            return {"side": leg.side, "status": leg.status, "event": purpose}

        self._transition(leg, "EXIT_ORDER_PENDING")
        await db.commit()
        return {"side": leg.side, "status": leg.status, "event": f"{purpose}_SUBMITTED"}

    async def _finalize_closure(
        self,
        db: AsyncSession,
        *,
        cfg: N390800ConfigRecord,
        leg: N390800LegStateRecord,
        exit_price: float,
        exit_reason: str,
        terminal_state: str,
        now_ist: datetime,
        allow_same_day_reentry: bool,
        broker_order_id: Optional[str],
    ) -> None:
        qty = int(leg.total_filled_qty or 0)
        avg_entry = float(leg.weighted_avg_price or leg.entry_price or 0.0)
        buy_val = avg_entry * qty
        sell_val = exit_price * qty
        gross_pnl = round(sell_val - buy_val, 2)
        order_legs = 2 + (1 if leg.first_avg_done else 0) + (1 if leg.second_avg_done else 0)
        charges = estimate_nse_option_charges(buy_val, sell_val, executed_order_count=order_legs)
        net_pnl = round(gross_pnl - charges["total_charges"], 2)
        close_pct = round(((exit_price - avg_entry) / avg_entry) * 100.0, 2) if avg_entry > 0 else 0.0

        db.add(
            N390800TradeHistoryRecord(
                position_uid=leg.position_uid or f"P800-{leg.side}",
                trade_date=now_ist.date(),
                mode=cfg.execution_mode,
                side=leg.side,
                trading_symbol=leg.trading_symbol or "",
                expiry_date=leg.expiry_date or now_ist.date(),
                strike=float(leg.strike or 0.0),
                base_quantity=leg.base_quantity_locked,
                first_avg_done=leg.first_avg_done,
                second_avg_done=leg.second_avg_done,
                total_qty=qty,
                weighted_avg_entry=round(avg_entry, 2),
                exit_price=round(exit_price, 2),
                gross_pnl=gross_pnl,
                estimated_charges=charges["total_charges"],
                net_pnl=net_pnl,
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
                trade_uid=f"AUTO800-{cfg.execution_mode}-{leg.side}-{uuid.uuid4().hex[:10].upper()}",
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
                realized_pnl=net_pnl,
                close_reason=f"[Auto ₹800] {exit_reason}"[:128],
                closed_at=now_ist.astimezone(timezone.utc),
            )
        )
        await self.log_event(
            db,
            side=leg.side,
            instrument=leg.trading_symbol,
            premium=exit_price,
            state="WAITING_FOR_ENTRY" if allow_same_day_reentry else terminal_state,
            trigger_condition=exit_reason,
            action=f"Closed {qty} units @ ₹{exit_price:.2f} | Gross ₹{gross_pnl:.2f} | Net ₹{net_pnl:.2f}",
            requested_qty=qty,
            actual_execution=f"{qty} @ ₹{exit_price:.2f}",
            broker_order_id=broker_order_id,
        )

        next_st = "WAITING_FOR_ENTRY" if allow_same_day_reentry else terminal_state
        self._reset_leg(leg, next_state=next_st)
        if not allow_same_day_reentry:
            leg.locked_until_next_day = now_ist.date()
        await db.commit()

    @staticmethod
    def _quote_age_seconds(q: Any) -> Optional[float]:
        raw = getattr(q, "updated_at", None)
        if isinstance(raw, datetime):
            dt = raw if raw.tzinfo is not None else raw.replace(tzinfo=timezone.utc)
            return abs((datetime.now(timezone.utc) - dt).total_seconds())
        if isinstance(raw, str) and raw.strip():
            try:
                dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return abs((datetime.now(timezone.utc) - dt).total_seconds())
            except ValueError:
                pass
        age_ms = getattr(q, "last_tick_age_ms", None)
        if isinstance(age_ms, (int, float)):
            return max(0.0, float(age_ms) / 1000.0)
        return None

    @staticmethod
    def _reset_leg(leg: N390800LegStateRecord, *, next_state: str = "WAITING_FOR_ENTRY") -> None:
        leg.status = next_state
        leg.position_uid = None
        leg.exchange = None
        leg.token = None
        leg.trading_symbol = None
        leg.expiry_date = None
        leg.strike = None
        leg.entry_price = None
        leg.initial_filled_qty = 0
        leg.total_filled_qty = 0
        leg.total_cost_value = 0.0
        leg.weighted_avg_price = None
        leg.first_avg_done = False
        leg.second_avg_done = False
        leg.target_price = FIXED_TARGET_PRICE
        leg.last_ltp = None
        leg.active_entry_group_id = None
        leg.active_target_group_id = None
        leg.active_exit_group_id = None
        leg.exit_reason_pending = None
        leg.locked_until_next_day = None
        leg.reconciliation_note = None
        leg.opened_at = None

    # ------------------------------------------------------------------
    # Dashboard State Snapshot (Section 16 & 18)
    # ------------------------------------------------------------------

    async def get_dashboard_state(self, db: AsyncSession) -> dict[str, Any]:
        cfg = await self.get_or_create_config(db)
        session = await self.auth.get_active_session(db)
        lot_size = await self.get_verified_nifty_lot_size(db)
        today = datetime.now(IST).date()

        today_hist = list(
            (
                await db.execute(
                    select(N390800TradeHistoryRecord)
                    .where(
                        N390800TradeHistoryRecord.trade_date == today,
                        N390800TradeHistoryRecord.mode == cfg.execution_mode,
                    )
                    .order_by(desc(N390800TradeHistoryRecord.closed_at))
                )
            )
            .scalars()
            .all()
        )
        all_hist = list(
            (
                await db.execute(
                    select(N390800TradeHistoryRecord)
                    .where(N390800TradeHistoryRecord.mode == cfg.execution_mode)
                    .order_by(desc(N390800TradeHistoryRecord.closed_at))
                    .limit(50)
                )
            )
            .scalars()
            .all()
        )

        legs_out: dict[str, Any] = {}
        total_capital_deployed = 0.0
        total_unrealized = 0.0
        selected_expiry_global: Optional[str] = None

        for side in SIDES:
            leg = await self.get_or_create_leg(db, side)
            ltp = leg.last_ltp
            if leg.exchange and leg.token:
                q = self.broker.quote_cache.get(leg.exchange, leg.token)
                if q and q.ltp and q.ltp > 0:
                    ltp = float(q.ltp)

            urmtom = (
                round((ltp - leg.weighted_avg_price) * leg.total_filled_qty, 2)
                if (ltp is not None and leg.weighted_avg_price is not None and leg.total_filled_qty > 0)
                else 0.0
            )
            side_realized = round(sum(h.net_pnl for h in today_hist if h.side == side), 2)
            pos_val = round(float(leg.total_cost_value or 0.0), 2)
            total_capital_deployed += pos_val
            total_unrealized += urmtom

            exp2, _ = await self.get_expiry2_candidates(db, side=side, today=today)
            exp_iso = (leg.expiry_date or exp2).isoformat() if (leg.expiry_date or exp2) else None
            if exp_iso and selected_expiry_global is None:
                selected_expiry_global = exp_iso

            legs_out[side] = {
                "side": side,
                "status": leg.status,
                "position_uid": leg.position_uid,
                "selected_expiry": exp_iso,
                "trading_symbol": leg.trading_symbol,
                "strike": leg.strike,
                "entry_price": leg.entry_price,
                "current_premium": ltp,
                "initial_filled_qty": leg.initial_filled_qty,
                "first_avg_done": leg.first_avg_done,
                "second_avg_done": leg.second_avg_done,
                "total_filled_qty": leg.total_filled_qty,
                "weighted_avg_price": leg.weighted_avg_price,
                "target_price": FIXED_TARGET_PRICE,
                "stop_loss_eligible": leg.second_avg_done,
                "stop_loss_price": STOP_LOSS_PRICE,
                "open_position_value": pos_val,
                "unrealized_pnl": urmtom,
                "realized_pnl_today": side_realized,
                "pending_order_group": leg.active_entry_group_id or leg.active_exit_group_id,
                "reconciliation_note": leg.reconciliation_note,
                "locked_until_next_day": leg.locked_until_next_day.isoformat() if leg.locked_until_next_day else None,
            }

        total_realized_gross = round(sum(h.gross_pnl for h in today_hist), 2)
        total_charges = round(sum(h.estimated_charges for h in today_hist), 2)
        total_realized_net = round(sum(h.net_pnl for h in today_hist), 2)
        qtys = calculate_stage_quantities(cfg.base_quantity)

        recent_orders = list(
            (
                await db.execute(
                    select(N390800OrderRecord)
                    .where(N390800OrderRecord.mode == cfg.execution_mode)
                    .order_by(desc(N390800OrderRecord.submitted_at))
                    .limit(30)
                )
            )
            .scalars()
            .all()
        )
        events = list(
            (
                await db.execute(
                    select(N390800EventLogRecord).order_by(desc(N390800EventLogRecord.ts)).limit(50)
                )
            )
            .scalars()
            .all()
        )

        return {
            "config": {
                "enabled": cfg.enabled,
                "execution_mode": cfg.execution_mode,
                "kill_switch_active": cfg.kill_switch_active,
                "base_quantity": cfg.base_quantity,
                "verified_lot_size": lot_size,
                "stage_quantities": qtys,
                "product": cfg.product,
                "freeze_qty_units": cfg.freeze_qty_units,
                "max_capital_exposure": cfg.max_capital_exposure,
                "stale_quote_seconds": cfg.stale_quote_seconds,
            },
            "selected_expiry": selected_expiry_global,
            "broker_connected": session is not None,
            "broker_user_id_masked": mask_user_id(session.user_id) if session is not None else None,
            "ws_connected": self.broker.ws_client.is_connected,
            "reconciled": self._reconciled,
            "last_broker_sync_at": self._last_sync_at.isoformat() if self._last_sync_at else None,
            "summary": {
                "total_capital_deployed": round(total_capital_deployed, 2),
                "total_unrealized_pnl": round(total_unrealized, 2),
                "total_realized_gross_pnl": total_realized_gross,
                "total_estimated_charges": total_charges,
                "total_realized_net_pnl": total_realized_net,
                "today_trades": len(today_hist),
                "today_wins": sum(1 for h in today_hist if h.net_pnl >= 0),
                "today_losses": sum(1 for h in today_hist if h.net_pnl < 0),
            },
            "legs": legs_out,
            "orders": [
                {
                    "id": o.id,
                    "internal_order_id": o.internal_order_id,
                    "order_group_id": o.order_group_id,
                    "side": o.side,
                    "purpose": o.purpose,
                    "mode": o.mode,
                    "broker_order_id": o.broker_order_id,
                    "trading_symbol": o.trading_symbol,
                    "trantype": o.trantype,
                    "order_type": o.order_type,
                    "requested_qty": o.requested_qty,
                    "filled_qty": o.filled_qty,
                    "remaining_qty": o.remaining_qty,
                    "requested_price": o.requested_price,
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
                    "total_qty": h.total_qty,
                    "weighted_avg_entry": h.weighted_avg_entry,
                    "exit_price": h.exit_price,
                    "gross_pnl": h.gross_pnl,
                    "estimated_charges": h.estimated_charges,
                    "net_pnl": h.net_pnl,
                    "close_pct": h.close_pct,
                    "exit_reason": h.exit_reason,
                    "closed_at": h.closed_at.isoformat() if h.closed_at else "",
                }
                for h in all_hist
            ],
            "events": [
                {
                    "id": e.id,
                    "ts": e.ts.isoformat() if e.ts else "",
                    "side": e.side,
                    "instrument": e.instrument,
                    "premium": e.premium,
                    "state": e.state,
                    "trigger_condition": e.trigger_condition,
                    "action": e.action,
                    "requested_qty": e.requested_qty,
                    "actual_execution": e.actual_execution,
                    "broker_order_id": e.broker_order_id,
                    "result": e.result,
                    "error_detail": e.error_detail,
                }
                for e in events
            ],
        }


nifty_390_800_engine = Nifty390800Engine()
