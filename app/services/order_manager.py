import asyncio
import calendar
from collections import deque
from datetime import date, datetime, timedelta, timezone
import json
import logging
import time
from typing import Any, Optional
import uuid

from sqlalchemy import delete, desc, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.brokers.zebu_auth import IST
from app.brokers.zebu_broker import ZebuMyntBroker, zebu_broker
from app.brokers.zebu_orders import ZebuOrderClient, round_to_tick
from app.core.config import Settings, get_settings
from app.core.exceptions import AppError, BrokerNotConnectedError
from app.models.db_models import (
    InstrumentRecord,
    OrderRecord,
    PositionRecord,
    TradeAuditRecord,
    TradeHistoryRecord,
)
from app.services.config_service import get_or_create_scanner_config

logger = logging.getLogger(__name__)

def _is_trade_history_sync_window(now_utc: Optional[datetime] = None) -> bool:
    """
    Allow syncing Zebu PositionBook into trade_history only from 09:00 IST to 23:30 IST.
    After 23:30 IST (and after midnight 00:00-08:59 IST before market open), Zebu still
    returns the previous day's PositionBook, so we do NOT write those stale rows onto
    the new calendar date.
    """
    ist_now = (now_utc or datetime.now(timezone.utc)).astimezone(IST)
    minutes_since_midnight = ist_now.hour * 60 + ist_now.minute
    return (9 * 60) <= minutes_since_midnight <= (23 * 60 + 30)


CANONICAL_LOT_SIZES: dict[str, int] = {
    "NIFTY": 65,
    "BANKNIFTY": 30,
    "SENSEX": 20,
}


class SebiOrderRateLimiter:
    """Strict sliding-window rate limiter enforcing < 10 orders/second (SEBI guardrail)."""

    def __init__(self, max_orders_per_sec: float = 9.0) -> None:
        self.max_orders = max(1, min(9, int(max_orders_per_sec)))
        self._timestamps: deque[float] = deque()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            while self._timestamps and (now - self._timestamps[0]) >= 1.0:
                self._timestamps.popleft()
            if len(self._timestamps) >= self.max_orders:
                raise AppError(
                    f"SEBI order rate limit exceeded ({self.max_orders} orders/sec). Please wait 1 second.",
                    status_code=429,
                    code="sebi_rate_limit_exceeded",
                )
            self._timestamps.append(now)


class OrderManager:
    """
    Coordinates Paper and Live Zebu MYNT trade execution with:
    - SEBI < 10 orders/sec rate limiter
    - Max-lots-per-order safety cap
    - Exact lot-size validation & Zebu scrip-master tsym resolution
    - Persistent trade_audit & order/position records in SQLite
    """

    def __init__(
        self,
        *,
        broker: ZebuMyntBroker = zebu_broker,
        order_client: Optional[ZebuOrderClient] = None,
        settings: Optional[Settings] = None,
        rate_limiter: Optional[SebiOrderRateLimiter] = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.broker = broker
        self.order_client = order_client or ZebuOrderClient(settings=self.settings)
        self.rate_limiter = rate_limiter or SebiOrderRateLimiter(self.settings.max_orders_per_second)
        # Tracks active auto-target exits keyed by entry broker order ID
        self._live_targets: dict[str, dict[str, Any]] = {}
        # Remembers the last requested target % per trading symbol for Closed Today display
        self._target_pct_by_tsym: dict[str, float] = {}
        self._watcher_task: Optional[asyncio.Task[None]] = None
        self._watcher_running: bool = False

    async def start_target_watcher(self) -> None:
        if self._watcher_running:
            return
        self._watcher_running = True
        self._watcher_task = asyncio.create_task(self._target_watcher_loop(), name="order-target-watcher")
        logger.info("Started strict auto-target exit watcher (5%% / 25%% / 40%%)")

    async def stop_target_watcher(self) -> None:
        self._watcher_running = False
        if self._watcher_task is not None:
            self._watcher_task.cancel()
            try:
                await self._watcher_task
            except asyncio.CancelledError:
                pass
            self._watcher_task = None

    async def _place_live_target_sell(
        self,
        *,
        session: Any,
        entry_order_id: str,
        exch: str,
        tsym: str,
        prd: str,
        qty: int,
        lot_size: int,
        tick_size: float,
        entry_price: float,
        target_pct: float,
    ) -> Optional[dict[str, Any]]:
        if entry_price <= 0 or target_pct <= 0 or qty <= 0:
            return None
        target_price = round_to_tick(entry_price * (1.0 + target_pct / 100.0), tick_size)
        if target_price <= entry_price:
            target_price = round_to_tick(entry_price + tick_size, tick_size)
        try:
            t_res = await self.order_client.place_order(
                session=session,
                exchange=exch,
                tsym=tsym,
                trantype="S",
                prd=prd,
                prctyp="LMT",
                qty=qty,
                lot_size=lot_size,
                prc=target_price,
                tick_size=tick_size,
                ret="DAY",
                remarks=f"Target_{int(round(target_pct))}pct",
            )
            logger.info(
                "Auto-target SELL LMT placed for %s: entry=%.2f target=+%.0f%% (%.2f) ok=%s ord=%s status=%s",
                tsym,
                entry_price,
                target_pct,
                target_price,
                t_res.ok,
                t_res.norenordno,
                t_res.status,
            )
            return {
                "entry_order_id": entry_order_id,
                "target_order_id": t_res.norenordno,
                "exch": exch,
                "tsym": tsym,
                "prd": prd,
                "qty": qty,
                "lot_size": lot_size,
                "tick_size": tick_size,
                "entry_price": entry_price,
                "target_pct": target_pct,
                "target_price": target_price,
                "state": "TARGET_PLACED" if t_res.ok else "TARGET_FAILED",
                "error": t_res.rejreason or t_res.emsg,
            }
        except Exception as exc:
            logger.exception("Auto-target SELL LMT failed for %s: %s", tsym, exc)
            return None

    async def _cancel_live_targets_for_symbol(
        self,
        *,
        session: Any,
        exch: str,
        tsym: str,
        prd: str,
    ) -> None:
        to_remove: list[str] = []
        for entry_id, info in list(self._live_targets.items()):
            if info.get("exch") == exch.upper() and info.get("tsym") == tsym and info.get("prd") == prd.upper():
                t_ord = info.get("target_order_id")
                if t_ord and info.get("state") == "TARGET_PLACED":
                    try:
                        await self.order_client.cancel_order(session=session, norenordno=str(t_ord))
                    except Exception as exc:
                        logger.debug("Cancel pending target order %s skipped: %s", t_ord, exc)
                to_remove.append(entry_id)
        for eid in to_remove:
            self._live_targets.pop(eid, None)

    async def _target_watcher_loop(self) -> None:
        from app.database.session import get_session_factory
        from app.websocket.manager import ws_manager

        while self._watcher_running:
            try:
                await asyncio.sleep(1.0)
                async with get_session_factory()() as db:
                    # 1. Live waiting entries -> place target SELL LMT as soon as entry fills
                    waiting_entries = [
                        (eid, info)
                        for eid, info in list(self._live_targets.items())
                        if info.get("state") == "WAITING_ENTRY"
                    ]
                    if waiting_entries:
                        session = await self.broker.auth.get_active_session(db)
                        if session is not None:
                            for eid, info in waiting_entries:
                                try:
                                    hist = await self.order_client.get_single_order_history(
                                        session=session,
                                        norenordno=eid,
                                    )
                                    if not hist:
                                        continue
                                    latest = hist[0]
                                    st = str(latest.get("status") or "").upper()
                                    if st == "COMPLETE":
                                        avg_px = float(latest.get("avgprc") or 0.0) or float(info.get("entry_price") or 0.0)
                                        fill_qty = int(float(latest.get("fillshares") or 0)) or int(info["qty"])
                                        placed = await self._place_live_target_sell(
                                            session=session,
                                            entry_order_id=eid,
                                            exch=str(info["exch"]),
                                            tsym=str(info["tsym"]),
                                            prd=str(info["prd"]),
                                            qty=fill_qty,
                                            lot_size=int(info["lot_size"]),
                                            tick_size=float(info["tick_size"]),
                                            entry_price=avg_px,
                                            target_pct=float(info["target_pct"]),
                                        )
                                        if placed is not None:
                                            self._live_targets[eid] = placed
                                            await ws_manager.broadcast("order_update", placed)
                                    elif st in ("REJECTED", "CANCELED", "CANCELLED"):
                                        self._live_targets.pop(eid, None)
                                except Exception as exc:
                                    logger.debug("Live target watcher check failed for %s: %s", eid, exc)

                    # 2. Paper open positions -> strictly auto-close when live LTP >= target_price
                    open_res = await db.execute(
                        select(PositionRecord).where(
                            PositionRecord.mode == "PAPER",
                            PositionRecord.is_open.is_(True),
                        )
                    )
                    closed_any = False
                    for pos in open_res.scalars().all():
                        if pos.target_pct <= 0 or pos.entry_price <= 0:
                            continue
                        q = self.broker.quote_cache.get_by_token(pos.instrument_token)
                        ltp = q.ltp if (q and q.ltp is not None and q.ltp > 0) else None
                        if ltp is None:
                            continue
                        target_px = round_to_tick(pos.entry_price * (1.0 + pos.target_pct / 100.0))
                        if ltp >= target_px:
                            pos.exit_price = ltp
                            pos.realized_pnl = round((ltp - pos.entry_price) * pos.quantity, 2)
                            pos.close_reason = f"Target +{int(round(pos.target_pct))}% hit"
                            pos.is_open = False
                            pos.closed_at = datetime.now(timezone.utc)
                            await self.upsert_trade_history(
                                db,
                                trade_uid=f"PAPER:{pos.id}",
                                trade_date=pos.closed_at.astimezone(IST).date(),
                                mode="PAPER",
                                exchange=pos.exchange,
                                trading_symbol=pos.trading_symbol,
                                underlying=pos.underlying,
                                strike=pos.strike,
                                option_type=pos.option_type,
                                quantity=pos.quantity,
                                entry_price=pos.entry_price,
                                exit_price=ltp,
                                realized_pnl=pos.realized_pnl,
                                close_reason=pos.close_reason,
                                closed_at=pos.closed_at,
                                commit=False,
                            )
                            closed_any = True
                    if closed_any:
                        await db.commit()
                        await ws_manager.broadcast("position_update", {"auto_target_closed": True})
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.debug("Target watcher tick error: %s", exc)

    async def _audit(
        self,
        db: AsyncSession,
        *,
        mode: str,
        action: str,
        request_payload: dict[str, Any],
        response_payload: Optional[dict[str, Any]] = None,
        broker_order_id: Optional[str] = None,
        trading_symbol: Optional[str] = None,
        status: str = "SUBMITTED",
        error_message: Optional[str] = None,
    ) -> None:
        db.add(
            TradeAuditRecord(
                mode=mode,
                action=action,
                broker_order_id=broker_order_id,
                trading_symbol=trading_symbol,
                status=status,
                request_payload=json.dumps(request_payload, default=str),
                response_payload=json.dumps(response_payload, default=str) if response_payload is not None else None,
                error_message=error_message,
            )
        )
        await db.commit()

    async def _resolve_contract_meta(
        self,
        db: AsyncSession,
        *,
        underlying: Optional[str],
        expiry_date: Optional[date],
        strike: Optional[float],
        option_type: Optional[str],
        exchange: str,
        trading_symbol: str,
        lot_size: Optional[int],
    ) -> tuple[str, str, int, float]:
        """Resolve exact Zebu tsym, exchange, lot_size, tick_size from instruments_cache when available."""
        if underlying and expiry_date and strike is not None and option_type:
            stmt = (
                select(InstrumentRecord)
                .where(
                    InstrumentRecord.underlying == underlying.upper(),
                    InstrumentRecord.expiry_date == expiry_date,
                    InstrumentRecord.strike == float(strike),
                    InstrumentRecord.option_type == option_type.upper(),
                )
                .limit(1)
            )
            res = await db.execute(stmt)
            rec = res.scalar_one_or_none()
            if rec is not None:
                return (rec.exchange, rec.trading_symbol, rec.lot_size, rec.tick_size)

            # Fallback: format canonical Zebu/NorenOMS option tsym (e.g. NIFTY22DEC26C26450)
            # instead of sending a spaced display label like "NIFTY 26450 CE" which Zebu rejects with HTTP 400.
            if " " in trading_symbol:
                cp = "C" if option_type.upper() == "CE" else "P"
                exp_part = expiry_date.strftime("%d%b%y").upper()
                strike_int = int(round(float(strike)))
                trading_symbol = f"{underlying.upper()}{exp_part}{cp}{strike_int}"

        resolved_exch = exchange.upper() if exchange else ("BFO" if (underlying or "").upper() == "SENSEX" else "NFO")
        resolved_lot = lot_size or CANONICAL_LOT_SIZES.get((underlying or "").upper(), 1)
        return (resolved_exch, trading_symbol, max(1, resolved_lot), 0.05)

    async def set_trading_mode(self, db: AsyncSession, mode: str) -> dict[str, Any]:
        target_mode = mode.strip().upper()
        if target_mode not in ("PAPER", "LIVE"):
            raise AppError("Trading mode must be PAPER or LIVE.", status_code=422, code="invalid_mode")

        cfg = await get_or_create_scanner_config(db)
        session = await self.broker.auth.get_active_session(db)
        broker_connected = session is not None

        if target_mode == "LIVE":
            if not broker_connected:
                raise BrokerNotConnectedError("Connect Zebu MYNT before enabling LIVE trading mode.")
            if cfg.kill_switch_active:
                raise AppError("Kill switch is active; cannot enable LIVE mode.", status_code=403, code="kill_switch_active")

        cfg.trading_mode = target_mode
        await db.commit()
        await db.refresh(cfg)
        await self._audit(
            db,
            mode=target_mode,
            action="SET_TRADING_MODE",
            request_payload={"mode": target_mode},
            response_payload={"mode": target_mode, "broker_connected": broker_connected},
            status="OK",
        )
        return {
            "mode": target_mode,
            "kill_switch_active": cfg.kill_switch_active,
            "live_allowed": broker_connected and not cfg.kill_switch_active,
        }

    async def place_order(
        self,
        db: AsyncSession,
        *,
        underlying: str,
        exchange: str,
        instrument_token: str,
        trading_symbol: str,
        expiry_date: Optional[date],
        strike: Optional[float],
        option_type: Optional[str],
        side: str,
        product: str,
        order_type: str,
        lots: int,
        lot_size: Optional[int] = None,
        price: float = 0.0,
        trigger_price: Optional[float] = None,
        retention: str = "DAY",
        target_pct: float = 5.0,
        idempotency_key: Optional[str] = None,
    ) -> dict[str, Any]:
        await self.rate_limiter.acquire()

        if lots <= 0:
            raise AppError("Lots must be at least 1.", status_code=422, code="invalid_lots")
        if lots > self.settings.max_order_lots:
            raise AppError(
                f"Order lots ({lots}) exceeds safety cap MAX_ORDER_LOTS ({self.settings.max_order_lots}).",
                status_code=422,
                code="max_order_lots_exceeded",
            )

        cfg = await get_or_create_scanner_config(db)
        mode = cfg.trading_mode if cfg.trading_mode in ("PAPER", "LIVE") else "PAPER"
        idem_key = (idempotency_key or str(uuid.uuid4())).strip()

        # Idempotency check
        existing_res = await db.execute(
            select(OrderRecord).where(OrderRecord.idempotency_key == idem_key).limit(1)
        )
        if existing_res.scalar_one_or_none() is not None:
            raise AppError("Duplicate order request rejected.", status_code=409, code="duplicate_order")

        resolved_exch, resolved_tsym, resolved_lot, tick_size = await self._resolve_contract_meta(
            db,
            underlying=underlying,
            expiry_date=expiry_date,
            strike=strike,
            option_type=option_type,
            exchange=exchange,
            trading_symbol=trading_symbol,
            lot_size=lot_size,
        )
        qty = lots * resolved_lot
        trantype = "B" if side.strip().upper() in ("B", "BUY") else "S"
        prd = self._map_product(product)
        prctyp = self._map_order_type(order_type)

        req_snapshot = {
            "underlying": underlying,
            "exch": resolved_exch,
            "tsym": resolved_tsym,
            "instrument_token": instrument_token,
            "trantype": trantype,
            "prd": prd,
            "prctyp": prctyp,
            "lots": lots,
            "lot_size": resolved_lot,
            "qty": qty,
            "prc": price,
            "trgprc": trigger_price,
            "ret": retention,
        }

        if mode == "LIVE":
            if cfg.kill_switch_active:
                raise AppError("Emergency kill switch is active.", status_code=403, code="kill_switch_active")
            session = await self.broker.auth.get_active_session(db)
            if session is None:
                raise BrokerNotConnectedError("Zebu MYNT session is not active.")
            self.broker.set_session(session)

            res = await self.order_client.place_order(
                session=session,
                exchange=resolved_exch,
                tsym=resolved_tsym,
                trantype=trantype,
                prd=prd,
                prctyp=prctyp,
                qty=qty,
                lot_size=resolved_lot,
                prc=price,
                trgprc=trigger_price,
                tick_size=tick_size,
                ret=retention,
            )

            order_rec_id: Optional[str] = None
            try:
                order_rec = OrderRecord(
                    idempotency_key=idem_key,
                    mode="LIVE",
                    broker_order_id=res.norenordno,
                    exchange=resolved_exch,
                    instrument_token=instrument_token,
                    trading_symbol=resolved_tsym,
                    side=trantype,
                    order_type=prctyp,
                    lots=lots,
                    lot_size=resolved_lot,
                    quantity=qty,
                    filled_quantity=res.fillshares,
                    avg_fill_price=res.avgprc,
                    status=res.status,
                    rejection_reason=res.rejreason,
                    raw_response=json.dumps(res.raw, default=str),
                )
                db.add(order_rec)
                await db.commit()
                await db.refresh(order_rec)
                order_rec_id = str(order_rec.id)

                await self._audit(
                    db,
                    mode="LIVE",
                    action="PLACE_ORDER",
                    request_payload=req_snapshot,
                    response_payload=res.raw,
                    broker_order_id=res.norenordno,
                    trading_symbol=resolved_tsym,
                    status=res.status,
                    error_message=res.rejreason or res.emsg,
                )
            except Exception as db_exc:
                # Never lose or fail the broker's response if local SQLite audit write hits contention
                logger.exception("Local audit persistence failed after Zebu PlaceOrder: %s", db_exc)
                await db.rollback()

            target_info: Optional[dict[str, Any]] = None
            if res.ok and res.norenordno and trantype == "B" and target_pct > 0:
                self._target_pct_by_tsym[resolved_tsym] = float(target_pct)
                if res.status == "COMPLETE":
                    entry_px = res.avgprc or (price if price > 0 else 0.0)
                    if entry_px <= 0:
                        q_now = self.broker.quote_cache.get_by_token(instrument_token)
                        if q_now and q_now.ltp and q_now.ltp > 0:
                            entry_px = q_now.ltp
                    target_info = await self._place_live_target_sell(
                        session=session,
                        entry_order_id=res.norenordno,
                        exch=resolved_exch,
                        tsym=resolved_tsym,
                        prd=prd,
                        qty=res.fillshares or qty,
                        lot_size=resolved_lot,
                        tick_size=tick_size,
                        entry_price=entry_px,
                        target_pct=float(target_pct),
                    )
                    if target_info is not None:
                        self._live_targets[res.norenordno] = target_info
                else:
                    # Entry order is OPEN/PENDING (e.g. Limit Buy); watcher will place target SELL LMT on fill
                    self._live_targets[res.norenordno] = {
                        "entry_order_id": res.norenordno,
                        "target_order_id": None,
                        "exch": resolved_exch,
                        "tsym": resolved_tsym,
                        "prd": prd,
                        "qty": qty,
                        "lot_size": resolved_lot,
                        "tick_size": tick_size,
                        "entry_price": price if price > 0 else 0.0,
                        "target_pct": float(target_pct),
                        "target_price": round_to_tick(price * (1.0 + target_pct / 100.0), tick_size) if price > 0 else 0.0,
                        "state": "WAITING_ENTRY",
                    }

            return {
                "ok": res.ok,
                "mode": "LIVE",
                "order_id": res.norenordno or order_rec_id or idem_key,
                "norenordno": res.norenordno,
                "status": res.status,
                "trading_symbol": resolved_tsym,
                "exchange": resolved_exch,
                "side": trantype,
                "quantity": qty,
                "avg_fill_price": res.avgprc,
                "target_pct": target_pct if trantype == "B" else None,
                "target_price": target_info.get("target_price") if target_info else None,
                "target_order_id": target_info.get("target_order_id") if target_info else None,
                "rejreason": res.rejreason,
                "emsg": res.emsg,
            }

        # --- PAPER MODE ---
        live_quote = self.broker.quote_cache.get_by_token(instrument_token)
        live_ltp = live_quote.ltp if (live_quote and live_quote.ltp and live_quote.ltp > 0) else None
        fill_price = (
            round_to_tick(price, tick_size)
            if (prctyp in ("LMT", "SL-LMT") and price > 0)
            else (live_ltp if live_ltp is not None else round_to_tick(max(0.05, price), tick_size))
        )
        paper_order_no = f"PAPER-{uuid.uuid4().hex[:8].upper()}"

        order_rec = OrderRecord(
            idempotency_key=idem_key,
            mode="PAPER",
            broker_order_id=paper_order_no,
            exchange=resolved_exch,
            instrument_token=instrument_token,
            trading_symbol=resolved_tsym,
            side=trantype,
            order_type=prctyp,
            lots=lots,
            lot_size=resolved_lot,
            quantity=qty,
            filled_quantity=qty,
            avg_fill_price=fill_price,
            status="COMPLETE",
        )
        db.add(order_rec)

        if trantype == "B":
            pos = PositionRecord(
                mode="PAPER",
                underlying=underlying.upper(),
                exchange=resolved_exch,
                instrument_token=instrument_token,
                trading_symbol=resolved_tsym,
                expiry_date=expiry_date or date.today(),
                strike=float(strike or 0.0),
                option_type=(option_type or "CE").upper(),
                lots=lots,
                lot_size=resolved_lot,
                quantity=qty,
                entry_price=fill_price,
                target_pct=target_pct,
                is_open=True,
            )
            db.add(pos)

        await db.commit()
        await db.refresh(order_rec)
        await self._audit(
            db,
            mode="PAPER",
            action="PLACE_ORDER",
            request_payload=req_snapshot,
            response_payload={"order_id": paper_order_no, "fill_price": fill_price, "status": "COMPLETE"},
            broker_order_id=paper_order_no,
            trading_symbol=resolved_tsym,
            status="COMPLETE",
        )
        return {
            "ok": True,
            "mode": "PAPER",
            "order_id": paper_order_no,
            "norenordno": paper_order_no,
            "status": "COMPLETE",
            "trading_symbol": resolved_tsym,
            "exchange": resolved_exch,
            "side": trantype,
            "quantity": qty,
            "avg_fill_price": fill_price,
            "rejreason": None,
            "emsg": None,
        }

    async def modify_order(
        self,
        db: AsyncSession,
        *,
        order_id: str,
        exchange: str,
        trading_symbol: str,
        qty: int,
        order_type: str,
        price: float,
        trigger_price: Optional[float] = None,
        lot_size: int = 1,
    ) -> dict[str, Any]:
        await self.rate_limiter.acquire()
        cfg = await get_or_create_scanner_config(db)
        mode = cfg.trading_mode if cfg.trading_mode in ("PAPER", "LIVE") else "PAPER"
        prctyp = self._map_order_type(order_type)

        if mode == "LIVE":
            session = await self.broker.auth.get_active_session(db)
            if session is None:
                raise BrokerNotConnectedError("Zebu MYNT session is not active.")
            res = await self.order_client.modify_order(
                session=session,
                norenordno=order_id,
                exchange=exchange,
                tsym=trading_symbol,
                qty=qty,
                prctyp=prctyp,
                prc=price,
                trgprc=trigger_price,
                lot_size=lot_size,
            )
            await self._audit(
                db,
                mode="LIVE",
                action="MODIFY_ORDER",
                request_payload={"order_id": order_id, "qty": qty, "prctyp": prctyp, "prc": price},
                response_payload=res.raw,
                broker_order_id=order_id,
                trading_symbol=trading_symbol,
                status=res.status,
                error_message=res.rejreason,
            )
            return {
                "ok": res.ok,
                "mode": "LIVE",
                "order_id": res.norenordno or order_id,
                "status": res.status,
                "rejreason": res.rejreason,
                "emsg": res.emsg,
            }

        res_q = await db.execute(
            select(OrderRecord).where(OrderRecord.broker_order_id == order_id).limit(1)
        )
        rec = res_q.scalar_one_or_none()
        if rec is None:
            raise AppError(f"Paper order {order_id} not found.", status_code=404, code="order_not_found")
        rec.quantity = qty
        rec.order_type = prctyp
        rec.avg_fill_price = round_to_tick(price) if price > 0 else rec.avg_fill_price
        await db.commit()
        await self._audit(
            db,
            mode="PAPER",
            action="MODIFY_ORDER",
            request_payload={"order_id": order_id, "qty": qty, "prctyp": prctyp, "prc": price},
            response_payload={"status": "MODIFIED"},
            broker_order_id=order_id,
            trading_symbol=rec.trading_symbol,
            status="MODIFIED",
        )
        return {"ok": True, "mode": "PAPER", "order_id": order_id, "status": "MODIFIED", "rejreason": None, "emsg": None}

    async def cancel_order(self, db: AsyncSession, *, order_id: str) -> dict[str, Any]:
        await self.rate_limiter.acquire()
        cfg = await get_or_create_scanner_config(db)
        mode = cfg.trading_mode if cfg.trading_mode in ("PAPER", "LIVE") else "PAPER"

        if mode == "LIVE":
            session = await self.broker.auth.get_active_session(db)
            if session is None:
                raise BrokerNotConnectedError("Zebu MYNT session is not active.")
            res = await self.order_client.cancel_order(session=session, norenordno=order_id)
            await self._audit(
                db,
                mode="LIVE",
                action="CANCEL_ORDER",
                request_payload={"order_id": order_id},
                response_payload=res.raw,
                broker_order_id=order_id,
                status=res.status,
                error_message=res.rejreason,
            )
            return {
                "ok": res.ok,
                "mode": "LIVE",
                "order_id": res.norenordno or order_id,
                "status": res.status,
                "rejreason": res.rejreason,
                "emsg": res.emsg,
            }

        res_q = await db.execute(
            select(OrderRecord).where(OrderRecord.broker_order_id == order_id).limit(1)
        )
        rec = res_q.scalar_one_or_none()
        if rec is None:
            raise AppError(f"Paper order {order_id} not found.", status_code=404, code="order_not_found")
        rec.status = "CANCELLED"
        await db.commit()
        await self._audit(
            db,
            mode="PAPER",
            action="CANCEL_ORDER",
            request_payload={"order_id": order_id},
            response_payload={"status": "CANCELLED"},
            broker_order_id=order_id,
            trading_symbol=rec.trading_symbol,
            status="CANCELLED",
        )
        return {"ok": True, "mode": "PAPER", "order_id": order_id, "status": "CANCELLED", "rejreason": None, "emsg": None}

    async def get_orders_and_trades(self, db: AsyncSession) -> dict[str, Any]:
        cfg = await get_or_create_scanner_config(db)
        mode = cfg.trading_mode if cfg.trading_mode in ("PAPER", "LIVE") else "PAPER"

        if mode == "LIVE":
            session = await self.broker.auth.get_active_session(db)
            if session is None:
                return {"mode": "LIVE", "orders": [], "trades": []}
            orders = await self.order_client.get_order_book(session=session)
            trades = await self.order_client.get_trade_book(session=session)
            return {"mode": "LIVE", "orders": orders, "trades": trades}

        res = await db.execute(
            select(OrderRecord)
            .where(OrderRecord.mode == "PAPER")
            .order_by(desc(OrderRecord.created_at))
            .limit(50)
        )
        rows = list(res.scalars().all())
        orders = [
            {
                "norenordno": r.broker_order_id or str(r.id),
                "tsym": r.trading_symbol,
                "exch": r.exchange,
                "trantype": r.side,
                "prd": "M",
                "prctyp": r.order_type,
                "qty": r.quantity,
                "fillshares": r.filled_quantity,
                "prc": r.avg_fill_price or 0.0,
                "avgprc": r.avg_fill_price or 0.0,
                "status": r.status,
                "rejreason": r.rejection_reason,
                "norentm": r.created_at.isoformat() if r.created_at else "",
            }
            for r in rows
        ]
        return {"mode": "PAPER", "orders": orders, "trades": []}

    async def get_positions(self, db: AsyncSession) -> dict[str, Any]:
        cfg = await get_or_create_scanner_config(db)
        mode = cfg.trading_mode if cfg.trading_mode in ("PAPER", "LIVE") else "PAPER"

        if mode == "LIVE":
            session = await self.broker.auth.get_active_session(db)
            if session is None:
                return {
                    "mode": "LIVE",
                    "positions": [],
                    "closed_positions": [],
                    "open_pnl": 0.0,
                    "booked_pnl": 0.0,
                }
            live_pos = await self.order_client.get_positions(session=session)
            # Attach active auto-target metadata to matching open positions & derive closed_positions
            active_by_sym: dict[tuple[str, str, str], dict[str, Any]] = {}
            for info in self._live_targets.values():
                key = (str(info.get("exch")), str(info.get("tsym")), str(info.get("prd")))
                active_by_sym[key] = info

            closed_live: list[dict[str, Any]] = []
            for idx_pos, p in enumerate(live_pos):
                exch = str(p.get("exch") or "")
                tsym = str(p.get("tsym") or "")
                prd = str(p.get("prd") or "M")
                netqty = int(p.get("netqty") or 0)
                t_info = active_by_sym.get((exch, tsym, prd))
                if netqty != 0:
                    if t_info:
                        p["target_pct"] = t_info.get("target_pct")
                        p["target_price"] = t_info.get("target_price")
                        p["target_order_id"] = t_info.get("target_order_id")
                else:
                    # Position is flat today -> include in Closed today with exact % closed at
                    buy_avg = float(p.get("daybuyavgprc") or p.get("netavgprc") or 0.0)
                    sell_avg = float(p.get("daysellavgprc") or 0.0)
                    rpnl = float(p.get("rpnl") or 0.0)
                    if int(p.get("daysellqty") or 0) > 0 or rpnl != 0.0:
                        close_pct: Optional[float] = None
                        if buy_avg > 0 and sell_avg > 0:
                            close_pct = round(((sell_avg - buy_avg) / buy_avg) * 100.0, 2)
                        tgt = self._target_pct_by_tsym.get(tsym)
                        if tgt is not None and close_pct is not None and close_pct >= (tgt - 0.35):
                            reason = f"Target +{int(round(tgt))}% hit"
                        else:
                            reason = "Closed"
                        closed_at_now = datetime.now(timezone.utc)
                        today_ist = closed_at_now.astimezone(IST).date()
                        sold_qty = int(p.get("daysellqty") or p.get("daybuyqty") or 0)
                        closed_live.append(
                            {
                                "id": idx_pos + 1,
                                "mode": "LIVE",
                                "trading_symbol": tsym,
                                "exchange": exch,
                                "close_reason": reason,
                                "entry_price": round(buy_avg, 2) if buy_avg > 0 else None,
                                "exit_price": round(sell_avg, 2) if sell_avg > 0 else None,
                                "close_pct": close_pct,
                                "realized_pnl": round(rpnl, 2),
                                "closed_at": closed_at_now.isoformat(),
                            }
                        )
                        if _is_trade_history_sync_window(closed_at_now):
                            try:
                                await self.upsert_trade_history(
                                    db,
                                    trade_uid=f"LIVE:{today_ist.isoformat()}:{exch}:{tsym}:{prd}",
                                    trade_date=today_ist,
                                    mode="LIVE",
                                    exchange=exch,
                                    trading_symbol=tsym,
                                    quantity=sold_qty,
                                    entry_price=round(buy_avg, 2) if buy_avg > 0 else None,
                                    exit_price=round(sell_avg, 2) if sell_avg > 0 else None,
                                    close_pct=close_pct,
                                    realized_pnl=round(rpnl, 2),
                                    close_reason=reason,
                                    closed_at=closed_at_now,
                                    commit=True,
                                )
                            except Exception as hist_exc:
                                logger.debug("Live trade_history sync skipped for %s: %s", tsym, hist_exc)
                                await db.rollback()
                    # Clean up completed target tracker once position is flat
                    for eid, info in list(self._live_targets.items()):
                        if (
                            info.get("exch") == exch
                            and info.get("tsym") == tsym
                            and info.get("prd") == prd
                            and info.get("state") == "TARGET_PLACED"
                        ):
                            self._live_targets.pop(eid, None)

            open_pnl = sum(float(p.get("urmtom") or 0.0) for p in live_pos if int(p.get("netqty") or 0) != 0)
            booked_pnl = sum(float(p.get("rpnl") or 0.0) for p in live_pos)
            return {
                "mode": "LIVE",
                "positions": live_pos,
                "closed_positions": closed_live,
                "open_pnl": round(open_pnl, 2),
                "booked_pnl": round(booked_pnl, 2),
            }

        open_res = await db.execute(
            select(PositionRecord)
            .where(PositionRecord.mode == "PAPER", PositionRecord.is_open.is_(True))
            .order_by(desc(PositionRecord.opened_at))
        )
        closed_res = await db.execute(
            select(PositionRecord)
            .where(PositionRecord.mode == "PAPER", PositionRecord.is_open.is_(False))
            .order_by(desc(PositionRecord.closed_at))
            .limit(20)
        )
        open_rows = list(open_res.scalars().all())
        closed_rows = list(closed_res.scalars().all())

        positions_payload = []
        open_pnl = 0.0
        for p in open_rows:
            q = self.broker.quote_cache.get_by_token(p.instrument_token)
            ltp = q.ltp if (q and q.ltp is not None) else p.entry_price
            urmtom = round((ltp - p.entry_price) * p.quantity, 2)
            open_pnl += urmtom
            positions_payload.append(
                {
                    "id": p.id,
                    "tsym": p.trading_symbol,
                    "exch": p.exchange,
                    "prd": "M",
                    "token": p.instrument_token,
                    "underlying": p.underlying,
                    "expiry_date": p.expiry_date.isoformat(),
                    "strike": p.strike,
                    "option_type": p.option_type,
                    "lots": p.lots,
                    "lot_size": p.lot_size,
                    "netqty": p.quantity,
                    "netavgprc": p.entry_price,
                    "lp": ltp,
                    "target_pct": p.target_pct,
                    "target_price": round_to_tick(p.entry_price * (1.0 + p.target_pct / 100.0)),
                    "urmtom": urmtom,
                    "rpnl": 0.0,
                }
            )
        booked_pnl = round(sum(float(c.realized_pnl or 0.0) for c in closed_rows), 2)
        return {
            "mode": "PAPER",
            "positions": positions_payload,
            "open_pnl": round(open_pnl, 2),
            "booked_pnl": booked_pnl,
        }

    async def square_off_position(
        self,
        db: AsyncSession,
        *,
        position_id: Optional[int] = None,
        exchange: Optional[str] = None,
        tsym: Optional[str] = None,
        prd: str = "M",
        netqty: Optional[int] = None,
        lot_size: int = 1,
    ) -> dict[str, Any]:
        await self.rate_limiter.acquire()
        cfg = await get_or_create_scanner_config(db)
        mode = cfg.trading_mode if cfg.trading_mode in ("PAPER", "LIVE") else "PAPER"

        if mode == "LIVE":
            session = await self.broker.auth.get_active_session(db)
            if session is None:
                raise BrokerNotConnectedError("Zebu MYNT session is not active.")
            if not exchange or not tsym or not netqty:
                raise AppError("exchange, tsym, and netqty are required for live square-off.", status_code=422)
            # Cancel any pending auto-target SELL LIMIT order before squaring off manually
            await self._cancel_live_targets_for_symbol(
                session=session,
                exch=exchange,
                tsym=tsym,
                prd=prd,
            )
            res = await self.order_client.square_off_position(
                session=session,
                exchange=exchange,
                tsym=tsym,
                prd=prd,
                netqty=netqty,
                lot_size=lot_size,
            )
            await self._audit(
                db,
                mode="LIVE",
                action="SQUARE_OFF",
                request_payload={"exch": exchange, "tsym": tsym, "prd": prd, "netqty": netqty},
                response_payload=res.raw,
                broker_order_id=res.norenordno,
                trading_symbol=tsym,
                status=res.status,
                error_message=res.rejreason,
            )
            return {
                "ok": res.ok,
                "mode": "LIVE",
                "order_id": res.norenordno,
                "status": res.status,
                "rejreason": res.rejreason,
                "emsg": res.emsg,
            }

        stmt = select(PositionRecord).where(PositionRecord.mode == "PAPER", PositionRecord.is_open.is_(True))
        if position_id is not None:
            stmt = stmt.where(PositionRecord.id == position_id)
        elif tsym:
            stmt = stmt.where(PositionRecord.trading_symbol == tsym)
        res_q = await db.execute(stmt.limit(1))
        pos = res_q.scalar_one_or_none()
        if pos is None:
            raise AppError("Open paper position not found.", status_code=404, code="position_not_found")

        q = self.broker.quote_cache.get_by_token(pos.instrument_token)
        exit_px = q.ltp if (q and q.ltp is not None) else pos.entry_price
        pos.exit_price = exit_px
        pos.realized_pnl = round((exit_px - pos.entry_price) * pos.quantity, 2)
        pos.close_reason = "Exited manually"
        pos.is_open = False
        pos.closed_at = datetime.now(timezone.utc)
        await self.upsert_trade_history(
            db,
            trade_uid=f"PAPER:{pos.id}",
            trade_date=pos.closed_at.astimezone(IST).date(),
            mode="PAPER",
            exchange=pos.exchange,
            trading_symbol=pos.trading_symbol,
            underlying=pos.underlying,
            strike=pos.strike,
            option_type=pos.option_type,
            quantity=pos.quantity,
            entry_price=pos.entry_price,
            exit_price=exit_px,
            realized_pnl=pos.realized_pnl,
            close_reason=pos.close_reason,
            closed_at=pos.closed_at,
            commit=False,
        )
        await db.commit()
        await self._audit(
            db,
            mode="PAPER",
            action="SQUARE_OFF",
            request_payload={"position_id": pos.id, "tsym": pos.trading_symbol},
            response_payload={"exit_price": exit_px, "realized_pnl": pos.realized_pnl},
            trading_symbol=pos.trading_symbol,
            status="CLOSED",
        )
        return {
            "ok": True,
            "mode": "PAPER",
            "order_id": f"EXIT-{pos.id}",
            "status": "CLOSED",
            "realized_pnl": pos.realized_pnl,
            "rejreason": None,
            "emsg": None,
        }

    async def square_off_all(self, db: AsyncSession) -> dict[str, Any]:
        cfg = await get_or_create_scanner_config(db)
        mode = cfg.trading_mode if cfg.trading_mode in ("PAPER", "LIVE") else "PAPER"

        if mode == "LIVE":
            session = await self.broker.auth.get_active_session(db)
            if session is None:
                raise BrokerNotConnectedError("Zebu MYNT session is not active.")
            # Cancel all pending auto-target orders before squaring off all positions
            for eid, info in list(self._live_targets.items()):
                t_ord = info.get("target_order_id")
                if t_ord and info.get("state") == "TARGET_PLACED":
                    try:
                        await self.order_client.cancel_order(session=session, norenordno=str(t_ord))
                    except Exception:
                        pass
                self._live_targets.pop(eid, None)
            results = await self.order_client.square_off_all(session=session)
            await self._audit(
                db,
                mode="LIVE",
                action="SQUARE_OFF_ALL",
                request_payload={"count": len(results)},
                response_payload={"orders": [r.norenordno for r in results]},
                status="SUBMITTED",
            )
            return {
                "ok": all(r.ok for r in results),
                "mode": "LIVE",
                "closed_count": len(results),
                "results": [
                    {"order_id": r.norenordno, "status": r.status, "rejreason": r.rejreason}
                    for r in results
                ],
            }

        res_q = await db.execute(
            select(PositionRecord).where(PositionRecord.mode == "PAPER", PositionRecord.is_open.is_(True))
        )
        open_positions = list(res_q.scalars().all())
        now = datetime.now(timezone.utc)
        for pos in open_positions:
            q = self.broker.quote_cache.get_by_token(pos.instrument_token)
            exit_px = q.ltp if (q and q.ltp is not None) else pos.entry_price
            pos.exit_price = exit_px
            pos.realized_pnl = round((exit_px - pos.entry_price) * pos.quantity, 2)
            pos.close_reason = "Square-off all"
            pos.is_open = False
            pos.closed_at = now
            await self.upsert_trade_history(
                db,
                trade_uid=f"PAPER:{pos.id}",
                trade_date=now.astimezone(IST).date(),
                mode="PAPER",
                exchange=pos.exchange,
                trading_symbol=pos.trading_symbol,
                underlying=pos.underlying,
                strike=pos.strike,
                option_type=pos.option_type,
                quantity=pos.quantity,
                entry_price=pos.entry_price,
                exit_price=exit_px,
                realized_pnl=pos.realized_pnl,
                close_reason=pos.close_reason,
                closed_at=now,
                commit=False,
            )
        await db.commit()
        await self._audit(
            db,
            mode="PAPER",
            action="SQUARE_OFF_ALL",
            request_payload={"count": len(open_positions)},
            response_payload={"closed_count": len(open_positions)},
            status="CLOSED",
        )
        return {"ok": True, "mode": "PAPER", "closed_count": len(open_positions), "results": []}

    async def get_limits(self, db: AsyncSession) -> dict[str, Any]:
        cfg = await get_or_create_scanner_config(db)
        mode = cfg.trading_mode if cfg.trading_mode in ("PAPER", "LIVE") else "PAPER"
        session = await self.broker.auth.get_active_session(db)
        if session is not None:
            limits = await self.order_client.get_limits(session=session)
            return {"mode": mode, "zebu_connected": True, **limits}
        return {
            "mode": mode,
            "zebu_connected": False,
            "cash": 0.0,
            "marginused": 0.0,
            "payin": 0.0,
            "payout": 0.0,
            "available_margin": 0.0,
        }

    async def upsert_trade_history(
        self,
        db: AsyncSession,
        *,
        trade_uid: str,
        trade_date: date,
        mode: str,
        exchange: str,
        trading_symbol: str,
        quantity: int,
        realized_pnl: float,
        close_reason: str,
        entry_price: Optional[float] = None,
        exit_price: Optional[float] = None,
        close_pct: Optional[float] = None,
        underlying: Optional[str] = None,
        strike: Optional[float] = None,
        option_type: Optional[str] = None,
        closed_at: Optional[datetime] = None,
        commit: bool = True,
    ) -> TradeHistoryRecord:
        computed_pct = close_pct
        if computed_pct is None and entry_price and entry_price > 0 and exit_price is not None:
            computed_pct = round(((exit_price - entry_price) / entry_price) * 100.0, 2)

        if trade_uid.startswith("LIVE:") and mode.upper() == "LIVE" and trading_symbol:
            auto_res = await db.execute(
                select(TradeHistoryRecord)
                .where(
                    TradeHistoryRecord.trade_date == trade_date,
                    TradeHistoryRecord.mode == "LIVE",
                    TradeHistoryRecord.trading_symbol == trading_symbol,
                    or_(
                        TradeHistoryRecord.trade_uid.like("AUTO40-%"),
                        TradeHistoryRecord.trade_uid.like("AUTO800-%"),
                    ),
                )
                .limit(1)
            )
            existing_auto = auto_res.scalar_one_or_none()
            if existing_auto is not None:
                return existing_auto

        res = await db.execute(
            select(TradeHistoryRecord).where(TradeHistoryRecord.trade_uid == trade_uid).limit(1)
        )
        rec = res.scalar_one_or_none()
        if rec is None:
            rec = TradeHistoryRecord(
                trade_uid=trade_uid,
                trade_date=trade_date,
                mode=mode.upper(),
                exchange=exchange.upper(),
                trading_symbol=trading_symbol,
                underlying=underlying,
                strike=strike,
                option_type=option_type,
                quantity=quantity,
                entry_price=entry_price,
                exit_price=exit_price,
                close_pct=computed_pct,
                realized_pnl=round(realized_pnl, 2),
                close_reason=close_reason,
                closed_at=closed_at or datetime.now(timezone.utc),
            )
            db.add(rec)
        else:
            rec.quantity = quantity
            rec.entry_price = entry_price
            rec.exit_price = exit_price
            rec.close_pct = computed_pct
            rec.realized_pnl = round(realized_pnl, 2)
            rec.close_reason = close_reason
            if closed_at is not None:
                rec.closed_at = closed_at
        if commit:
            await db.commit()
        return rec

    @staticmethod
    def _dedupe_automated_live_rows(rows: list[TradeHistoryRecord]) -> list[TradeHistoryRecord]:
        """
        When the main website Zebu account is also used by an automation engine
        (NIFTY 390 40% or ₹800), Zebu PositionBook can sync a `LIVE:...` row for
        the same symbol/date that the automation already recorded under
        `AUTO40-...` / `AUTO800-...`. Keep ONLY the automation row so each trade
        is counted strictly once in the Trade Calendar.
        """
        auto_keys = {
            (r.trade_date, (r.trading_symbol or "").strip().upper())
            for r in rows
            if (r.mode or "").upper() == "LIVE"
            and (r.trade_uid or "").startswith(("AUTO40-", "AUTO800-"))
            and (r.trading_symbol or "").strip()
        }
        if not auto_keys:
            return rows
        return [
            r
            for r in rows
            if not (
                (r.mode or "").upper() == "LIVE"
                and (r.trade_uid or "").startswith("LIVE:")
                and (r.trade_date, (r.trading_symbol or "").strip().upper()) in auto_keys
            )
        ]

    async def get_trade_calendar_month(
        self,
        db: AsyncSession,
        *,
        year: int,
        month: int,
    ) -> dict[str, Any]:
        last_day = calendar.monthrange(year, month)[1]
        start_dt = date(year, month, 1)
        end_dt = date(year, month, last_day)

        res = await db.execute(
            select(TradeHistoryRecord)
            .where(
                TradeHistoryRecord.trade_date >= start_dt,
                TradeHistoryRecord.trade_date <= end_dt,
            )
            .order_by(TradeHistoryRecord.trade_date, TradeHistoryRecord.closed_at)
        )
        rows = self._dedupe_automated_live_rows(list(res.scalars().all()))

        by_day: dict[str, dict[str, Any]] = {}
        month_pnl = 0.0
        for r in rows:
            key = r.trade_date.isoformat()
            bucket = by_day.setdefault(
                key,
                {"date": key, "trade_count": 0, "wins": 0, "losses": 0, "net_pnl": 0.0},
            )
            pnl = float(r.realized_pnl or 0.0)
            bucket["trade_count"] += 1
            bucket["net_pnl"] = round(bucket["net_pnl"] + pnl, 2)
            if pnl >= 0:
                bucket["wins"] += 1
            else:
                bucket["losses"] += 1
            month_pnl += pnl

        return {
            "year": year,
            "month": month,
            "total_trades": len(rows),
            "month_pnl": round(month_pnl, 2),
            "days": by_day,
        }

    async def get_trades_by_date(
        self,
        db: AsyncSession,
        *,
        target_date: date,
    ) -> dict[str, Any]:
        res = await db.execute(
            select(TradeHistoryRecord)
            .where(TradeHistoryRecord.trade_date == target_date)
            .order_by(desc(TradeHistoryRecord.closed_at))
        )
        rows = self._dedupe_automated_live_rows(list(res.scalars().all()))
        net_pnl = round(sum(float(r.realized_pnl or 0.0) for r in rows), 2)
        wins = sum(1 for r in rows if float(r.realized_pnl or 0.0) >= 0)
        losses = len(rows) - wins

        return {
            "date": target_date.isoformat(),
            "total_trades": len(rows),
            "wins": wins,
            "losses": losses,
            "net_pnl": net_pnl,
            "trades": [
                {
                    "id": r.id,
                    "trade_date": r.trade_date.isoformat(),
                    "mode": r.mode,
                    "exchange": r.exchange,
                    "trading_symbol": r.trading_symbol,
                    "underlying": r.underlying,
                    "strike": r.strike,
                    "option_type": r.option_type,
                    "quantity": r.quantity,
                    "entry_price": r.entry_price,
                    "exit_price": r.exit_price,
                    "close_pct": r.close_pct,
                    "realized_pnl": round(float(r.realized_pnl or 0.0), 2),
                    "close_reason": r.close_reason,
                    "closed_at": r.closed_at.isoformat() if r.closed_at else "",
                }
                for r in rows
            ],
        }

    @staticmethod
    def _map_product(product: str) -> str:
        p = product.strip().upper()
        if p in ("M", "NRML", "CARRYFORWARD"):
            return "M"
        if p in ("I", "MIS", "INTRADAY"):
            return "I"
        if p in ("H", "CO", "COVER"):
            return "H"
        if p in ("B", "BO", "BRACKET"):
            return "B"
        return "M"

    @staticmethod
    def _map_order_type(order_type: str) -> str:
        t = order_type.strip().upper()
        if t in ("MKT", "MARKET"):
            return "MKT"
        if t in ("LMT", "LIMIT"):
            return "LMT"
        if t in ("SL-LMT", "SL", "SLLMT"):
            return "SL-LMT"
        if t in ("SL-MKT", "SL-M", "SLM"):
            return "SL-MKT"
        return "MKT"


order_manager = OrderManager()
