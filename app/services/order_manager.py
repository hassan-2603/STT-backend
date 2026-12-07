import asyncio
from collections import deque
from datetime import date, datetime, timezone
import json
import logging
import time
from typing import Any, Optional
import uuid

from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.brokers.zebu_broker import ZebuMyntBroker, zebu_broker
from app.brokers.zebu_orders import ZebuOrderClient, round_to_tick
from app.core.config import Settings, get_settings
from app.core.exceptions import AppError, BrokerNotConnectedError
from app.models.db_models import (
    InstrumentRecord,
    OrderRecord,
    PositionRecord,
    TradeAuditRecord,
)
from app.services.config_service import get_or_create_scanner_config

logger = logging.getLogger(__name__)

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
                return {"mode": "LIVE", "positions": [], "open_pnl": 0.0, "booked_pnl": 0.0}
            live_pos = await self.order_client.get_positions(session=session)
            open_pnl = sum(float(p.get("urmtom") or 0.0) for p in live_pos)
            booked_pnl = sum(float(p.get("rpnl") or 0.0) for p in live_pos)
            return {
                "mode": "LIVE",
                "positions": live_pos,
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
