"""
Isolated order execution, freeze-quantity slicing, partial-fill handling,
and broker order reconciliation for the NIFTY 390 Averaging Strategy.

Reuses the existing ZebuOrderClient and SebiOrderRateLimiter without
modifying manual trading workflows.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
from typing import Any, Optional
import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.brokers.zebu_auth import ZebuSession
from app.brokers.zebu_orders import ZebuOrderClient, round_to_tick
from app.models.db_models import Auto390OrderRecord
from app.services.order_manager import SebiOrderRateLimiter
from app.strategies.nifty_390_auto.math_rules import slice_quantity_for_freeze

logger = logging.getLogger(__name__)


@dataclass
class OrderGroupSummary:
    order_group_id: str
    intended_qty: int
    filled_qty: int
    remaining_qty: int
    avg_fill_price: Optional[float]
    status: str  # OPEN | PARTIAL | COMPLETE | REJECTED | CANCELLED | UNCERTAIN
    broker_order_ids: list[str]
    rejection_reason: Optional[str] = None


class Auto390OrderExecutor:
    """
    Executes and reconciles sliced broker orders for NIFTY 390 Auto Strategy.
    Supports both PAPER (deterministic dry-run) and LIVE (real Zebu MYNT).
    """

    def __init__(
        self,
        *,
        order_client: ZebuOrderClient,
        rate_limiter: Optional[SebiOrderRateLimiter] = None,
    ) -> None:
        self.order_client = order_client
        self.rate_limiter = rate_limiter or SebiOrderRateLimiter(max_orders_per_sec=9.0)

    async def submit_group_order(
        self,
        db: AsyncSession,
        *,
        mode: str,
        session: Optional[ZebuSession],
        side: str,
        purpose: str,
        exchange: str,
        trading_symbol: str,
        trantype: str,
        order_type: str,
        total_lots: int,
        lot_size: int,
        freeze_qty_units: int,
        limit_price: float = 0.0,
        tick_size: float = 0.05,
        product: str = "NRML",
        simulated_fill_price: Optional[float] = None,
        order_group_id: Optional[str] = None,
    ) -> OrderGroupSummary:
        """
        Submit a logical strategy order, automatically sliced into freeze-safe
        exchange orders with unique idempotency keys persisted in `auto390_orders`.
        """
        group_id = order_group_id or f"A390-{side}-{purpose}-{uuid.uuid4().hex[:10].upper()}"
        slices = slice_quantity_for_freeze(total_lots, lot_size, freeze_qty_units)
        if not slices:
            return OrderGroupSummary(
                order_group_id=group_id,
                intended_qty=0,
                filled_qty=0,
                remaining_qty=0,
                avg_fill_price=None,
                status="REJECTED",
                broker_order_ids=[],
                rejection_reason="Zero quantity order",
            )

        prd = "M" if product.upper() in ("M", "NRML") else "I"
        prctyp = "MKT" if order_type.upper() in ("MKT", "MARKET") else "LMT"
        norm_price = 0.0 if prctyp == "MKT" else round_to_tick(limit_price, tick_size)

        broker_ids: list[str] = []
        for idx, slice_qty in enumerate(slices):
            idem_key = f"{group_id}:S{idx}"
            existing = (
                await db.execute(
                    select(Auto390OrderRecord)
                    .where(Auto390OrderRecord.idempotency_key == idem_key)
                    .limit(1)
                )
            ).scalar_one_or_none()
            if existing is not None:
                if existing.broker_order_id:
                    broker_ids.append(existing.broker_order_id)
                continue

            rec = Auto390OrderRecord(
                idempotency_key=idem_key,
                order_group_id=group_id,
                side=side.upper(),
                purpose=purpose.upper(),
                mode=mode.upper(),
                exchange=exchange.upper(),
                trading_symbol=trading_symbol,
                trantype=trantype.upper(),
                order_type=prctyp,
                intended_qty=slice_qty,
                filled_qty=0,
                remaining_qty=slice_qty,
                limit_price=norm_price,
                status="SUBMITTED",
            )
            db.add(rec)
            await db.commit()
            await db.refresh(rec)

            if mode.upper() == "PAPER":
                # Deterministic dry-run: MKT fills immediately; LMT rests OPEN until price matches
                if prctyp == "MKT":
                    fill_px = simulated_fill_price if (simulated_fill_price and simulated_fill_price > 0) else norm_price
                    rec.broker_order_id = f"PAPER-{uuid.uuid4().hex[:8].upper()}"
                    rec.filled_qty = slice_qty
                    rec.remaining_qty = 0
                    rec.avg_fill_price = round(fill_px, 2) if fill_px > 0 else 0.0
                    rec.status = "COMPLETE"
                else:
                    rec.broker_order_id = f"PAPER-{uuid.uuid4().hex[:8].upper()}"
                    rec.status = "OPEN"
                rec.updated_at = datetime.now(timezone.utc)
                await db.commit()
                if rec.broker_order_id:
                    broker_ids.append(rec.broker_order_id)
                continue

            # --- LIVE MODE (Real Zebu MYNT via existing ZebuOrderClient) ---
            if session is None:
                rec.status = "REJECTED"
                rec.rejection_reason = "Zebu MYNT session is not active"
                await db.commit()
                continue

            try:
                await self.rate_limiter.acquire()
                res = await self.order_client.place_order(
                    session=session,
                    exchange=exchange,
                    tsym=trading_symbol,
                    trantype=trantype,
                    prd=prd,
                    prctyp=prctyp,
                    qty=slice_qty,
                    lot_size=lot_size,
                    prc=norm_price,
                    tick_size=tick_size,
                    ret="DAY",
                    remarks=f"A390_{side}_{purpose}",
                )
                rec.broker_order_id = res.norenordno
                rec.filled_qty = res.fillshares
                rec.remaining_qty = max(0, slice_qty - res.fillshares)
                rec.avg_fill_price = res.avgprc
                rec.rejection_reason = res.rejreason or res.emsg
                rec.raw_response = json.dumps(res.raw, default=str)
                if not res.ok:
                    rec.status = "REJECTED"
                elif res.status == "COMPLETE" or (res.fillshares >= slice_qty and slice_qty > 0):
                    rec.status = "COMPLETE"
                elif res.fillshares > 0:
                    rec.status = "PARTIAL"
                else:
                    rec.status = "OPEN" if res.status in ("OPEN", "PENDING", "TRIGGER_PENDING") else "ACCEPTED"
                rec.updated_at = datetime.now(timezone.utc)
                await db.commit()
                if res.norenordno:
                    broker_ids.append(res.norenordno)
            except Exception as exc:
                # Never assume a failed/timed-out API call was NOT placed; mark UNCERTAIN for reconciliation
                logger.exception("Uncertain Zebu order response for %s: %s", idem_key, exc)
                rec.status = "UNCERTAIN"
                rec.rejection_reason = str(exc)
                rec.updated_at = datetime.now(timezone.utc)
                await db.commit()

        return await self.summarize_group(db, group_id)

    async def poll_group_status(
        self,
        db: AsyncSession,
        *,
        order_group_id: str,
        mode: str,
        session: Optional[ZebuSession],
        current_ltp: Optional[float] = None,
    ) -> OrderGroupSummary:
        """
        Poll actual execution status from Zebu `SingleOrdHist` (or simulate limit fills in PAPER mode).
        Updates `auto390_orders` with confirmed broker fillshares & avgprc.
        """
        rows = list(
            (
                await db.execute(
                    select(Auto390OrderRecord)
                    .where(Auto390OrderRecord.order_group_id == order_group_id)
                    .order_by(Auto390OrderRecord.id)
                )
            )
            .scalars()
            .all()
        )
        if not rows:
            return OrderGroupSummary(
                order_group_id=order_group_id,
                intended_qty=0,
                filled_qty=0,
                remaining_qty=0,
                avg_fill_price=None,
                status="CANCELLED",
                broker_order_ids=[],
            )

        for rec in rows:
            if rec.status in ("COMPLETE", "REJECTED", "CANCELLED"):
                continue

            if mode.upper() == "PAPER":
                if current_ltp is not None and current_ltp > 0:
                    should_fill = (
                        (rec.trantype == "B" and current_ltp <= rec.limit_price)
                        or (rec.trantype == "S" and current_ltp >= rec.limit_price)
                        or rec.order_type == "MKT"
                    )
                    if should_fill:
                        rec.filled_qty = rec.intended_qty
                        rec.remaining_qty = 0
                        if rec.order_type == "LMT":
                            rec.avg_fill_price = (
                                min(current_ltp, rec.limit_price)
                                if rec.trantype == "B"
                                else max(current_ltp, rec.limit_price)
                            )
                        else:
                            rec.avg_fill_price = current_ltp
                        rec.status = "COMPLETE"
                        rec.updated_at = datetime.now(timezone.utc)
                continue

            # LIVE mode: verify with broker SingleOrdHist / OrderBook
            if session is None or not rec.broker_order_id:
                continue
            try:
                hist = await self.order_client.get_single_order_history(
                    session=session,
                    norenordno=rec.broker_order_id,
                )
                if not hist:
                    continue
                latest = hist[0]
                st = str(latest.get("status") or "").upper()
                fillshares = int(float(latest.get("fillshares") or 0))
                avgprc = float(latest.get("avgprc") or 0.0)
                rej = latest.get("rejreason") or None

                rec.filled_qty = fillshares
                rec.remaining_qty = max(0, rec.intended_qty - fillshares)
                if avgprc > 0:
                    rec.avg_fill_price = avgprc
                if rej:
                    rec.rejection_reason = str(rej)

                if st == "COMPLETE" or (fillshares >= rec.intended_qty and rec.intended_qty > 0):
                    rec.status = "COMPLETE"
                elif st in ("REJECTED",):
                    rec.status = "REJECTED"
                elif st in ("CANCELED", "CANCELLED"):
                    rec.status = "CANCELLED"
                elif fillshares > 0:
                    rec.status = "PARTIAL"
                else:
                    rec.status = "OPEN"
                rec.updated_at = datetime.now(timezone.utc)
            except Exception as exc:
                logger.debug("SingleOrdHist poll failed for %s: %s", rec.broker_order_id, exc)

        await db.commit()
        return await self.summarize_group(db, order_group_id)

    async def cancel_group_orders(
        self,
        db: AsyncSession,
        *,
        order_group_id: str,
        mode: str,
        session: Optional[ZebuSession],
    ) -> OrderGroupSummary:
        """
        Cancel all still-open child orders in an order group and CONFIRM terminal status
        + final filled quantity via SingleOrdHist (handling cancel-vs-fill race conditions
        so duplicate orders are never placed).
        """
        rows = list(
            (
                await db.execute(
                    select(Auto390OrderRecord).where(Auto390OrderRecord.order_group_id == order_group_id)
                )
            )
            .scalars()
            .all()
        )
        for rec in rows:
            if rec.status in ("COMPLETE", "REJECTED", "CANCELLED"):
                continue
            if mode.upper() == "LIVE" and session is not None and rec.broker_order_id:
                try:
                    await self.order_client.cancel_order(
                        session=session,
                        norenordno=rec.broker_order_id,
                    )
                except Exception as exc:
                    logger.warning("Cancel request failed for auto390 order %s: %s", rec.broker_order_id, exc)

                # Confirm terminal state & exact final fillshares via SingleOrdHist (handles race)
                confirmed_terminal = False
                try:
                    hist = await self.order_client.get_single_order_history(
                        session=session,
                        norenordno=rec.broker_order_id,
                    )
                    if hist:
                        latest = hist[0]
                        st = str(latest.get("status") or "").upper()
                        fillshares = int(float(latest.get("fillshares") or 0))
                        avgprc = float(latest.get("avgprc") or 0.0)
                        rec.filled_qty = max(rec.filled_qty, fillshares)
                        rec.remaining_qty = max(0, rec.intended_qty - rec.filled_qty)
                        if avgprc > 0:
                            rec.avg_fill_price = avgprc
                        if st == "COMPLETE" or (rec.filled_qty >= rec.intended_qty and rec.intended_qty > 0):
                            rec.status = "COMPLETE"
                            confirmed_terminal = True
                        elif st in ("CANCELED", "CANCELLED"):
                            rec.status = "CANCELLED"
                            confirmed_terminal = True
                        elif st == "REJECTED":
                            rec.status = "REJECTED"
                            confirmed_terminal = True
                except Exception as exc:
                    logger.warning("Post-cancel SingleOrdHist check failed for %s: %s", rec.broker_order_id, exc)

                if not confirmed_terminal:
                    # Do NOT assume cancelled if broker hasn't confirmed terminal state
                    rec.status = "UNCERTAIN"
                    rec.rejection_reason = "Cancel requested; terminal status not yet confirmed by broker"
            else:
                rec.status = "CANCELLED"
                rec.remaining_qty = max(0, rec.intended_qty - rec.filled_qty)
            rec.updated_at = datetime.now(timezone.utc)
        await db.commit()
        return await self.summarize_group(db, order_group_id)

    async def complete_partial_group_at_market(
        self,
        db: AsyncSession,
        *,
        order_group_id: str,
        mode: str,
        session: Optional[ZebuSession],
        lot_size: int,
        freeze_qty_units: int,
        product: str,
        current_ltp: Optional[float],
    ) -> tuple[OrderGroupSummary, Optional[OrderGroupSummary]]:
        """
        Per approved rule A2 & Audit Section 5A:
        1. First cancel the resting limit order and CONFIRM terminal state + exact fillshares.
        2. If any child order is still UNCERTAIN, abort without submitting a duplicate MKT order.
        3. Compute final_remaining = intended - confirmed_filled; if 0 (filled during cancel race),
           submit ZERO Market orders!
        4. Otherwise submit MKT order ONLY for the verified remaining lots.
        Returns (confirmed_original_summary, mkt_completion_summary_or_None).
        """
        confirmed_orig = await self.cancel_group_orders(
            db,
            order_group_id=order_group_id,
            mode=mode,
            session=session,
        )
        if confirmed_orig.status == "UNCERTAIN":
            logger.warning("Skipping MKT completion for %s: cancel not confirmed terminal", order_group_id)
            return (confirmed_orig, None)

        if confirmed_orig.remaining_qty <= 0:
            # Cancel-vs-fill race: full quantity already filled on the original limit order!
            return (confirmed_orig, None)

        first_row = (
            await db.execute(
                select(Auto390OrderRecord)
                .where(Auto390OrderRecord.order_group_id == order_group_id)
                .limit(1)
            )
        ).scalar_one_or_none()
        if first_row is None:
            return (confirmed_orig, None)

        rem_lots = confirmed_orig.remaining_qty // max(1, lot_size)
        if rem_lots <= 0:
            return (confirmed_orig, None)

        mkt_group = f"{order_group_id}-MKT"
        mkt_summary = await self.submit_group_order(
            db,
            mode=mode,
            session=session,
            side=first_row.side,
            purpose=first_row.purpose,
            exchange=first_row.exchange,
            trading_symbol=first_row.trading_symbol,
            trantype=first_row.trantype,
            order_type="MKT",
            total_lots=rem_lots,
            lot_size=lot_size,
            freeze_qty_units=freeze_qty_units,
            product=product,
            simulated_fill_price=current_ltp,
            order_group_id=mkt_group,
        )
        return (confirmed_orig, mkt_summary)

    async def summarize_group(
        self,
        db: AsyncSession,
        order_group_id: str,
    ) -> OrderGroupSummary:
        rows = list(
            (
                await db.execute(
                    select(Auto390OrderRecord)
                    .where(Auto390OrderRecord.order_group_id == order_group_id)
                    .order_by(Auto390OrderRecord.id)
                )
            )
            .scalars()
            .all()
        )
        if not rows:
            return OrderGroupSummary(
                order_group_id=order_group_id,
                intended_qty=0,
                filled_qty=0,
                remaining_qty=0,
                avg_fill_price=None,
                status="CANCELLED",
                broker_order_ids=[],
            )

        intended = sum(r.intended_qty for r in rows)
        filled = sum(r.filled_qty for r in rows)
        remaining = max(0, intended - filled)
        cost = sum(r.filled_qty * (r.avg_fill_price or 0.0) for r in rows if r.filled_qty > 0)
        avg_px = round(cost / filled, 4) if filled > 0 else None
        broker_ids = [r.broker_order_id for r in rows if r.broker_order_id]
        rej = next((r.rejection_reason for r in rows if r.rejection_reason), None)

        statuses = {r.status for r in rows}
        if "UNCERTAIN" in statuses:
            agg = "UNCERTAIN"
        elif filled >= intended and intended > 0:
            agg = "COMPLETE"
        elif filled > 0 and any(s in statuses for s in ("OPEN", "ACCEPTED", "SUBMITTED", "PARTIAL")):
            agg = "PARTIAL"
        elif filled > 0:
            agg = "PARTIAL"
        elif statuses <= {"REJECTED"}:
            agg = "REJECTED"
        elif statuses <= {"CANCELLED", "REJECTED"}:
            agg = "CANCELLED"
        else:
            agg = "OPEN"

        return OrderGroupSummary(
            order_group_id=order_group_id,
            intended_qty=intended,
            filled_qty=filled,
            remaining_qty=remaining,
            avg_fill_price=avg_px,
            status=agg,
            broker_order_ids=broker_ids,
            rejection_reason=rej,
        )
