"""
Isolated order execution, freeze-quantity slicing, confirmed cancellation,
and broker reconciliation for the NIFTY 390 -> 800 Averaging Strategy.

Reuses the existing ZebuOrderClient & SebiOrderRateLimiter without modifying
any existing manual trading or 40%-target automation code.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
from typing import Optional
import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.brokers.zebu_auth import ZebuSession
from app.brokers.zebu_orders import ZebuOrderClient, round_to_tick
from app.models.db_models import N390800OrderRecord
from app.services.order_manager import SebiOrderRateLimiter
from app.strategies.nifty_390_800.math_rules import slice_units_for_freeze

logger = logging.getLogger(__name__)


@dataclass
class N390800OrderGroupSummary:
    order_group_id: str
    requested_qty: int
    filled_qty: int
    remaining_qty: int
    avg_fill_price: Optional[float]
    status: str  # OPEN | PARTIAL | COMPLETE | REJECTED | CANCELLED | UNCERTAIN
    broker_order_ids: list[str]
    executed_slice_count: int
    rejection_reason: Optional[str] = None


class N390800OrderExecutor:
    """Executes and tracks freeze-sliced orders in PAPER or LIVE mode."""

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
        position_uid: Optional[str],
        side: str,
        purpose: str,
        exchange: str,
        trading_symbol: str,
        trantype: str,
        order_type: str,
        total_units: int,
        lot_size: int,
        freeze_qty_units: int,
        requested_price: float = 0.0,
        tick_size: float = 0.05,
        product: str = "NRML",
        simulated_fill_price: Optional[float] = None,
        order_group_id: Optional[str] = None,
    ) -> N390800OrderGroupSummary:
        group_id = order_group_id or f"N800-{side}-{purpose}-{uuid.uuid4().hex[:10].upper()}"
        slices = slice_units_for_freeze(total_units, lot_size, freeze_qty_units)
        if not slices:
            return N390800OrderGroupSummary(
                order_group_id=group_id,
                requested_qty=0,
                filled_qty=0,
                remaining_qty=0,
                avg_fill_price=None,
                status="REJECTED",
                broker_order_ids=[],
                executed_slice_count=0,
                rejection_reason="Zero quantity order",
            )

        prd = "M" if product.upper() in ("M", "NRML") else "I"
        prctyp = "MKT" if order_type.upper() in ("MKT", "MARKET") else "LMT"
        norm_px = 0.0 if prctyp == "MKT" else round_to_tick(requested_price, tick_size)

        for idx, slice_qty in enumerate(slices):
            idem_key = f"{group_id}:S{idx}"
            existing = (
                await db.execute(
                    select(N390800OrderRecord).where(N390800OrderRecord.idempotency_key == idem_key).limit(1)
                )
            ).scalar_one_or_none()
            if existing is not None:
                continue

            rec = N390800OrderRecord(
                internal_order_id=f"INT-{uuid.uuid4().hex[:12].upper()}",
                idempotency_key=idem_key,
                order_group_id=group_id,
                position_uid=position_uid,
                side=side.upper(),
                purpose=purpose.upper(),
                mode=mode.upper(),
                exchange=exchange.upper(),
                trading_symbol=trading_symbol,
                trantype=trantype.upper(),
                order_type=prctyp,
                requested_qty=slice_qty,
                filled_qty=0,
                remaining_qty=slice_qty,
                requested_price=norm_px,
                status="SUBMITTED",
            )
            db.add(rec)
            await db.commit()
            await db.refresh(rec)

            if mode.upper() == "PAPER":
                rec.broker_order_id = f"P800-{uuid.uuid4().hex[:8].upper()}"
                if prctyp == "MKT":
                    fill_px = simulated_fill_price if (simulated_fill_price and simulated_fill_price > 0) else norm_px
                    rec.filled_qty = slice_qty
                    rec.remaining_qty = 0
                    rec.avg_fill_price = round(fill_px, 2) if fill_px > 0 else 0.0
                    rec.status = "COMPLETE"
                    rec.executed_at = datetime.now(timezone.utc)
                else:
                    rec.status = "OPEN"
                rec.updated_at = datetime.now(timezone.utc)
                await db.commit()
                continue

            # LIVE MODE (real Zebu MYNT via existing ZebuOrderClient)
            if session is None:
                rec.status = "REJECTED"
                rec.rejection_reason = "Zebu MYNT session is not active"
                rec.updated_at = datetime.now(timezone.utc)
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
                    prc=norm_px,
                    tick_size=tick_size,
                    ret="DAY",
                    remarks=f"N800_{side}_{purpose}",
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
                    rec.executed_at = datetime.now(timezone.utc)
                elif res.fillshares > 0:
                    rec.status = "PARTIAL"
                else:
                    rec.status = "OPEN" if res.status in ("OPEN", "PENDING", "TRIGGER_PENDING") else "ACCEPTED"
                rec.updated_at = datetime.now(timezone.utc)
                await db.commit()
            except Exception as exc:
                # Never assume a timed-out/failed API call was not placed; mark UNCERTAIN for reconciliation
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
    ) -> N390800OrderGroupSummary:
        rows = list(
            (
                await db.execute(
                    select(N390800OrderRecord)
                    .where(N390800OrderRecord.order_group_id == order_group_id)
                    .order_by(N390800OrderRecord.id)
                )
            )
            .scalars()
            .all()
        )
        if not rows:
            return N390800OrderGroupSummary(
                order_group_id=order_group_id,
                requested_qty=0,
                filled_qty=0,
                remaining_qty=0,
                avg_fill_price=None,
                status="CANCELLED",
                broker_order_ids=[],
                executed_slice_count=0,
            )

        for rec in rows:
            if rec.status in ("COMPLETE", "REJECTED", "CANCELLED"):
                continue

            if mode.upper() == "PAPER":
                if current_ltp is not None and current_ltp > 0:
                    can_fill = (
                        rec.order_type == "MKT"
                        or (rec.trantype == "B" and current_ltp <= rec.requested_price)
                        or (rec.trantype == "S" and current_ltp >= rec.requested_price)
                    )
                    if can_fill:
                        rec.filled_qty = rec.requested_qty
                        rec.remaining_qty = 0
                        if rec.order_type == "LMT":
                            rec.avg_fill_price = (
                                min(current_ltp, rec.requested_price)
                                if rec.trantype == "B"
                                else max(current_ltp, rec.requested_price)
                            )
                        else:
                            rec.avg_fill_price = current_ltp
                        rec.status = "COMPLETE"
                        rec.executed_at = datetime.now(timezone.utc)
                        rec.updated_at = datetime.now(timezone.utc)
                continue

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

                rec.filled_qty = max(rec.filled_qty, fillshares)
                rec.remaining_qty = max(0, rec.requested_qty - rec.filled_qty)
                if avgprc > 0:
                    rec.avg_fill_price = avgprc
                if rej:
                    rec.rejection_reason = str(rej)

                if st == "COMPLETE" or (rec.filled_qty >= rec.requested_qty and rec.requested_qty > 0):
                    rec.status = "COMPLETE"
                    rec.executed_at = rec.executed_at or datetime.now(timezone.utc)
                elif st == "REJECTED":
                    rec.status = "REJECTED"
                elif st in ("CANCELED", "CANCELLED"):
                    rec.status = "CANCELLED"
                elif rec.filled_qty > 0:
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
    ) -> N390800OrderGroupSummary:
        rows = list(
            (
                await db.execute(
                    select(N390800OrderRecord).where(N390800OrderRecord.order_group_id == order_group_id)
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
                    logger.warning("CancelOrder failed for %s: %s", rec.broker_order_id, exc)

                confirmed = False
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
                        rec.remaining_qty = max(0, rec.requested_qty - rec.filled_qty)
                        if avgprc > 0:
                            rec.avg_fill_price = avgprc
                        if st == "COMPLETE" or (rec.filled_qty >= rec.requested_qty and rec.requested_qty > 0):
                            rec.status = "COMPLETE"
                            confirmed = True
                        elif st in ("CANCELED", "CANCELLED"):
                            rec.status = "CANCELLED"
                            confirmed = True
                        elif st == "REJECTED":
                            rec.status = "REJECTED"
                            confirmed = True
                except Exception as exc:
                    logger.warning("Post-cancel SingleOrdHist failed for %s: %s", rec.broker_order_id, exc)

                if not confirmed:
                    rec.status = "UNCERTAIN"
                    rec.rejection_reason = "Cancel requested; terminal status not confirmed by broker"
            else:
                rec.status = "CANCELLED"
                rec.remaining_qty = max(0, rec.requested_qty - rec.filled_qty)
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
        position_uid: Optional[str],
        lot_size: int,
        freeze_qty_units: int,
        product: str,
        current_ltp: Optional[float],
    ) -> tuple[N390800OrderGroupSummary, Optional[N390800OrderGroupSummary]]:
        """
        Cancel any unfilled portion of a partially-filled averaging order, confirm exact
        filled quantity via Zebu SingleOrdHist (preventing cancel-vs-fill race), and submit
        a Market order ONLY for the true remaining unfilled quantity.
        """
        confirmed_orig = await self.cancel_group_orders(
            db,
            order_group_id=order_group_id,
            mode=mode,
            session=session,
        )
        if confirmed_orig.status == "UNCERTAIN" or confirmed_orig.remaining_qty <= 0:
            return (confirmed_orig, None)

        first_row = (
            await db.execute(
                select(N390800OrderRecord)
                .where(N390800OrderRecord.order_group_id == order_group_id)
                .limit(1)
            )
        ).scalar_one_or_none()
        if first_row is None:
            return (confirmed_orig, None)

        mkt_sum = await self.submit_group_order(
            db,
            mode=mode,
            session=session,
            position_uid=position_uid,
            side=first_row.side,
            purpose=f"{first_row.purpose}_MKT_REM",
            exchange=first_row.exchange,
            trading_symbol=first_row.trading_symbol,
            trantype=first_row.trantype,
            order_type="MKT",
            total_units=confirmed_orig.remaining_qty,
            lot_size=lot_size,
            freeze_qty_units=freeze_qty_units,
            requested_price=0.0,
            product=product,
            simulated_fill_price=current_ltp,
        )
        return (confirmed_orig, mkt_sum)

    async def summarize_group(
        self,
        db: AsyncSession,
        order_group_id: str,
    ) -> N390800OrderGroupSummary:
        rows = list(
            (
                await db.execute(
                    select(N390800OrderRecord)
                    .where(N390800OrderRecord.order_group_id == order_group_id)
                    .order_by(N390800OrderRecord.id)
                )
            )
            .scalars()
            .all()
        )
        if not rows:
            return N390800OrderGroupSummary(
                order_group_id=order_group_id,
                requested_qty=0,
                filled_qty=0,
                remaining_qty=0,
                avg_fill_price=None,
                status="CANCELLED",
                broker_order_ids=[],
                executed_slice_count=0,
            )

        requested = sum(r.requested_qty for r in rows)
        filled = sum(r.filled_qty for r in rows)
        remaining = max(0, requested - filled)
        cost = sum(r.filled_qty * (r.avg_fill_price or 0.0) for r in rows if r.filled_qty > 0)
        avg_px = round(cost / filled, 4) if filled > 0 else None
        broker_ids = [r.broker_order_id for r in rows if r.broker_order_id]
        exec_slices = sum(1 for r in rows if r.filled_qty > 0)
        rej = next((r.rejection_reason for r in rows if r.rejection_reason), None)

        statuses = {r.status for r in rows}
        if "UNCERTAIN" in statuses:
            agg = "UNCERTAIN"
        elif filled >= requested and requested > 0:
            agg = "COMPLETE"
        elif filled > 0:
            agg = "PARTIAL"
        elif statuses <= {"REJECTED"}:
            agg = "REJECTED"
        elif statuses <= {"CANCELLED", "REJECTED"}:
            agg = "CANCELLED"
        else:
            agg = "OPEN"

        return N390800OrderGroupSummary(
            order_group_id=order_group_id,
            requested_qty=requested,
            filled_qty=filled,
            remaining_qty=remaining,
            avg_fill_price=avg_px,
            status=agg,
            broker_order_ids=broker_ids,
            executed_slice_count=exec_slices,
            rejection_reason=rej,
        )
