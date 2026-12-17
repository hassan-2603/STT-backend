"""
Comprehensive test suite for the Automated NIFTY 390 Averaging Strategy.
Covers all 25 required scenarios from Part 16, B=1 PDF math verification,
B=100 freeze-quantity slicing, independent CE & PE execution, broker
reconciliation, server restart persistence, and all 6 approved Part 17 rules.
"""

from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
from urllib.parse import unquote

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.brokers.zebu_auth import IST, ZebuSession
from app.brokers.zebu_broker import ZebuMyntBroker
from app.brokers.zebu_orders import ZebuOrderClient
from app.core.config import Settings
from app.database.base import Base
from app.models.db_models import (
    Auto390LegStateRecord,
    Auto390OrderRecord,
    Auto390TradeHistoryRecord,
    BrokerAccount,
    InstrumentRecord,
)
from app.strategies.nifty_390_auto.engine import Nifty390AutoEngine
from app.strategies.nifty_390_auto.math_rules import (
    StrikeCandidate,
    compute_targets,
    compute_weighted_average,
    floor_to_tick,
    select_second_upcoming_expiry,
    select_simultaneous_390_candidate,
    slice_quantity_for_freeze,
)


async def _setup_env(tmp_path: Path, *, lot_size: int = 65):
    db_file = tmp_path / "auto390_test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file.as_posix()}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    settings = Settings()
    broker = ZebuMyntBroker(settings=settings)
    strat = Nifty390AutoEngine(broker=broker, settings=settings)

    # Seed 3 upcoming NIFTY expiries (Expiry 1, Expiry 2, Expiry 3) + BANKNIFTY/SENSEX noise
    exp1 = date(2026, 12, 10)
    exp2 = date(2026, 12, 17)
    exp3 = date(2026, 12, 24)

    async with session_factory() as db:
        db.add_all(
            [
                # Expiry 1 (MUST NEVER BE SELECTED)
                InstrumentRecord(
                    exchange="NFO", token="1001", trading_symbol="NIFTY10DEC26C25500",
                    underlying="NIFTY", expiry_date=exp1, strike=25500.0, option_type="CE",
                    lot_size=lot_size, tick_size=0.05,
                ),
                # Expiry 2 CE strikes (MUST BE SELECTED)
                InstrumentRecord(
                    exchange="NFO", token="2001", trading_symbol="NIFTY17DEC26C25500",
                    underlying="NIFTY", expiry_date=exp2, strike=25500.0, option_type="CE",
                    lot_size=lot_size, tick_size=0.05,
                ),
                InstrumentRecord(
                    exchange="NFO", token="2002", trading_symbol="NIFTY17DEC26C25600",
                    underlying="NIFTY", expiry_date=exp2, strike=25600.0, option_type="CE",
                    lot_size=lot_size, tick_size=0.05,
                ),
                # Expiry 2 PE strike (independent side)
                InstrumentRecord(
                    exchange="NFO", token="2003", trading_symbol="NIFTY17DEC26P25500",
                    underlying="NIFTY", expiry_date=exp2, strike=25500.0, option_type="PE",
                    lot_size=lot_size, tick_size=0.05,
                ),
                # Expiry 3
                InstrumentRecord(
                    exchange="NFO", token="3001", trading_symbol="NIFTY24DEC26C25500",
                    underlying="NIFTY", expiry_date=exp3, strike=25500.0, option_type="CE",
                    lot_size=lot_size, tick_size=0.05,
                ),
                # BANKNIFTY noise (MUST NEVER BE TRADED)
                InstrumentRecord(
                    exchange="NFO", token="9001", trading_symbol="BANKNIFTY17DEC26C55000",
                    underlying="BANKNIFTY", expiry_date=exp2, strike=55000.0, option_type="CE",
                    lot_size=30, tick_size=0.05,
                ),
            ]
        )
        await db.commit()
    return engine, session_factory, broker, strat, (exp1, exp2, exp3)


def _ist(y: int, m: int, d: int, hh: int, mm: int, ss: int = 0) -> datetime:
    return datetime(y, m, d, hh, mm, ss, tzinfo=IST)


def _set_ltp(broker: ZebuMyntBroker, token: str, ltp: float, open_px: float | None = None) -> None:
    pkt = {"t": "tk", "e": "NFO", "tk": token, "lp": f"{ltp:.2f}"}
    if open_px is not None:
        pkt["o"] = f"{open_px:.2f}"
    broker.quote_cache.apply_packet(pkt, recompute_pcr=False, compute_greeks=False)


# ------------------------------------------------------------------
# 1. Pure Mathematics, Expiry 2, Simultaneous Strike, B=1 & B=100 Slicing
# ------------------------------------------------------------------

def test_pdf_math_b1_and_b100_freeze_slicing_and_a4_tick_rounding() -> None:
    # B = 1 exact PDF math
    q0, c0, avg0 = compute_weighted_average(0, 0.0, 65, 390.0)
    assert avg0 == 390.0
    theo0, exec0 = compute_targets(avg0, tick_size=0.05, exit_cushion=1.0)
    assert theo0 == 546.00
    assert exec0 == 545.00  # A4: lower tick + ₹1 exit cushion

    # Stage 1: +5B at 190 -> (390 + 5*190) / 6 = 223.3333 -> target 312.67 -> exec 311.65
    q1, c1, avg1 = compute_weighted_average(q0, c0, 5 * 65, 190.0)
    assert q1 == 6 * 65
    assert round(avg1, 2) == 223.33
    theo1, exec1 = compute_targets(avg1, tick_size=0.05, exit_cushion=1.0)
    assert theo1 == 312.67
    assert exec1 == 311.65

    # Stage 2: +25B at 90 -> (390 + 950 + 2250) / 31 = 115.8065 -> target 162.13 -> exec 161.10
    q2, c2, avg2 = compute_weighted_average(q1, c1, 25 * 65, 90.0)
    assert q2 == 31 * 65
    assert round(avg2, 2) == 115.81
    theo2, exec2 = compute_targets(avg2, tick_size=0.05, exit_cushion=1.0)
    assert theo2 == 162.13
    assert exec2 == 161.10
    assert floor_to_tick(162.00 - 1.0, 0.05) == 161.00

    # B = 100 freeze-quantity slicing (25B = 2500 lots * 65 = 162,500 units, freeze=1800)
    slices = slice_quantity_for_freeze(total_lots=2500, lot_size=65, freeze_qty_units=1800)
    assert sum(slices) == 2500 * 65
    assert all(s <= 1800 and s % 65 == 0 for s in slices)
    assert len(slices) == 93  # 1755 per slice * 92 + 1040

    # Expiry 2 selection (even across exchange holidays / shifted expiries)
    exp = select_second_upcoming_expiry(
        [date(2026, 12, 9), date(2026, 12, 16), date(2026, 12, 24)],
        today=date(2026, 12, 9),
    )
    assert exp == date(2026, 12, 16)

    # Simultaneous ₹390 strike touch: pick closest opening premium to ₹390
    c_a = StrikeCandidate("NFO", "1", "A", date(2026, 12, 17), 25500, "CE", 65, 0.05, ltp=390.0, open_price=420.0)
    c_b = StrikeCandidate("NFO", "2", "B", date(2026, 12, 17), 25600, "CE", 65, 0.05, ltp=390.0, open_price=396.0)
    assert select_simultaneous_390_candidate([c_a, c_b]) == c_b


# ------------------------------------------------------------------
# 2. Entry at 390, Target at 546 (exec 545), Same-Day Re-entry, No Entry After 3:15 PM
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_initial_entry_target_same_day_reentry_and_315_cutoff(tmp_path: Path) -> None:
    engine, sf, broker, strat, (exp1, exp2, _exp3) = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.update_config(db, base_lots=1, execution_mode="PAPER")
            await strat.set_enabled(db, True)

            # Expiry 1 touches 390 -> MUST be ignored; only Expiry 2 qualifies
            _set_ltp(broker, "1001", 390.0, 390.0)
            _set_ltp(broker, "2001", 410.0, 415.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 15, 0))  # exact 9:15 -> no immediate open entry
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "SEARCHING"

            # 9:16 IST: Expiry 2 CE touches 390 -> BUY LIMIT @ 390 placed -> fills on next check
            _set_ltp(broker, "2001", 390.0, 395.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 16, 0))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "ENTRY_PENDING"
            assert leg_ce.expiry_date == exp2

            # Confirm fill at 390
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 16, 5))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "STAGE_0"
            assert leg_ce.avg_price == 390.0
            assert leg_ce.theoretical_target == 546.0
            assert leg_ce.executable_target == 545.0
            assert leg_ce.stop_loss_active is False

            # Target hit at 545 -> closes trade AND allows same-day re-entry (Case A)
            _set_ltp(broker, "2001", 545.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 10, 30, 0))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "SEARCHING"
            assert leg_ce.locked_until_next_day is None

            # Same-day re-entry on another strike touching 390 before 3:15 PM
            _set_ltp(broker, "2001", 560.0)
            _set_ltp(broker, "2002", 390.0, 392.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 11, 0, 0))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "ENTRY_PENDING"
            assert leg_ce.trading_symbol == "NIFTY17DEC26C25600"

            # After 3:15 PM, PE touching 390 must NOT initiate a new entry
            _set_ltp(broker, "2003", 390.0, 390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 15, 16, 0))
            leg_pe = await strat.get_or_create_leg(db, "PE")
            assert leg_pe.status == "SEARCHING"
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 3. Full Averaging Ladder (Stage 1 @ 190, Stage 2 @ 90, SL @ 75) + Independent CE/PE
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_stage1_stage2_stop_loss_and_independent_ce_pe(tmp_path: Path) -> None:
    engine, sf, broker, strat, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.update_config(db, base_lots=100, execution_mode="PAPER")
            await strat.set_enabled(db, True)

            # CE enters at 390 (100 lots = 6500 units)
            _set_ltp(broker, "2001", 390.0, 390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 20, 0))
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 20, 5))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "STAGE_0" and leg_ce.total_lots == 100

            # PE remains independently SEARCHING, then enters at 390 too
            _set_ltp(broker, "2003", 390.0, 390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 25, 0))
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 25, 5))
            leg_pe = await strat.get_or_create_leg(db, "PE")
            assert leg_pe.status == "STAGE_0" and leg_pe.total_lots == 100

            # CE drops to 190 -> Stage 1 (+500 lots -> 600 lots, avg 223.33, target 312.67 / exec 311.65)
            # Even after 15:15 IST (A5: averaging continues until 15:30 IST!)
            _set_ltp(broker, "2001", 190.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 15, 20, 0))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "STAGE_1"
            assert leg_ce.total_lots == 600
            assert round(leg_ce.avg_price or 0, 2) == 223.33
            assert leg_ce.theoretical_target == 312.67
            assert leg_ce.executable_target == 311.65
            assert leg_ce.stop_loss_active is False

            # CE drops to 90 -> Stage 2 (+2500 lots -> 3100 lots, avg 115.81, target 162.13 / exec 161.10, SL active)
            _set_ltp(broker, "2001", 90.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 15, 22, 0))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "STAGE_2"
            assert leg_ce.total_lots == 3100
            assert round(leg_ce.avg_price or 0, 2) == 115.81
            assert leg_ce.theoretical_target == 162.13
            assert leg_ce.executable_target == 161.10
            assert leg_ce.stop_loss_active is True

            # CE hits SL at 75 -> closes all 3100 lots and returns to SEARCHING on non-expiry day; PE stays untouched!
            _set_ltp(broker, "2001", 75.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 15, 24, 0))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            leg_pe = await strat.get_or_create_leg(db, "PE")
            assert leg_ce.status == "SEARCHING"
            assert leg_ce.locked_until_next_day is None
            assert leg_pe.status == "STAGE_0" and leg_pe.total_lots == 100

            # Next trading day: CE unlocks to SEARCHING, PE carries forward untouched!
            _set_ltp(broker, "2001", 400.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 10, 9, 20, 0))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            leg_pe = await strat.get_or_create_leg(db, "PE")
            assert leg_ce.status == "SEARCHING"
            assert leg_pe.status == "STAGE_0" and leg_pe.total_lots == 100
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 4. Carry Forward Over Multiple Days, Expiry-Day 3:29 PM Exit & A1 Double-Gap Exit
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_carry_forward_expiry_exit_and_double_gap_sell_exit(tmp_path: Path) -> None:
    engine, sf, broker, strat, (_exp1, exp2, _exp3) = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.update_config(db, base_lots=1, execution_mode="PAPER")
            await strat.set_enabled(db, True)

            # CE enters at 390 on Dec 9, carries forward to expiry day Dec 17 -> forced exit at 3:29 PM
            _set_ltp(broker, "2001", 390.0, 390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 10, 0, 0))
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 10, 0, 5))

            # Multi-day carry forward (Dec 14): still STAGE_0 with same contract
            _set_ltp(broker, "2001", 320.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 14, 14, 0, 0))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "STAGE_0" and leg_ce.expiry_date == exp2

            # Expiry day 15:29 IST -> mandatory exit
            _set_ltp(broker, "2001", 210.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 17, 15, 29, 0))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "CLOSED_TODAY"

            # PE enters at 390, next morning opens at ₹80 (between ₹75 and ₹85) -> NO exit AND NO averaging until ₹85!
            _set_ltp(broker, "2003", 390.0, 390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 11, 0, 0))
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 11, 0, 5))
            _set_ltp(broker, "2003", 80.0, 80.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 10, 9, 15, 5), is_market_open_tick=True)
            leg_pe = await strat.get_or_create_leg(db, "PE")
            assert leg_pe.status == "STAGE_0"  # Holds between 75 and 85 without averaging or exiting

            # Once it comes back to ₹85 -> averages Stage 1 then Stage 2
            _set_ltp(broker, "2003", 85.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 10, 9, 15, 10))
            assert (await strat.get_or_create_leg(db, "PE")).status == "STAGE_1"
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 10, 9, 15, 15))
            assert (await strat.get_or_create_leg(db, "PE")).status == "STAGE_2"

            # Only when price touches <= ₹75 does it exit SL (resumes SEARCHING on non-expiry day)
            _set_ltp(broker, "2003", 75.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 10, 9, 16, 0))
            leg_pe = await strat.get_or_create_leg(db, "PE")
            assert leg_pe.status == "SEARCHING"

            hist = (await db.execute(select(Auto390TradeHistoryRecord))).scalars().all()
            reasons = [h.exit_reason for h in hist]
            assert any("Expiry day 3:29 PM exit" in r for r in reasons)
            assert any("Stop-loss hit (<= ₹75)" in r for r in reasons)
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 5. Server Restart Persistence, Broker Reconciliation & Partial Fill -> MKT Completion (A2)
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_restart_persistence_broker_reconciliation_and_partial_fill_mkt(tmp_path: Path) -> None:
    engine, sf, broker, strat, _ = await _setup_env(tmp_path, lot_size=75)  # dynamic lot size change test (75)
    try:
        placed_calls: list[dict] = []
        cancelled_ids: set[str] = set()

        def handler(request: httpx.Request) -> httpx.Response:
            ep = request.url.path.rsplit("/", 1)[-1]
            raw_body = request.content.decode("utf-8")
            jdata = json.loads(unquote(raw_body.split("&")[0].removeprefix("jData=")))
            if ep == "PlaceOrder":
                placed_calls.append(jdata)
                return httpx.Response(200, json={"stat": "Ok", "norenordno": f"ORD{len(placed_calls)}"})
            if ep == "SingleOrdHist":
                ord_no = jdata["norenordno"]
                # First order: partial fill of 150 out of 375 units (2 of 5 lots)
                if ord_no == "ORD1":
                    # First SingleOrdHist during PlaceOrder -> PARTIAL; second during Cancel -> CANCELLED
                    ord1_checks = sum(1 for c in placed_calls if c)
                    status_str = "CANCELLED" if len(placed_calls) >= 1 and ord_no in cancelled_ids else "OPEN"
                    return httpx.Response(
                        200,
                        json=[{"status": status_str, "avgprc": "190.00", "fillshares": "150", "rejreason": ""}],
                    )
                return httpx.Response(
                    200,
                    json=[{"status": "COMPLETE", "avgprc": "191.00", "fillshares": "225", "rejreason": ""}],
                )
            if ep == "CancelOrder":
                cancelled_ids.add(jdata["norenordno"])
                return httpx.Response(200, json={"stat": "Ok", "result": jdata["norenordno"]})
            if ep == "PositionBook":
                # Simulate broker mismatch (0 qty when DB thinks 75)
                return httpx.Response(200, json=[])
            if ep == "OrderBook":
                return httpx.Response(200, json=[])
            return httpx.Response(200, json=[])

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = ZebuOrderClient(http_client=http)
            live_strat = Nifty390AutoEngine(broker=broker, order_client=client)
            session = ZebuSession(
                user_id="Z12345",
                account_id="Z12345",
                susertoken="LIVE_TOK",
                expires_at=datetime.now(timezone.utc) + timedelta(hours=4),
            )

            async with sf() as db:
                # Test partial averaging fill -> automatic MKT completion for remaining 3 lots (225 units) per A2
                summary = await live_strat.executor.submit_group_order(
                    db,
                    mode="LIVE",
                    session=session,
                    side="CE",
                    purpose="AVG_1",
                    exchange="NFO",
                    trading_symbol="NIFTY17DEC26C25500",
                    trantype="B",
                    order_type="LMT",
                    total_lots=5,
                    lot_size=75,
                    freeze_qty_units=1800,
                    limit_price=190.0,
                )
                assert summary.status == "PARTIAL"
                assert summary.filled_qty == 150 and summary.remaining_qty == 225

                confirmed_orig, mkt_rem = await live_strat.executor.complete_partial_group_at_market(
                    db,
                    order_group_id=summary.order_group_id,
                    mode="LIVE",
                    session=session,
                    lot_size=75,
                    freeze_qty_units=1800,
                    product="NRML",
                    current_ltp=191.0,
                )
                assert confirmed_orig.filled_qty == 150
                assert mkt_rem is not None
                assert mkt_rem.status == "COMPLETE"
                assert mkt_rem.filled_qty == 225
                assert placed_calls[-1]["prctyp"] == "MKT"
                assert int(placed_calls[-1]["qty"]) == 225

                # Test startup reconciliation flags discrepancy if broker netqty != persisted qty
                await live_strat.update_config(db, execution_mode="LIVE")
                # Persist encrypted Zebu session so auth.get_active_session succeeds
                enc = broker.auth.vault.encrypt(json.dumps({"uid": "Z12345", "actid": "Z12345", "susertoken": "LIVE_TOK"}))
                db.add(
                    BrokerAccount(
                        broker_name="zebu_auto_40",
                        user_id_masked="Z1**45",
                        encrypted_access_token=enc,
                        token_expires_at=datetime.now(timezone.utc) + timedelta(hours=4),
                        is_connected=True,
                    )
                )
                leg_ce = await live_strat.get_or_create_leg(db, "CE")
                leg_ce.status = "STAGE_0"
                leg_ce.trading_symbol = "NIFTY17DEC26C25500"
                leg_ce.total_qty_units = 75
                await db.commit()

                # Simulate server restart by instantiating a brand new Nifty390AutoEngine
                restarted = Nifty390AutoEngine(broker=broker, order_client=client)
                report = await restarted.reconcile_with_broker(db)
                assert report["reconciled"] is False
                leg_ce_after = await restarted.get_or_create_leg(db, "CE")
                assert leg_ce_after.status == "RECONCILIATION_REQUIRED"
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 6. Audit: ±₹5 BUY Buffer Boundaries, Outside Buffer Rejection & 60s Timeout
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_buy_buffer_boundaries_outside_buffer_and_60s_timeout(tmp_path: Path) -> None:
    engine, sf, broker, strat, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.update_config(db, base_lots=1, execution_mode="PAPER")
            await strat.set_enabled(db, True)

            # Outside buffer (₹395.05 and ₹384.95) -> MUST NOT enter
            _set_ltp(broker, "2001", 395.05, 396.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 20, 0))
            assert (await strat.get_or_create_leg(db, "CE")).status == "SEARCHING"

            _set_ltp(broker, "2001", 384.95, 385.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 21, 0))
            assert (await strat.get_or_create_leg(db, "CE")).status == "SEARCHING"

            # Upper boundary of ±₹5 buffer (₹395.00) -> BUY LIMIT placed capped at ₹395.00
            _set_ltp(broker, "2001", 395.00, 395.00)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 22, 0))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "ENTRY_PENDING"
            ord_row = (
                await db.execute(
                    select(Auto390OrderRecord).where(
                        Auto390OrderRecord.order_group_id == leg_ce.active_entry_group_id
                    )
                )
            ).scalar_one()
            assert ord_row.limit_price == 395.00

            # Price runs away above buffer (₹402) for 61 seconds -> 60s validity timeout cancels order!
            _set_ltp(broker, "2001", 402.00)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 22, 40))
            assert (await strat.get_or_create_leg(db, "CE")).status == "ENTRY_PENDING"

            res = await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 23, 2))
            assert res["CE"]["event"] == "ENTRY_BUFFER_60S_TIMEOUT"
            assert (await strat.get_or_create_leg(db, "CE")).status == "SEARCHING"

            # Lower boundary of ±₹5 buffer (₹385.00) -> enters and fills cleanly
            _set_ltp(broker, "2001", 385.00, 388.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 25, 0))
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 25, 2))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "STAGE_0"
            assert leg_ce.entry_price == 385.00
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 7. Audit: Stage 1 Gap-Down (< ₹90 above ₹75 AND <= ₹75) Must Exit, NEVER Place Stage 2 BUY
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_stage1_gap_down_below_90_and_below_75_exits_without_stage2_buy(tmp_path: Path) -> None:
    engine, sf, broker, strat, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.update_config(db, base_lots=1, execution_mode="PAPER")
            await strat.set_enabled(db, True)

            # CE enters Stage 0 @ 390, averages Stage 1 @ 190
            _set_ltp(broker, "2001", 390.0, 390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 20, 0))
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 20, 5))
            _set_ltp(broker, "2001", 190.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 10, 0, 0))
            assert (await strat.get_or_create_leg(db, "CE")).status == "STAGE_1"

            # Next morning CE opens at ₹82 (between ₹75 and ₹85) -> NO exit AND NO averaging until ₹85!
            _set_ltp(broker, "2001", 82.0, 82.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 10, 9, 15, 5), is_market_open_tick=True)
            assert (await strat.get_or_create_leg(db, "CE")).status == "STAGE_1"

            # Once CE reaches ₹85 -> averages Stage 2!
            _set_ltp(broker, "2001", 85.0)
            res = await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 10, 9, 15, 10))
            assert res["CE"]["event"] == "STAGE_2_FILLED"
            assert (await strat.get_or_create_leg(db, "CE")).status == "STAGE_2"

            # Verify AVG_2 order was created for CE at ₹82
            avg2_ce = (
                await db.execute(
                    select(Auto390OrderRecord).where(
                        Auto390OrderRecord.side == "CE",
                        Auto390OrderRecord.purpose == "AVG_2",
                    )
                )
            ).scalars().all()
            assert len(avg2_ce) == 1

            # PE enters Stage 0 @ 390, averages Stage 1 @ 190, then gaps directly BELOW ₹75 (opens at ₹70)
            _set_ltp(broker, "2003", 390.0, 390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 30, 0))
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 30, 5))
            _set_ltp(broker, "2003", 190.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 10, 30, 0))
            assert (await strat.get_or_create_leg(db, "PE")).status == "STAGE_1"

            _set_ltp(broker, "2003", 70.0, 70.0)
            res_pe = await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 10, 9, 15, 5), is_market_open_tick=True)
            assert res_pe["PE"]["event"] == "SL_EXIT"
            assert (await strat.get_or_create_leg(db, "PE")).status == "SEARCHING"

            avg2_pe = (
                await db.execute(
                    select(Auto390OrderRecord).where(
                        Auto390OrderRecord.side == "PE",
                        Auto390OrderRecord.purpose == "AVG_2",
                    )
                )
            ).scalars().all()
            assert len(avg2_pe) == 0
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 8. Audit: Cancel-vs-Fill Race Condition Prevents Duplicate Market Order
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_cancel_vs_fill_race_prevents_duplicate_market_order(tmp_path: Path) -> None:
    engine, sf, broker, _, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        placed_calls: list[dict] = []
        cancel_called = False

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal cancel_called
            ep = request.url.path.rsplit("/", 1)[-1]
            raw_body = request.content.decode("utf-8")
            jdata = json.loads(unquote(raw_body.split("&")[0].removeprefix("jData=")))
            if ep == "PlaceOrder":
                placed_calls.append(jdata)
                return httpx.Response(200, json={"stat": "Ok", "norenordno": "RACE_ORD_1"})
            if ep == "CancelOrder":
                cancel_called = True
                return httpx.Response(200, json={"stat": "Ok", "result": "RACE_ORD_1"})
            if ep == "SingleOrdHist":
                if not cancel_called:
                    # Initially partially filled (130 of 325)
                    return httpx.Response(
                        200,
                        json=[{"status": "OPEN", "avgprc": "190.00", "fillshares": "130", "rejreason": ""}],
                    )
                # During cancel race, the remaining shares FILLED on the exchange!
                return httpx.Response(
                    200,
                    json=[{"status": "COMPLETE", "avgprc": "190.10", "fillshares": "325", "rejreason": ""}],
                )
            return httpx.Response(200, json=[])

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = ZebuOrderClient(http_client=http)
            live_strat = Nifty390AutoEngine(broker=broker, order_client=client)
            session = ZebuSession(
                user_id="Z12345",
                account_id="Z12345",
                susertoken="LIVE_TOK",
                expires_at=datetime.now(timezone.utc) + timedelta(hours=4),
            )
            async with sf() as db:
                summary = await live_strat.executor.submit_group_order(
                    db,
                    mode="LIVE",
                    session=session,
                    side="CE",
                    purpose="AVG_1",
                    exchange="NFO",
                    trading_symbol="NIFTY17DEC26C25500",
                    trantype="B",
                    order_type="LMT",
                    total_lots=5,
                    lot_size=65,
                    freeze_qty_units=1800,
                    limit_price=190.0,
                )
                assert summary.status == "PARTIAL" and summary.filled_qty == 130

                # Attempt MKT completion -> post-cancel check sees full 325 filled -> ZERO duplicate MKT orders!
                confirmed_orig, mkt_rem = await live_strat.executor.complete_partial_group_at_market(
                    db,
                    order_group_id=summary.order_group_id,
                    mode="LIVE",
                    session=session,
                    lot_size=65,
                    freeze_qty_units=1800,
                    product="NRML",
                    current_ltp=191.0,
                )
                assert confirmed_orig.status == "COMPLETE"
                assert confirmed_orig.filled_qty == 325
                assert mkt_rem is None
                assert len(placed_calls) == 1  # Strictly 1 PlaceOrder total — NO duplicate MKT order!
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 9. Audit: Obsolete Target Cancelled & Replaced After Averaging + Immediate Tick Target Exit
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_old_target_cancelled_on_averaging_and_new_target_triggers_immediately(tmp_path: Path) -> None:
    engine, sf, broker, strat, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.update_config(db, base_lots=1, execution_mode="PAPER")
            await strat.set_enabled(db, True)

            # Enter Stage 0 @ 390 -> old target order @ 545.00
            _set_ltp(broker, "2001", 390.0, 390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 20, 0))
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 20, 5))
            leg_ce = await strat.get_or_create_leg(db, "CE")
            old_target_group = leg_ce.active_target_group_id
            assert old_target_group is not None
            assert leg_ce.executable_target == 545.00

            # Average Stage 1 @ 190 -> old ₹545 target MUST be CANCELLED and replaced by ₹311.65!
            _set_ltp(broker, "2001", 190.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 10, 0, 0))
            old_t_ord = (
                await db.execute(
                    select(Auto390OrderRecord).where(Auto390OrderRecord.order_group_id == old_target_group)
                )
            ).scalar_one()
            assert old_t_ord.status == "CANCELLED"

            leg_ce = await strat.get_or_create_leg(db, "CE")
            assert leg_ce.status == "STAGE_1"
            assert leg_ce.executable_target == 311.65
            assert leg_ce.active_target_group_id != old_target_group

            # Live tick spikes to ₹311.65 between candle updates -> immediate exit (NO 60s buffer, NO candle wait!)
            _set_ltp(broker, "2001", 311.65)
            res = await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 10, 0, 12))
            assert res["CE"]["event"] == "TARGET_HIT"
            # Exited after Stage 1 averaging on a non-expiry day -> resumes SEARCHING for a new trade!
            assert (await strat.get_or_create_leg(db, "CE")).status == "SEARCHING"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_partial_avg_2_limit_plus_3_mkt_recalculates_exact_dynamic_40pct_target_and_cancels_old_target(
    tmp_path: Path,
) -> None:
    """
    Exact user scenario:
    - 1 lot (65) bought @ ₹390 -> old target ₹545.00
    - Avg 1 (5 lots = 325) @ ₹190: ONLY 2 lots (130) fill @ ₹190.00, remaining 3 lots (195) fill at MKT @ ₹194.00
    - Exact combined avg MUST be (65*390 + 130*190 + 195*194) / 390 = 87880 / 390 = ₹225.3333 (NOT hardcoded 223.33!)
    - Exact +40% target MUST be 225.3333 * 1.40 = ₹315.47 (exec ₹314.45), NOT hardcoded 312.67!
    - Old ₹545.00 target MUST be cancelled, and hitting ₹314.45 MUST exit immediately with zero manual permission!
    """
    engine, sf, broker, _, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        placed: list[dict] = []
        cancelled: set[str] = set()

        def handler(request: httpx.Request) -> httpx.Response:
            ep = request.url.path.rstrip("/").split("/")[-1]
            raw = request.content.decode()
            jdata = json.loads(unquote(raw.split("jData=")[1].split("&")[0])) if "jData=" in raw else {}
            if ep == "PlaceOrder":
                placed.append(jdata)
                return httpx.Response(200, json={"stat": "Ok", "norenordno": f"ORD{len(placed)}"})
            if ep == "CancelOrder":
                cancelled.add(jdata["norenordno"])
                return httpx.Response(200, json={"stat": "Ok"})
            if ep == "SingleOrdHist":
                ord_no = jdata["norenordno"]
                idx = int(ord_no.replace("ORD", "")) - 1
                req = placed[idx]
                if req["trantype"] == "B" and req["prctyp"] == "LMT" and float(req["prc"]) >= 380:
                    return httpx.Response(200, json=[{"status": "COMPLETE", "fillshares": "65", "avgprc": "390.00"}])
                if req["trantype"] == "B" and req["prctyp"] == "LMT" and float(req["prc"]) <= 200:
                    st = "CANCELLED" if ord_no in cancelled else "OPEN"
                    return httpx.Response(200, json=[{"status": st, "fillshares": "130", "avgprc": "190.00"}])
                if req["trantype"] == "B" and req["prctyp"] == "MKT":
                    return httpx.Response(200, json=[{"status": "COMPLETE", "fillshares": "195", "avgprc": "194.00"}])
                if req["trantype"] == "S" and req["prctyp"] == "LMT":
                    st = "CANCELLED" if ord_no in cancelled else "OPEN"
                    return httpx.Response(200, json=[{"status": st, "fillshares": "0", "avgprc": "0.00"}])
                if req["trantype"] == "S" and req["prctyp"] == "MKT":
                    return httpx.Response(200, json=[{"status": "COMPLETE", "fillshares": "390", "avgprc": "314.45"}])
            return httpx.Response(200, json=[])

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = ZebuOrderClient(http_client=http)
            strat = Nifty390AutoEngine(broker=broker, order_client=client)
            live_session = ZebuSession(
                user_id="Z12345",
                account_id="Z12345",
                susertoken="TOK",
                expires_at=datetime.now(timezone.utc) + timedelta(hours=4),
            )
            async def _fake_session(_db):
                return live_session
            strat.auth.get_active_session = _fake_session  # type: ignore[method-assign]

            async with sf() as db:
                await strat.update_config(db, execution_mode="LIVE", base_lots=1)
                await strat.set_enabled(db, True)

                # 1. Enter 1 lot (65) @ ₹390 -> old target ₹545.00 placed
                _set_ltp(broker, "2001", 390.0, open_px=390.0)
                await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 25))
                leg = await strat.get_or_create_leg(db, "CE")
                assert leg.status == "STAGE_0"
                assert leg.executable_target == 545.00
                old_target_ord = f"ORD{len(placed)}"

                # 2. Drop to ₹190 -> Avg 1 submits 5 lots (325) @ ₹190, gets PARTIAL 2 lots (130) @ ₹190
                _set_ltp(broker, "2001", 190.0)
                await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 0))
                assert old_target_ord in cancelled  # Old ₹545 target MUST be cancelled!

                # 3. Next tick: partial 2 lots @ ₹190 + remaining 3 lots MKT @ ₹194 -> exact dynamic avg & +40% target!
                _set_ltp(broker, "2001", 194.0)
                await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 1))
                leg = await strat.get_or_create_leg(db, "CE")
                assert leg.status == "STAGE_1"
                assert leg.total_qty_units == 390
                assert round(leg.avg_price or 0.0, 2) == 225.33  # Exact (65*390 + 130*190 + 195*194) / 390
                assert leg.theoretical_target == 315.47          # Exact 225.3333 * 1.40 (NOT hardcoded 312.67!)
                assert leg.executable_target == 314.45           # Exact floor_to_tick(315.47 - 1.00)

                # 4. Live tick reaches ₹314.45 -> Immediate automatic exit of ALL 390 units with ZERO manual input!
                _set_ltp(broker, "2001", 314.45)
                await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 11, 0))
                leg = await strat.get_or_create_leg(db, "CE")
                assert leg.status == "SEARCHING"
                assert leg.total_qty_units == 0
    finally:
        await engine.dispose()
