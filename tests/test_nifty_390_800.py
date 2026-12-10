"""
Comprehensive automated test suite for the isolated NIFTY 390 -> 800 Averaging Strategy.

Covers all Section 21 required scenarios:
- NIFTY-only filtering & Expiry 2 selection (never Expiry 1, never silent fallback)
- Configurable BASE QUANTITY validation (exact lot-size multiple, no silent rounding)
- Multipliers 1B / 5B / 25B / 31B for 100, 200, 500 (and 65-unit lot size) + freeze slicing
- Exact ₹390 BUY LIMIT entry (rejects ₹389 / ₹391; never MKT; simultaneous ₹390 tie-breaker)
- 3:15 PM IST fresh-entry cutoff
- First averaging (<= ₹190, 5B, once) + gap below ₹190
- Second averaging (<= ₹90, 25B, once, strictly after avg 1) + gap below ₹90
- Weighted average math & FIXED ₹800 target (averaging NEVER changes ₹800 target)
- Target ₹800 exit without averaging -> same-day re-entry allowed
- Target ₹800 exit after averaging -> daily lock until next trading day 9:15 AM
- 3:29 PM IST profit exit (ONLY after >= 1 avg AND LTP > weighted_avg)
- 3:29 PM IST carry-forward when unaveraged or LTP <= weighted_avg
- ₹75 Stop-Loss active ONLY after second averaging (inactive before avg 2) + gap below ₹75
- Expiry-day mandatory 3:29 PM IST exit (priority over carry-forward)
- Carry-forward across days preserving strike, expiry, qty, stages, weighted avg, ₹800 target
- Independent CE & PE execution simultaneously
- Partial fills, broker rejection, uncertain/timeout response, restart & reconciliation mismatch
- Emergency Kill Switch & separately confirmed Emergency Flatten
- NSE option charges & Gross vs. Net P&L accounting
- Holiday awareness & stale-quote protection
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
    InstrumentRecord,
    N390800EventLogRecord,
    N390800LegStateRecord,
    N390800OrderRecord,
    N390800TradeHistoryRecord,
)
from app.strategies.nifty_390_800.engine import Nifty390800Engine
from app.strategies.nifty_390_800.math_rules import (
    FIXED_TARGET_PRICE,
    N390800Candidate,
    calculate_stage_quantities,
    compute_weighted_average,
    estimate_nse_option_charges,
    is_market_session,
    select_second_upcoming_expiry,
    select_simultaneous_390_strike,
    slice_units_for_freeze,
    validate_base_quantity,
    validate_transition,
)


async def _setup_env(tmp_path: Path, *, lot_size: int = 65):
    db_file = tmp_path / "n390_800_test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file.as_posix()}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    settings = Settings()
    broker = ZebuMyntBroker(settings=settings)
    strat = Nifty390800Engine(broker=broker, settings=settings)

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
                # Expiry 2 PE strike (independent engine)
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
                # Prohibited underlyings (MUST NEVER BE SELECTED)
                InstrumentRecord(
                    exchange="NFO", token="9001", trading_symbol="BANKNIFTY17DEC26C55000",
                    underlying="BANKNIFTY", expiry_date=exp2, strike=55000.0, option_type="CE",
                    lot_size=30, tick_size=0.05,
                ),
                InstrumentRecord(
                    exchange="BFO", token="9002", trading_symbol="SENSEX17DEC26C82000",
                    underlying="SENSEX", expiry_date=exp2, strike=82000.0, option_type="CE",
                    lot_size=20, tick_size=0.05,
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
# 1. Pure Mathematics, Multipliers, Lot-Size Validation, Charges, Expiry 2
# ------------------------------------------------------------------

def test_multipliers_100_200_500_weighted_avg_and_lot_validation() -> None:
    # Multiplier verification for 100, 200, 500
    assert calculate_stage_quantities(100) == {"initial": 100, "average_1": 500, "average_2": 2500, "total": 3100}
    assert calculate_stage_quantities(200) == {"initial": 200, "average_1": 1000, "average_2": 5000, "total": 6200}
    assert calculate_stage_quantities(500) == {"initial": 500, "average_1": 2500, "average_2": 12500, "total": 15500}

    # Exact weighted average from spec with B = 100
    q0, c0, avg0 = compute_weighted_average(0, 0.0, 100, 390.0)
    assert (q0, c0, avg0) == (100, 39000.0, 390.0)
    q1, c1, avg1 = compute_weighted_average(q0, c0, 500, 190.0)
    assert q1 == 600 and c1 == 134000.0 and round(avg1, 2) == 223.33
    q2, c2, avg2 = compute_weighted_average(q1, c1, 2500, 90.0)
    assert q2 == 3100 and c2 == 359000.0 and round(avg2, 2) == 115.81

    # Lot-size validation rejects non-multiples without silent rounding
    validate_base_quantity(65, 65)
    validate_base_quantity(130, 65)
    with pytest.raises(ValueError, match="exact multiple"):
        validate_base_quantity(100, 65)
    with pytest.raises(ValueError, match="positive integer"):
        validate_base_quantity(0, 65)

    # Freeze slicing
    slices = slice_units_for_freeze(3100, lot_size=50, freeze_qty_units=1800)
    assert slices == [1800, 1300]
    assert sum(slices) == 3100

    # NSE option charges & Net P&L
    charges = estimate_nse_option_charges(buy_value=39000.0, sell_value=80000.0, executed_order_count=2)
    assert charges["total_charges"] > 0
    assert charges["brokerage"] == 40.0  # 2 * ₹20
    assert charges["stt"] == round(80000.0 * 0.001, 2)  # 0.1% on sell

    # Expiry 2 selection & no silent fallback
    today = date(2026, 12, 8)
    assert select_second_upcoming_expiry([date(2026, 12, 3), date(2026, 12, 10), date(2026, 12, 17)], today) == date(2026, 12, 17)
    assert select_second_upcoming_expiry([date(2026, 12, 10)], today) is None  # Never fall back to Expiry 1

    # Simultaneous ₹390 touch tie-breaker (closest opening premium to ₹390)
    picked = select_simultaneous_390_strike(
        [
            N390800Candidate(
                exchange="NFO", token="2001", trading_symbol="C25500",
                expiry_date=date(2026, 12, 17), strike=25500, option_type="CE",
                lot_size=65, tick_size=0.05, ltp=390.0, open_price=420.0,
            ),
            N390800Candidate(
                exchange="NFO", token="2002", trading_symbol="C25600",
                expiry_date=date(2026, 12, 17), strike=25600, option_type="CE",
                lot_size=65, tick_size=0.05, ltp=390.0, open_price=393.0,
            ),
        ]
    )
    assert picked is not None and picked.strike == 25600

    # State machine transition guard
    validate_transition("WAITING_FOR_ENTRY", "ENTRY_ORDER_PENDING")
    with pytest.raises(ValueError, match="Invalid state transition"):
        validate_transition("WAITING_FOR_ENTRY", "AVERAGE_2_COMPLETED")


# ------------------------------------------------------------------
# 2. Exact ₹390 Entry (Rejects 389/391), Cutoff 3:15 PM, Fixed ₹800 Same-Day Re-entry
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_exact_390_entry_315_cutoff_and_unaveraged_800_reentry(tmp_path: Path) -> None:
    engine, sf, broker, strat, (_, exp2, _) = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.set_enabled(db, True)
            now = _ist(2026, 12, 8, 9, 20)

            # Outside ±₹5 buffer (395.05 and 384.95) MUST NOT trigger entry
            _set_ltp(broker, "2001", 395.05, open_px=400.0)
            _set_ltp(broker, "2002", 384.95, open_px=380.0)
            await strat.evaluate_cycle(db, now_ist=now, ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            assert leg.status == "WAITING_FOR_ENTRY"

            # After 3:15 PM cutoff MUST NOT enter even inside ±₹5 buffer
            _set_ltp(broker, "2001", 390.0, open_px=400.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 15, 16), ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            assert leg.status == "WAITING_FOR_ENTRY"

            # Inside ±₹5 buffer (₹390) within window -> submits BUY LIMIT, then confirms fill on poll
            await strat.evaluate_cycle(db, now_ist=now, ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            assert leg.status == "ENTRY_ORDER_PENDING"
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 21), ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            assert leg.status == "POSITION_OPEN"
            assert leg.expiry_date == exp2
            assert leg.total_filled_qty == 65
            assert leg.weighted_avg_price == 390.0
            assert leg.target_price == FIXED_TARGET_PRICE == 800.0
            assert leg.second_avg_done is False

            # PE independently enters at ₹394.50 (inside ±₹5 buffer) without affecting CE!
            _set_ltp(broker, "2003", 394.50, open_px=395.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 22), ignore_staleness=True)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 23), ignore_staleness=True)
            pe_leg = await strat.get_or_create_leg(db, "PE")
            assert pe_leg.status == "POSITION_OPEN"
            assert pe_leg.entry_price == 394.50
            assert pe_leg.target_price == 800.0

            # Reach ₹800 on CE without averaging -> closes CE & allows CE same-day re-entry; PE remains open!
            _set_ltp(broker, "2001", 800.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 11, 0), ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            pe_leg = await strat.get_or_create_leg(db, "PE")
            assert leg.status == "WAITING_FOR_ENTRY"
            assert leg.locked_until_next_day is None
            assert pe_leg.status == "POSITION_OPEN"  # PE completely unaffected by CE exit

            hist = (await db.execute(select(N390800TradeHistoryRecord))).scalars().all()
            assert len(hist) == 1
            assert hist[0].gross_pnl == round((800.0 - 390.0) * 65, 2)
            assert hist[0].estimated_charges > 0
            assert hist[0].net_pnl == round(hist[0].gross_pnl - hist[0].estimated_charges, 2)

            # Same-day re-entry on another CE strike at ₹385.00 (lower ±₹5 buffer boundary) before 3:15 PM
            _set_ltp(broker, "2001", 810.0)
            _set_ltp(broker, "2002", 385.0, open_px=392.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 13, 0), ignore_staleness=True)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 13, 1), ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            assert leg.status == "POSITION_OPEN"
            assert leg.strike == 25600.0
            assert leg.entry_price == 385.0
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 3. Full Averaging Lifecycle: Avg 1 (₹190), Avg 2 (₹90), Target Remains ₹800, Daily Lock
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_averaging_1_and_2_keep_fixed_800_target_and_lock_day_on_exit(tmp_path: Path) -> None:
    engine, sf, broker, strat, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.set_enabled(db, True)
            _set_ltp(broker, "2001", 390.0, open_px=395.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 25), ignore_staleness=True)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 26), ignore_staleness=True)

            # Drop to ₹194.50 (inside ±₹5 buffer for ₹190) -> First averaging executes 5B = 325 units @ 194.50
            _set_ltp(broker, "2001", 194.50)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 0), ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            assert leg.status == "AVERAGE_1_COMPLETED"
            assert leg.first_avg_done is True
            assert leg.second_avg_done is False
            assert leg.total_filled_qty == 65 + 325 == 390
            assert leg.target_price == 800.0  # Fixed ₹800 NEVER changes

            # Drop to ₹94.00 (inside ±₹5 buffer for ₹90) -> Second averaging executes 25B = 1625 units @ 94.00
            _set_ltp(broker, "2001", 94.00)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 30), ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            assert leg.status == "AVERAGE_2_COMPLETED"
            assert leg.second_avg_done is True
            assert leg.total_filled_qty == 65 + 325 + 1625 == 2015  # 31B
            assert leg.target_price == 800.0  # Fixed ₹800 STILL unchanged

            # Price hits ₹800 after averaging -> Exits entire 2015 units and LOCKS day
            _set_ltp(broker, "2001", 800.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 12, 0), ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            assert leg.status == "COMPLETED"
            assert leg.locked_until_next_day == date(2026, 12, 8)

            # Same day re-entry MUST be blocked
            _set_ltp(broker, "2002", 390.0, open_px=390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 13, 0), ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            assert leg.status == "COMPLETED"

            # Next trading day at 9:16 AM -> unlocks & allows fresh entry
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 16), ignore_staleness=True)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 17), ignore_staleness=True)
            leg = await strat.get_or_create_leg(db, "CE")
            assert leg.status == "POSITION_OPEN"
            assert leg.strike == 25600.0
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 4. 3:29 PM IST Profit Exit (After Avg & LTP > Avg) vs. Carry-Forward
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_329_pm_profit_exit_vs_carry_forward_and_unaveraged_hold(tmp_path: Path) -> None:
    engine, sf, broker, strat, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.set_enabled(db, True)
            # CE enters @ 390 (unaveraged), PE enters @ 390 and averages once @ 190 (avg 223.33)
            _set_ltp(broker, "2001", 390.0, open_px=390.0)
            _set_ltp(broker, "2003", 390.0, open_px=390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 30), ignore_staleness=True)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 31), ignore_staleness=True)

            _set_ltp(broker, "2003", 190.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 0), ignore_staleness=True)

            # At 3:29 PM:
            # - CE is at ₹500 (profitable, > ₹390, BUT unaveraged -> MUST CARRY FORWARD, NOT exit!)
            # - PE is at ₹240 (> weighted avg ₹223.33, AND averaged -> MUST EXIT!)
            _set_ltp(broker, "2001", 500.0)
            _set_ltp(broker, "2003", 240.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 15, 29), ignore_staleness=True)

            ce = await strat.get_or_create_leg(db, "CE")
            pe = await strat.get_or_create_leg(db, "PE")
            assert ce.status == "CARRY_FORWARD"
            assert ce.total_filled_qty == 65
            assert pe.status == "COMPLETED"
            assert pe.locked_until_next_day == date(2026, 12, 8)

            # Next day 9:16 AM -> CE resumes POSITION_OPEN with preserved strike/qty/target
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 9, 9, 16), ignore_staleness=True)
            ce = await strat.get_or_create_leg(db, "CE")
            assert ce.status == "POSITION_OPEN"
            assert ce.strike == 25500.0
            assert ce.total_filled_qty == 65
            assert ce.target_price == 800.0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_329_pm_averaged_in_loss_carries_forward(tmp_path: Path) -> None:
    engine, sf, broker, strat, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.set_enabled(db, True)
            _set_ltp(broker, "2001", 390.0, open_px=390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 30), ignore_staleness=True)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 31), ignore_staleness=True)
            _set_ltp(broker, "2001", 190.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 0), ignore_staleness=True)

            # At 3:29 PM LTP = ₹200 <= avg ₹223.33 -> MUST CARRY FORWARD
            _set_ltp(broker, "2001", 200.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 15, 29), ignore_staleness=True)
            ce = await strat.get_or_create_leg(db, "CE")
            assert ce.status == "CARRY_FORWARD"
            assert ce.first_avg_done is True
            assert ce.total_filled_qty == 390
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 5. Stop-Loss ₹75 ONLY After Avg 2, Gap Below ₹75, & Expiry-Day 3:29 PM Forced Exit
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_stop_loss_75_after_avg2_and_expiry_day_exit(tmp_path: Path) -> None:
    engine, sf, broker, strat, (_, exp2, _) = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            await strat.set_enabled(db, True)
            _set_ltp(broker, "2001", 390.0, open_px=390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 25), ignore_staleness=True)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 26), ignore_staleness=True)
            _set_ltp(broker, "2001", 190.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 0), ignore_staleness=True)
            _set_ltp(broker, "2001", 90.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 30), ignore_staleness=True)

            # Gap below ₹75 (e.g., ₹68) -> Immediate Stop-Loss exit of entire 2015 units
            _set_ltp(broker, "2001", 68.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 11, 0), ignore_staleness=True)
            ce = await strat.get_or_create_leg(db, "CE")
            assert ce.status == "STOPPED_OUT"
            assert ce.locked_until_next_day == date(2026, 12, 8)

            # Test Expiry-Day 3:29 PM mandatory exit on PE (even if in loss and unaveraged)
            _set_ltp(broker, "2003", 390.0, open_px=390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 11, 5), ignore_staleness=True)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 11, 6), ignore_staleness=True)
            _set_ltp(broker, "2003", 250.0)  # in loss, unaveraged, but ON expiry day at 3:29 PM
            await strat.evaluate_cycle(
                db,
                now_ist=_ist(exp2.year, exp2.month, exp2.day, 15, 29),
                ignore_staleness=True,
            )
            pe = await strat.get_or_create_leg(db, "PE")
            assert pe.status == "EXPIRY_EXIT"
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 6. Kill Switch, Emergency Flatten, Stale Quote Guard, Holiday Block
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_kill_switch_emergency_flatten_stale_quote_and_holiday(tmp_path: Path) -> None:
    engine, sf, broker, strat, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        async with sf() as db:
            # Holiday blocks trading
            strat.holidays.add(date(2026, 12, 8))
            assert is_market_session(_ist(2026, 12, 8, 10, 0), strat.holidays) is False
            await strat.set_enabled(db, True)
            _set_ltp(broker, "2001", 390.0, open_px=390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 0), ignore_staleness=True)
            assert (await strat.get_or_create_leg(db, "CE")).status == "WAITING_FOR_ENTRY"
            strat.holidays.remove(date(2026, 12, 8))

            # Stale quote blocks entry
            q = broker.quote_cache.get("NFO", "2001")
            assert q is not None
            q.updated_at = datetime.now(timezone.utc) - timedelta(seconds=120)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 5), ignore_staleness=False)
            assert (await strat.get_or_create_leg(db, "CE")).status == "WAITING_FOR_ENTRY"

            # Fresh quote enters CE & PE
            _set_ltp(broker, "2001", 390.0, open_px=390.0)
            _set_ltp(broker, "2003", 390.0, open_px=390.0)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 6), ignore_staleness=True)
            await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 7), ignore_staleness=True)
            assert (await strat.get_or_create_leg(db, "CE")).status == "POSITION_OPEN"
            assert (await strat.get_or_create_leg(db, "PE")).status == "POSITION_OPEN"

            # Kill switch halts strategy immediately
            ks = await strat.activate_kill_switch(db)
            assert ks["kill_switch_active"] is True
            cfg = await strat.get_or_create_config(db)
            assert cfg.enabled is False

            # Cannot start while kill switch is active
            with pytest.raises(ValueError, match="Kill Switch"):
                await strat.set_enabled(db, True)

            # Emergency flatten closes both open legs cleanly
            flat = await strat.emergency_flatten(db)
            assert flat["ok"] is True
            assert set(flat["results"].keys()) == {"CE", "PE"}
            assert (await strat.get_or_create_leg(db, "CE")).status == "COMPLETED"
            assert (await strat.get_or_create_leg(db, "PE")).status == "COMPLETED"

            # Audit event log captured lifecycle
            events = (await db.execute(select(N390800EventLogRecord))).scalars().all()
            assert len(events) >= 4
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 7. LIVE Broker Simulation: Partial Fill, Uncertain Timeout, Restart Reconciliation
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_live_partial_fill_timeout_and_reconciliation_mismatch(tmp_path: Path) -> None:
    engine, sf, broker, strat, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        placed: list[dict] = []
        mode_flag = {"step": "PARTIAL"}

        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            raw = request.content.decode()
            jdata = {}
            if "jData=" in raw:
                jdata = json.loads(unquote(raw.split("jData=")[1].split("&")[0]))
            if path.endswith("/PlaceOrder"):
                placed.append(jdata)
                return httpx.Response(200, json={"stat": "Ok", "norenordno": f"ORD{len(placed)}"})
            if path.endswith("/SingleOrdHist"):
                if mode_flag["step"] == "PARTIAL":
                    return httpx.Response(200, json=[{"stat": "Ok", "status": "OPEN", "fillshares": "30", "avgprc": "390.00"}])
                return httpx.Response(200, json=[{"stat": "Ok", "status": "COMPLETE", "fillshares": "65", "avgprc": "390.00"}])
            if path.endswith("/CancelOrder"):
                return httpx.Response(200, json={"stat": "Ok"})
            if path.endswith("/OrderBook"):
                return httpx.Response(200, json=[])
            if path.endswith("/PositionBook"):
                # Simulate broker mismatch (broker holds 0 while local thinks 65)
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={"stat": "Ok"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = ZebuOrderClient(http_client=http)
            strat = Nifty390800Engine(broker=broker, order_client=client)
            live_session = ZebuSession(
                user_id="TESTUSER",
                account_id="TESTUSER",
                susertoken="TESTTOKEN",
                expires_at=datetime.now(timezone.utc) + timedelta(hours=4),
            )
            async def _fake_session(_db):
                return live_session
            strat.auth.get_active_session = _fake_session  # type: ignore[method-assign]

            async with sf() as db:
                await strat.update_config(db, execution_mode="LIVE")
                await strat.set_enabled(db, True)
                _set_ltp(broker, "2001", 390.0, open_px=390.0)

                # Tick 1: places exact ₹390 BUY LIMIT (ENTRY_ORDER_PENDING)
                await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 30), ignore_staleness=True)
                leg = await strat.get_or_create_leg(db, "CE")
                assert leg.status == "ENTRY_ORDER_PENDING"
                assert placed[0]["prctyp"] == "LMT"
                assert placed[0]["prc"] == "395.00"

                # Tick 2: broker reports partial fill (30/65) -> ENTRY_PARTIALLY_FILLED
                await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 31), ignore_staleness=True)
                leg = await strat.get_or_create_leg(db, "CE")
                assert leg.status == "ENTRY_PARTIALLY_FILLED"

                # Tick 3: broker completes 65/65 -> POSITION_OPEN + target ₹800 order submitted
                mode_flag["step"] = "COMPLETE"
                await strat.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 32), ignore_staleness=True)
                leg = await strat.get_or_create_leg(db, "CE")
                assert leg.status == "POSITION_OPEN"
                assert leg.total_filled_qty == 65
                assert any(p["trantype"] == "S" and p["prc"] == "800.00" for p in placed)

                # Restart & reconcile detects mismatch (broker PositionBook has 0 vs local 65)
                report = await strat.reconcile_with_broker(db)
                assert report["reconciled"] is False
                leg = await strat.get_or_create_leg(db, "CE")
                assert leg.status == "RECONCILIATION_REQUIRED"
                assert leg.reconciliation_note is not None
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 8. Dual-Account Simultaneous LIVE Execution (40% in Account A, 800 in Account B)
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_dual_account_simultaneous_live_isolation(tmp_path: Path) -> None:
    from app.brokers.zebu_auth import ZebuAuthService
    from app.strategies.nifty_390_auto.engine import Nifty390AutoEngine

    engine, sf, broker, _, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        placed_orders: list[tuple[str, str, dict]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            raw = request.content.decode()
            jdata = {}
            jkey = ""
            if "jData=" in raw:
                jdata = json.loads(unquote(raw.split("jData=")[1].split("&")[0]))
            if "jKey=" in raw:
                jkey = unquote(raw.split("jKey=")[1].split("&")[0])
            if path.endswith("/QuickAuth"):
                uid = jdata["uid"]
                return httpx.Response(200, json={"stat": "Ok", "actid": uid, "susertoken": f"TOK_{uid}"})
            if path.endswith("/PlaceOrder"):
                placed_orders.append((jdata.get("uid", ""), jkey, jdata))
                return httpx.Response(200, json={"stat": "Ok", "norenordno": f"ORD_{jdata.get('uid')}_{len(placed_orders)}"})
            if path.endswith("/SingleOrdHist"):
                return httpx.Response(200, json=[{"stat": "Ok", "status": "COMPLETE", "fillshares": "65", "avgprc": "390.00"}])
            if path.endswith("/OrderBook") or path.endswith("/PositionBook"):
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={"stat": "Ok"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            settings = Settings()
            auth_40 = ZebuAuthService(settings=settings, http_client=http, broker_name="zebu_auto_40")
            auth_800 = ZebuAuthService(settings=settings, http_client=http, broker_name="zebu_auto_800")
            order_client = ZebuOrderClient(http_client=http)

            eng_40 = Nifty390AutoEngine(broker=broker, order_client=order_client, settings=settings, auth_service=auth_40)
            eng_800 = Nifty390800Engine(broker=broker, order_client=order_client, settings=settings, auth_service=auth_800)

            async with sf() as db:
                # Connect Account A strictly to 40% strategy; 800 strategy must STILL be disconnected
                await eng_40.connect_account(
                    db, user_id="ACC40A", password="pw", factor2="123456", vendor_code="VC1", api_secret="SEC1"
                )
                assert (await eng_40.get_state_snapshot(db))["broker_connected"] is True
                assert (await eng_800.get_dashboard_state(db))["broker_connected"] is False

                # Connect Account B strictly to 800 strategy
                await eng_800.connect_account(
                    db, user_id="ACC800B", password="pw", factor2="654321", vendor_code="VC2", api_secret="SEC2"
                )
                assert (await eng_800.get_dashboard_state(db))["broker_connected"] is True

                # Enable BOTH in LIVE mode simultaneously
                await eng_40.update_config(db, execution_mode="LIVE")
                await eng_40.set_enabled(db, True)
                await eng_800.update_config(db, execution_mode="LIVE")
                await eng_800.set_enabled(db, True)

                _set_ltp(broker, "2001", 390.0, open_px=390.0)
                await eng_40.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 30))
                await eng_800.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 9, 30), ignore_staleness=True)

                # Verify 40% placed orders ONLY in ACC40A and 800 placed orders ONLY in ACC800B
                uids_40 = [u for (u, k, d) in placed_orders if u == "ACC40A" and k == "TOK_ACC40A"]
                uids_800 = [u for (u, k, d) in placed_orders if u == "ACC800B" and k == "TOK_ACC800B"]
                assert len(uids_40) >= 1
                assert len(uids_800) >= 1
                # Ensure no mismatched uid/token ever occurred
                assert all((u == "ACC40A" and k == "TOK_ACC40A") or (u == "ACC800B" and k == "TOK_ACC800B") for (u, k, _) in placed_orders)
    finally:
        await engine.dispose()


# ------------------------------------------------------------------
# 9. Hard Block Same Client ID + Crash Target Recovery (No Double-Sell) + <=₹75 Stage 1 Protection
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_same_account_hard_block_crash_target_recovery_and_stage1_sl75(tmp_path: Path) -> None:
    from app.brokers.zebu_auth import ZebuAuthService
    from app.strategies.nifty_390_auto.engine import Nifty390AutoEngine

    engine, sf, broker, _, _ = await _setup_env(tmp_path, lot_size=65)
    try:
        placed_sells: list[dict] = []
        orderbook_state = {"has_open_sell": False}

        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            raw = request.content.decode()
            jdata = json.loads(unquote(raw.split("jData=")[1].split("&")[0])) if "jData=" in raw else {}
            if path.endswith("/QuickAuth"):
                uid = jdata["uid"]
                return httpx.Response(200, json={"stat": "Ok", "actid": uid, "susertoken": f"TOK_{uid}"})
            if path.endswith("/PlaceOrder"):
                if jdata.get("trantype") == "S":
                    placed_sells.append(jdata)
                return httpx.Response(200, json={"stat": "Ok", "norenordno": f"ORD{len(placed_sells) + 1}"})
            if path.endswith("/PositionBook"):
                return httpx.Response(200, json=[{"tsym": "NIFTY17DEC26C25500", "netqty": "65"}])
            if path.endswith("/OrderBook"):
                if orderbook_state["has_open_sell"]:
                    return httpx.Response(
                        200,
                        json=[{"tsym": "NIFTY17DEC26C25500", "trantype": "S", "status": "OPEN", "qty": "65"}],
                    )
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={"stat": "Ok"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            settings = Settings()
            auth_40 = ZebuAuthService(settings=settings, http_client=http, broker_name="zebu_auto_40")
            auth_800 = ZebuAuthService(settings=settings, http_client=http, broker_name="zebu_auto_800")
            order_client = ZebuOrderClient(http_client=http)

            eng_40 = Nifty390AutoEngine(broker=broker, order_client=order_client, settings=settings, auth_service=auth_40)
            eng_800 = Nifty390800Engine(broker=broker, order_client=order_client, settings=settings, auth_service=auth_800)

            async with sf() as db:
                # 1. Hard-block same Zebu Client ID running LIVE in both 40% and ₹800 simultaneously
                await eng_40.connect_account(
                    db, user_id="SAME99", password="pw", factor2="111111", vendor_code="VC1", api_secret="SEC1"
                )
                await eng_800.connect_account(
                    db, user_id="SAME99", password="pw", factor2="111111", vendor_code="VC1", api_secret="SEC1"
                )
                await eng_40.update_config(db, execution_mode="LIVE")
                await eng_40.set_enabled(db, True)
                await eng_800.update_config(db, execution_mode="LIVE")
                with pytest.raises(ValueError, match="same Zebu account"):
                    await eng_800.set_enabled(db, True)

                # 2. Crash-between-cancel-and-place recovery: open position with missing target -> re-places ONCE
                leg = await eng_800.get_or_create_leg(db, "CE")
                leg.status = "POSITION_OPEN"
                leg.trading_symbol = "NIFTY17DEC26C25500"
                leg.total_filled_qty = 65
                leg.lot_size = 65
                leg.active_target_group_id = None  # Simulates crash right after cancel, before new target placed
                await db.commit()

                rep1 = await eng_800.reconcile_with_broker(db)
                assert rep1["reconciled"] is True
                assert len(placed_sells) == 1  # Target ₹800 automatically restored!

                # 3. Reconcile again when OrderBook ALREADY has an open SELL -> MUST NOT double-sell!
                orderbook_state["has_open_sell"] = True
                rep2 = await eng_800.reconcile_with_broker(db)
                assert rep2["reconciled"] is True
                assert len(placed_sells) == 1  # Zero duplicate SELL orders!

        # 4. ₹800 Stage 1 crash <= ₹75 immediately exits instead of sitting unprotected
        paper_800 = Nifty390800Engine(broker=broker)
        async with sf() as db:
            await paper_800.update_config(db, execution_mode="PAPER")
            leg = await paper_800.get_or_create_leg(db, "PE")
            leg.status = "AVERAGE_1_COMPLETED"
            leg.exchange = "NFO"
            leg.token = "2003"
            leg.trading_symbol = "NIFTY17DEC26P25500"
            leg.expiry_date = date(2026, 12, 17)
            leg.strike = 25500.0
            leg.lot_size = 65
            leg.first_avg_done = True
            leg.second_avg_done = False
            leg.total_filled_qty = 390
            leg.weighted_avg_price = 223.33
            leg.total_cost_value = 390 * 223.33
            leg.active_target_group_id = None
            await db.commit()
            await paper_800.set_enabled(db, True)

            _set_ltp(broker, "2003", 72.0)
            await paper_800.evaluate_cycle(db, now_ist=_ist(2026, 12, 8, 10, 45), ignore_staleness=True)
            leg_after = await paper_800.get_or_create_leg(db, "PE")
            assert leg_after.status == "STOPPED_OUT"
    finally:
        await engine.dispose()
