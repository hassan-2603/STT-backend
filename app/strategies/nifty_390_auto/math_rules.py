"""
Pure deterministic mathematics, expiry selection, freeze-quantity slicing,
and IST trading-window rules for the NIFTY 390 Averaging Strategy.

All approved Part 17 decisions are encoded explicitly here:
- Target exit tick conversion (A4): always floor DOWN to valid 0.05 tick
  with a ₹1.00 exit cushion (e.g. 162.13 -> 161.10, 546.00 -> 545.00).
- Fresh initial ₹390 entries stop at 15:15 IST; averaging & exits continue
  until 15:30 IST (A5).
"""

from dataclasses import dataclass
from datetime import date, datetime, time as dt_time
import math
from typing import Iterable, Optional

from app.brokers.zebu_auth import IST

# Exact strategy constants from the 390 Averaging Strategy specification
UNDERLYING_SYMBOL = "NIFTY"
INITIAL_ENTRY_PRICE = 390.0
FIRST_AVG_TRIGGER_PRICE = 190.0
SECOND_AVG_TRIGGER_PRICE = 90.0
STOP_LOSS_PRICE = 75.0
TARGET_MULTIPLIER = 1.40

# Multipliers applied to configurable base quantity B (in exchange lots)
STAGE_0_MULTIPLIER = 1
STAGE_1_MULTIPLIER = 5
STAGE_2_MULTIPLIER = 25
MAX_TOTAL_MULTIPLIER = STAGE_0_MULTIPLIER + STAGE_1_MULTIPLIER + STAGE_2_MULTIPLIER  # 31

MARKET_OPEN_TIME = dt_time(9, 15, 0)
FRESH_ENTRY_CUTOFF_TIME = dt_time(15, 15, 0)
EXPIRY_EXIT_TIME = dt_time(15, 29, 0)
MARKET_CLOSE_TIME = dt_time(15, 30, 0)


def floor_to_tick(price: float, tick_size: float = 0.05) -> float:
    """Always round DOWN to the nearest valid exchange tick (e.g. ₹0.05)."""
    ti = tick_size if tick_size > 0 else 0.05
    # Guard against IEEE-754 representation drift like 161.10 / 0.05 = 3221.9999999999995
    steps = math.floor((price / ti) + 1e-9)
    return round(max(ti, steps * ti), 2)


def is_within_buy_buffer(ltp: float, trigger_price: float, buffer: float = 5.0) -> bool:
    """
    Reuses the exact existing website ScannerEngine buffer rule:
    abs(ltp - trigger_price) <= buffer (e.g. ±₹5 -> 385-395, 185-195, 85-95).
    """
    buf = max(0.0, float(buffer))
    return (trigger_price - buf - 1e-9) <= ltp <= (trigger_price + buf + 1e-9)


def compute_buy_limit_in_buffer(
    ltp: float,
    trigger_price: float,
    *,
    buffer: float = 5.0,
    tick_size: float = 0.05,
) -> float:
    """
    Compute a marketable BUY LIMIT price capped at the upper boundary of the permitted ±buffer window:
    - Entry/Avg triggers ONLY when LTP is inside the permitted buffer (e.g. ₹385-₹395).
    - Submitting the BUY LIMIT at `trigger_price + buffer` (e.g. ₹395.00, ₹195.00, ₹95.00) lets NSE
      fill immediately at the best available seller Ask without missing fast moves, while strictly
      NEVER paying above the upper buffer boundary.
    """
    upper_bound = trigger_price + max(0.0, float(buffer))
    return floor_to_tick(upper_bound, tick_size)


def compute_targets(
    avg_price: float,
    *,
    tick_size: float = 0.05,
    exit_cushion: float = 1.0,
) -> tuple[float, float]:
    """
    Compute both:
    - theoretical_target = round(avg_price * 1.40, 2)
    - executable_target = floor_to_tick(theoretical_target - exit_cushion, tick_size)

    Per approved rule A4: always round down to lower tick and apply ₹1 exit cushion
    so target sell orders fill reliably (e.g. 162.13 -> 161.10, 546.00 -> 545.00).
    """
    theoretical = round(avg_price * TARGET_MULTIPLIER, 2)
    cushioned = max(tick_size, theoretical - max(0.0, exit_cushion))
    executable = floor_to_tick(cushioned, tick_size)
    return (theoretical, executable)


def stage_lots_for_base(base_lots: int, stage: int) -> int:
    """Return intended lot count for stage 0 (B), stage 1 (5B), or stage 2 (25B)."""
    b = max(1, int(base_lots))
    if stage == 0:
        return b * STAGE_0_MULTIPLIER
    if stage == 1:
        return b * STAGE_1_MULTIPLIER
    if stage == 2:
        return b * STAGE_2_MULTIPLIER
    raise ValueError(f"Unsupported averaging stage: {stage}")


def compute_weighted_average(
    prev_qty: int,
    prev_cost: float,
    added_qty: int,
    added_price: float,
) -> tuple[int, float, float]:
    """
    Update weighted average strictly from actual executed quantities and prices.
    Returns (new_total_qty, new_total_cost, new_avg_price).
    """
    new_qty = max(0, int(prev_qty)) + max(0, int(added_qty))
    new_cost = float(prev_cost) + (max(0, int(added_qty)) * float(added_price))
    if new_qty <= 0:
        return (0, 0.0, 0.0)
    return (new_qty, round(new_cost, 6), round(new_cost / new_qty, 4))


def slice_quantity_for_freeze(
    total_lots: int,
    lot_size: int,
    freeze_qty_units: int = 1800,
) -> list[int]:
    """
    Convert requested exchange lots into valid broker order quantity slices (in units)
    respecting NSE NIFTY freeze quantity limits. Every slice is an exact multiple of
    `lot_size`, and `sum(slices) == total_lots * lot_size`.
    """
    lots = max(0, int(total_lots))
    ls = max(1, int(lot_size))
    if lots == 0:
        return []
    total_units = lots * ls
    max_units_per_order = max(ls, (max(ls, int(freeze_qty_units)) // ls) * ls)

    slices: list[int] = []
    remaining = total_units
    while remaining > 0:
        chunk = min(remaining, max_units_per_order)
        slices.append(chunk)
        remaining -= chunk
    return slices


def select_second_upcoming_expiry(
    available_expiries: Iterable[date],
    today: Optional[date] = None,
) -> Optional[date]:
    """
    Strictly select the SECOND upcoming valid NIFTY weekly expiry (index 1).
    Never selects the nearest/first upcoming expiry (index 0).
    """
    ref_day = today or datetime.now(IST).date()
    upcoming = sorted({d for d in available_expiries if d >= ref_day})
    if len(upcoming) < 2:
        return None
    return upcoming[1]


@dataclass(frozen=True)
class StrikeCandidate:
    exchange: str
    token: str
    trading_symbol: str
    expiry_date: date
    strike: float
    option_type: str  # "CE" | "PE"
    lot_size: int
    tick_size: float
    ltp: float
    open_price: Optional[float] = None


def select_simultaneous_390_candidate(
    candidates: list[StrikeCandidate],
) -> Optional[StrikeCandidate]:
    """
    If multiple strikes touch ₹390 simultaneously, select the strike whose
    opening premium was closest to ₹390 (deterministic tie-breaker by strike).
    """
    if not candidates:
        return None
    return min(
        candidates,
        key=lambda c: (
            abs((c.open_price if (c.open_price is not None and c.open_price > 0) else c.ltp) - INITIAL_ENTRY_PRICE),
            abs(c.ltp - INITIAL_ENTRY_PRICE),
            c.strike,
        ),
    )


def to_ist(dt: Optional[datetime] = None) -> datetime:
    now = dt or datetime.now(IST)
    if now.tzinfo is None:
        return now.replace(tzinfo=IST)
    return now.astimezone(IST)


def is_after_market_open(now_ist: datetime) -> bool:
    """Do not enter immediately at 09:15:00 opening tick; require > 09:15:00 and weekday."""
    if now_ist.weekday() >= 5:
        return False
    t = now_ist.time()
    return MARKET_OPEN_TIME < t <= MARKET_CLOSE_TIME


def is_fresh_entry_allowed_time(now_ist: datetime) -> bool:
    """Fresh initial ₹390 entry allowed after 09:15:00 up to 15:15:00 IST (A5)."""
    if now_ist.weekday() >= 5:
        return False
    t = now_ist.time()
    return MARKET_OPEN_TIME < t <= FRESH_ENTRY_CUTOFF_TIME


def is_averaging_or_exit_allowed_time(now_ist: datetime) -> bool:
    """Averaging and protective exits continue through 15:30:00 IST (A5)."""
    if now_ist.weekday() >= 5:
        return False
    t = now_ist.time()
    return MARKET_OPEN_TIME <= t <= MARKET_CLOSE_TIME


def is_expiry_exit_time(
    now_ist: datetime,
    expiry_date: Optional[date],
    nearest_expiry: Optional[date] = None,
) -> bool:
    """
    Force square-off at >= 15:29:00 IST on:
    1) Current 1st upcoming NIFTY weekly expiry (`nearest_expiry`), so the 2nd-expiry
       position is closed before it becomes 1st expiry the next trading day; OR
    2) The contract's own `expiry_date` (fallback safety).
    """
    today = now_ist.date()
    if expiry_date is not None and today > expiry_date:
        return True
    if nearest_expiry is not None and today == nearest_expiry and now_ist.time() >= EXPIRY_EXIT_TIME:
        return True
    if expiry_date is not None and today == expiry_date and now_ist.time() >= EXPIRY_EXIT_TIME:
        return True
    return False
