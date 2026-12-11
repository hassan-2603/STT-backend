"""
Deterministic strategy mathematics, lot-size validation, freeze-limit slicing,
NSE options charge calculations (Net P&L), Expiry 2 selection, IST session clocks,
and validated state-machine transitions for the NIFTY 390 -> 800 Strategy.
"""

from dataclasses import dataclass
from datetime import date, datetime, time as dt_time
import math
from typing import Iterable, Optional

from app.brokers.zebu_auth import IST

# Strictly NIFTY only
ALLOWED_UNDERLYING = "NIFTY"

# Fixed strategy price thresholds
INITIAL_ENTRY_PRICE = 390.0
FIRST_AVG_TRIGGER = 190.0
SECOND_AVG_TRIGGER = 90.0
FIXED_TARGET_PRICE = 800.0  # ALWAYS ₹800 — averaging NEVER changes this target
STOP_LOSS_PRICE = 75.0      # Active ONLY after second averaging is confirmed

# Multipliers of configurable BASE QUANTITY (in units)
MULT_INITIAL = 1
MULT_AVG_1 = 5
MULT_AVG_2 = 25
MULT_TOTAL = 31

# Authoritative IST times (Asia/Kolkata)
MARKET_OPEN_IST = dt_time(9, 15, 0)
ENTRY_CUTOFF_IST = dt_time(15, 15, 0)
SCHEDULED_EXIT_IST = dt_time(15, 29, 0)
MARKET_CLOSE_IST = dt_time(15, 30, 0)

# Validated state machine transitions (Section 20)
VALID_STATES = {
    "DISABLED",
    "WAITING_FOR_ENTRY",
    "ENTRY_ORDER_PENDING",
    "ENTRY_PARTIALLY_FILLED",
    "POSITION_OPEN",
    "AVERAGE_1_PENDING",
    "AVERAGE_1_COMPLETED",
    "AVERAGE_2_PENDING",
    "AVERAGE_2_COMPLETED",
    "EXIT_ORDER_PENDING",
    "EXIT_PARTIALLY_FILLED",
    "CARRY_FORWARD",
    "COMPLETED",
    "STOPPED_OUT",
    "EXPIRY_EXIT",
    "RECONCILIATION_REQUIRED",
    "ERROR_SAFE_MODE",
}

VALID_TRANSITIONS: dict[str, set[str]] = {
    "DISABLED": {"WAITING_FOR_ENTRY", "RECONCILIATION_REQUIRED"},
    "WAITING_FOR_ENTRY": {"ENTRY_ORDER_PENDING", "DISABLED", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE"},
    "ENTRY_ORDER_PENDING": {"ENTRY_PARTIALLY_FILLED", "POSITION_OPEN", "WAITING_FOR_ENTRY", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE"},
    "ENTRY_PARTIALLY_FILLED": {"POSITION_OPEN", "EXIT_ORDER_PENDING", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE"},
    "POSITION_OPEN": {"AVERAGE_1_PENDING", "EXIT_ORDER_PENDING", "CARRY_FORWARD", "COMPLETED", "EXPIRY_EXIT", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE"},
    "AVERAGE_1_PENDING": {"AVERAGE_1_COMPLETED", "POSITION_OPEN", "EXIT_ORDER_PENDING", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE"},
    "AVERAGE_1_COMPLETED": {"AVERAGE_2_PENDING", "EXIT_ORDER_PENDING", "CARRY_FORWARD", "COMPLETED", "EXPIRY_EXIT", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE"},
    "AVERAGE_2_PENDING": {"AVERAGE_2_COMPLETED", "AVERAGE_1_COMPLETED", "EXIT_ORDER_PENDING", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE"},
    "AVERAGE_2_COMPLETED": {"EXIT_ORDER_PENDING", "CARRY_FORWARD", "COMPLETED", "STOPPED_OUT", "EXPIRY_EXIT", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE"},
    "EXIT_ORDER_PENDING": {"EXIT_PARTIALLY_FILLED", "COMPLETED", "STOPPED_OUT", "EXPIRY_EXIT", "WAITING_FOR_ENTRY", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE"},
    "EXIT_PARTIALLY_FILLED": {"COMPLETED", "STOPPED_OUT", "EXPIRY_EXIT", "WAITING_FOR_ENTRY", "RECONCILIATION_REQUIRED", "ERROR_SAFE_MODE"},
    "CARRY_FORWARD": {"POSITION_OPEN", "AVERAGE_1_COMPLETED", "AVERAGE_2_COMPLETED", "EXIT_ORDER_PENDING", "RECONCILIATION_REQUIRED"},
    "COMPLETED": {"WAITING_FOR_ENTRY", "RECONCILIATION_REQUIRED"},
    "STOPPED_OUT": {"WAITING_FOR_ENTRY", "RECONCILIATION_REQUIRED"},
    "EXPIRY_EXIT": {"WAITING_FOR_ENTRY", "RECONCILIATION_REQUIRED"},
    "RECONCILIATION_REQUIRED": {"WAITING_FOR_ENTRY", "POSITION_OPEN", "AVERAGE_1_COMPLETED", "AVERAGE_2_COMPLETED", "DISABLED", "ERROR_SAFE_MODE"},
    "ERROR_SAFE_MODE": {"WAITING_FOR_ENTRY", "RECONCILIATION_REQUIRED", "DISABLED"},
}


def floor_to_tick(price: float, tick_size: float = 0.05) -> float:
    """Always round DOWN to the nearest valid exchange tick (e.g. ₹0.05)."""
    ti = tick_size if tick_size > 0 else 0.05
    steps = math.floor((price / ti) + 1e-9)
    return round(max(ti, steps * ti), 2)


def is_within_buy_buffer(ltp: float, trigger_price: float, buffer: float = 5.0) -> bool:
    """
    Reuses the exact website ScannerConfig ±buffer rule:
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
    Compute a marketable BUY LIMIT price capped at the upper boundary of the permitted ±buffer window
    (e.g. ₹395.00, ₹195.00, ₹95.00) so NSE fills immediately at best Ask while NEVER paying above
    the upper buffer boundary.
    """
    upper_bound = trigger_price + max(0.0, float(buffer))
    return floor_to_tick(upper_bound, tick_size)


def validate_transition(current_state: str, next_state: str) -> None:
    """Enforce deterministic state transitions; never allow invalid lifecycle jumps."""
    if current_state == next_state:
        return
    allowed = VALID_TRANSITIONS.get(current_state, set())
    if next_state not in allowed:
        raise ValueError(f"Invalid state transition: {current_state} -> {next_state}")


def validate_base_quantity(base_quantity: int, lot_size: int) -> None:
    """
    Validate that configured BASE QUANTITY is a positive exact multiple of
    the current verified NIFTY exchange lot size. Never silently rounds.
    """
    if not isinstance(base_quantity, int) or base_quantity <= 0:
        raise ValueError("BASE QUANTITY must be a positive integer in exchange units.")
    if lot_size <= 0:
        raise ValueError("Verified exchange lot size must be positive.")
    if base_quantity % lot_size != 0:
        raise ValueError(
            f"Invalid BASE QUANTITY ({base_quantity}): must be an exact multiple of "
            f"NIFTY lot size ({lot_size}). Example valid values: {lot_size}, {lot_size * 2}, {lot_size * 5}."
        )


def calculate_stage_quantities(base_quantity: int) -> dict[str, int]:
    """Return exact order quantities for 1B, 5B, 25B, and total 31B."""
    b = int(base_quantity)
    return {
        "initial": b * MULT_INITIAL,
        "average_1": b * MULT_AVG_1,
        "average_2": b * MULT_AVG_2,
        "total": b * MULT_TOTAL,
    }


def slice_units_for_freeze(
    total_units: int,
    lot_size: int,
    freeze_qty_units: int = 1800,
) -> list[int]:
    """
    Split an order in units into freeze-compliant exchange order slices.
    Every slice is an exact multiple of `lot_size` and <= `freeze_qty_units`.
    """
    units = int(total_units)
    ls = max(1, int(lot_size))
    if units <= 0:
        return []
    if units % ls != 0:
        raise ValueError(f"Order quantity {units} is not a multiple of lot size {ls}.")
    max_per_order = max(ls, (max(ls, int(freeze_qty_units)) // ls) * ls)

    slices: list[int] = []
    rem = units
    while rem > 0:
        chunk = min(rem, max_per_order)
        slices.append(chunk)
        rem -= chunk
    return slices


def compute_weighted_average(
    prev_qty: int,
    prev_cost: float,
    added_qty: int,
    added_price: float,
) -> tuple[int, float, float]:
    """Compute actual weighted average strictly from confirmed filled quantities and prices."""
    new_qty = max(0, int(prev_qty)) + max(0, int(added_qty))
    new_cost = float(prev_cost) + (max(0, int(added_qty)) * float(added_price))
    if new_qty <= 0:
        return (0, 0.0, 0.0)
    return (new_qty, round(new_cost, 6), round(new_cost / new_qty, 4))


def estimate_nse_option_charges(
    buy_value: float,
    sell_value: float,
    *,
    executed_order_count: int = 2,
    brokerage_per_order: float = 20.0,
) -> dict[str, float]:
    """
    Estimate Indian NSE Options statutory & brokerage charges so Net P&L is never
    confused with Gross P&L:
    - Brokerage: ₹20 per executed order (flat)
    - NSE Transaction charges: 0.03503% of total turnover
    - STT: 0.1% on sell value (options)
    - SEBI turnover fees: 0.0001% of total turnover
    - Stamp duty: 0.003% on buy value
    - GST: 18% on (brokerage + exchange txn + SEBI)
    """
    turnover = max(0.0, buy_value) + max(0.0, sell_value)
    brokerage = max(0, executed_order_count) * brokerage_per_order
    exchange_txn = turnover * 0.0003503
    stt = max(0.0, sell_value) * 0.001
    sebi = turnover * 0.000001
    stamp_duty = max(0.0, buy_value) * 0.00003
    gst = (brokerage + exchange_txn + sebi) * 0.18
    total = brokerage + exchange_txn + stt + sebi + stamp_duty + gst
    return {
        "brokerage": round(brokerage, 2),
        "exchange_txn": round(exchange_txn, 2),
        "stt": round(stt, 2),
        "sebi": round(sebi, 2),
        "stamp_duty": round(stamp_duty, 2),
        "gst": round(gst, 2),
        "total_charges": round(total, 2),
    }


def select_second_upcoming_expiry(
    available_expiries: Iterable[date],
    today: Optional[date] = None,
) -> Optional[date]:
    """
    Strictly select the SECOND upcoming valid NIFTY weekly expiry (index 1).
    Never falls back to Expiry 1 if fewer than 2 valid upcoming expiries exist.
    """
    ref_day = today or datetime.now(IST).date()
    upcoming = sorted({d for d in available_expiries if d >= ref_day})
    if len(upcoming) < 2:
        return None
    return upcoming[1]


@dataclass(frozen=True)
class N390800Candidate:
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


def select_simultaneous_390_strike(
    candidates: list[N390800Candidate],
) -> Optional[N390800Candidate]:
    """
    When 2+ strikes touch ₹390 simultaneously, select the strike whose
    opening premium was closest to ₹390 (deterministic tie-breaker by strike).
    """
    if not candidates:
        return None
    return min(
        candidates,
        key=lambda c: (
            abs((c.open_price if (c.open_price is not None and c.open_price > 0) else c.ltp) - INITIAL_ENTRY_PRICE),
            c.strike,
        ),
    )


def to_ist(dt: Optional[datetime] = None) -> datetime:
    now = dt or datetime.now(IST)
    if now.tzinfo is None:
        return now.replace(tzinfo=IST)
    return now.astimezone(IST)


def is_fresh_entry_window(now_ist: datetime, holidays: Optional[set[date]] = None) -> bool:
    """After 09:15:00 IST up to 15:15:00 IST on valid trading weekdays."""
    if now_ist.weekday() >= 5:
        return False
    if holidays and now_ist.date() in holidays:
        return False
    t = now_ist.time()
    return MARKET_OPEN_IST < t <= ENTRY_CUTOFF_IST


def is_market_session(now_ist: datetime, holidays: Optional[set[date]] = None) -> bool:
    if now_ist.weekday() >= 5:
        return False
    if holidays and now_ist.date() in holidays:
        return False
    t = now_ist.time()
    return MARKET_OPEN_IST <= t <= MARKET_CLOSE_IST


def is_scheduled_329_time(now_ist: datetime) -> bool:
    return now_ist.time() >= SCHEDULED_EXIT_IST


def is_expiry_day_exit(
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
    if nearest_expiry is not None and today == nearest_expiry and now_ist.time() >= SCHEDULED_EXIT_IST:
        return True
    if expiry_date is not None and today == expiry_date and now_ist.time() >= SCHEDULED_EXIT_IST:
        return True
    return False
