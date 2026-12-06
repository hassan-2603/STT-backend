from dataclasses import dataclass
from datetime import date, datetime, timezone
import math
from typing import Iterable, Optional

from app.brokers.zebu_auth import IST

SQRT_2 = math.sqrt(2.0)
SQRT_2PI = math.sqrt(2.0 * math.pi)
SECONDS_PER_YEAR = 365.0 * 86400.0


@dataclass(frozen=True)
class OptionGreeks:
    iv: Optional[float]
    delta: Optional[float]
    gamma: Optional[float]
    theta: Optional[float]
    vega: Optional[float]


@dataclass(frozen=True)
class PcrMetrics:
    pcr_oi: Optional[float]
    pcr_volume: Optional[float]
    total_ce_oi: int
    total_pe_oi: int
    total_ce_volume: int
    total_pe_volume: int


def norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / SQRT_2PI


def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / SQRT_2))


def time_to_expiry_years(
    expiry_date: date,
    *,
    now: Optional[datetime] = None,
) -> float:
    """Exact time to NSE/BSE expiry (15:30:00 IST on expiry_date) in years."""
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    current_ist = current.astimezone(IST)
    expiry_ist = datetime(
        expiry_date.year,
        expiry_date.month,
        expiry_date.day,
        15,
        30,
        0,
        tzinfo=IST,
    )
    remaining_sec = (expiry_ist - current_ist).total_seconds()
    if remaining_sec <= 0:
        return 0.0
    return remaining_sec / SECONDS_PER_YEAR


def select_option_price(
    ltp: Optional[float],
    bid: Optional[float] = None,
    ask: Optional[float] = None,
    max_spread_ratio: float = 0.25,
) -> Optional[float]:
    """Use mid-price (bid + ask)/2 when tight and valid; otherwise fall back to ltp."""
    if bid is not None and ask is not None and bid > 0 and ask > bid:
        mid = 0.5 * (bid + ask)
        if mid > 0 and ((ask - bid) / mid) <= max_spread_ratio:
            return mid
    return ltp if (ltp is not None and ltp > 0) else None


def black76_price(
    forward: float,
    strike: float,
    t: float,
    sigma: float,
    option_type: str,
    r: float = 0.0,
) -> float:
    if t <= 0 or sigma <= 0 or forward <= 0 or strike <= 0:
        intrinsic = max(0.0, forward - strike) if option_type == "CE" else max(0.0, strike - forward)
        return intrinsic
    sqrt_t = math.sqrt(t)
    vol_sqrt_t = sigma * sqrt_t
    d1 = (math.log(forward / strike) + 0.5 * sigma * sigma * t) / vol_sqrt_t
    d2 = d1 - vol_sqrt_t
    disc = math.exp(-r * t)
    if option_type == "CE":
        return disc * (forward * norm_cdf(d1) - strike * norm_cdf(d2))
    return disc * (strike * norm_cdf(-d2) - forward * norm_cdf(-d1))


def solve_implied_volatility(
    market_price: float,
    forward: float,
    strike: float,
    t: float,
    option_type: str,
    *,
    r: float = 0.0,
    tol: float = 1e-5,
    max_iter: int = 50,
) -> Optional[float]:
    """Hybrid Newton-Raphson + bisection Black-76 IV solver."""
    if market_price <= 0 or forward <= 0 or strike <= 0 or t <= 0:
        return None
    opt = option_type.upper()
    if opt not in ("CE", "PE"):
        return None

    disc = math.exp(-r * t)
    intrinsic = disc * (max(0.0, forward - strike) if opt == "CE" else max(0.0, strike - forward))
    if market_price <= intrinsic + 1e-8:
        return None

    low, high = 0.001, 5.0
    if black76_price(forward, strike, t, high, opt, r) < market_price:
        return None

    sigma = 0.25
    sqrt_t = math.sqrt(t)
    for _ in range(max_iter):
        price = black76_price(forward, strike, t, sigma, opt, r)
        diff = price - market_price
        if abs(diff) < tol:
            return sigma

        if diff > 0:
            high = sigma
        else:
            low = sigma

        vol_sqrt_t = sigma * sqrt_t
        d1 = (math.log(forward / strike) + 0.5 * sigma * sigma * t) / vol_sqrt_t
        vega = disc * forward * norm_pdf(d1) * sqrt_t
        if vega > 1e-8:
            newton_next = sigma - diff / vega
            if low < newton_next < high:
                sigma = newton_next
                continue
        sigma = 0.5 * (low + high)

    return 0.5 * (low + high)


def compute_black76_greeks(
    *,
    spot: float,
    strike: float,
    expiry_date: date,
    option_type: str,
    ltp: Optional[float],
    bid: Optional[float] = None,
    ask: Optional[float] = None,
    r: float = 0.0,
    now: Optional[datetime] = None,
) -> OptionGreeks:
    """Compute Black-76 IV, Delta, Gamma, Theta (per day), and Vega (per 1% IV)."""
    opt = option_type.upper()
    price = select_option_price(ltp, bid, ask)
    t = time_to_expiry_years(expiry_date, now=now)
    if price is None or spot <= 0 or strike <= 0 or t <= 0 or opt not in ("CE", "PE"):
        return OptionGreeks(iv=None, delta=None, gamma=None, theta=None, vega=None)

    iv = solve_implied_volatility(price, spot, strike, t, opt, r=r)
    if iv is None or iv <= 0:
        return OptionGreeks(iv=None, delta=None, gamma=None, theta=None, vega=None)

    sqrt_t = math.sqrt(t)
    vol_sqrt_t = iv * sqrt_t
    d1 = (math.log(spot / strike) + 0.5 * iv * iv * t) / vol_sqrt_t
    d2 = d1 - vol_sqrt_t
    disc = math.exp(-r * t)
    pdf_d1 = norm_pdf(d1)

    if opt == "CE":
        delta = disc * norm_cdf(d1)
        theta_annual = -(disc * spot * pdf_d1 * iv) / (2.0 * sqrt_t) + r * disc * (
            spot * norm_cdf(d1) - strike * norm_cdf(d2)
        )
    else:
        delta = -disc * norm_cdf(-d1)
        theta_annual = -(disc * spot * pdf_d1 * iv) / (2.0 * sqrt_t) + r * disc * (
            strike * norm_cdf(-d2) - spot * norm_cdf(-d1)
        )

    gamma = (disc * pdf_d1) / (spot * vol_sqrt_t)
    vega_per_pct = (disc * spot * pdf_d1 * sqrt_t) / 100.0
    theta_per_day = theta_annual / 365.0

    return OptionGreeks(
        iv=round(iv * 100.0, 2),
        delta=round(delta, 4),
        gamma=round(gamma, 6),
        theta=round(theta_per_day, 4),
        vega=round(vega_per_pct, 4),
    )


def compute_pcr(
    option_quotes: Iterable[tuple[str, Optional[int], Optional[int]]],
) -> PcrMetrics:
    """
    Compute live PCR from iterable of (option_type, open_interest, volume).
    """
    ce_oi = 0
    pe_oi = 0
    ce_vol = 0
    pe_vol = 0
    for opt_type, oi, vol in option_quotes:
        side = opt_type.upper()
        if side == "CE":
            ce_oi += max(0, oi or 0)
            ce_vol += max(0, vol or 0)
        elif side == "PE":
            pe_oi += max(0, oi or 0)
            pe_vol += max(0, vol or 0)

    pcr_oi = round(pe_oi / ce_oi, 4) if ce_oi > 0 else None
    pcr_volume = round(pe_vol / ce_vol, 4) if ce_vol > 0 else None
    return PcrMetrics(
        pcr_oi=pcr_oi,
        pcr_volume=pcr_volume,
        total_ce_oi=ce_oi,
        total_pe_oi=pe_oi,
        total_ce_volume=ce_vol,
        total_pe_volume=pe_vol,
    )
