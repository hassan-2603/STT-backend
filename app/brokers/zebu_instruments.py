import csv
from dataclasses import dataclass
from datetime import date, datetime, timezone
import io
import logging
from typing import Iterable, Optional
import zipfile

import httpx
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.models.db_models import InstrumentRecord

logger = logging.getLogger(__name__)

# Map Zebu/Noren NSE index symbol names to canonical scanner underlying names
NSE_INDEX_MAP: dict[str, str] = {
    "Nifty 50": "NIFTY",
    "NIFTY": "NIFTY",
    "Nifty Bank": "BANKNIFTY",
    "BANKNIFTY": "BANKNIFTY",
    "Nifty Fin Service": "FINNIFTY",
    "FINNIFTY": "FINNIFTY",
    "NIFTY MID SELECT": "MIDCPNIFTY",
    "MIDCPNIFTY": "MIDCPNIFTY",
}

BSE_INDEX_MAP: dict[str, str] = {
    "SENSEX": "SENSEX",
    "BSESEN": "SENSEX",
}

STRIKE_STEPS: dict[str, float] = {
    "NIFTY": 50.0,
    "BANKNIFTY": 100.0,
    "SENSEX": 100.0,
    "FINNIFTY": 50.0,
    "MIDCPNIFTY": 25.0,
}

EXPIRY_DATE_FORMATS = ("%d-%b-%Y", "%d %b %Y", "%d-%B-%Y", "%d %B %Y", "%Y-%m-%d", "%d%b%Y")


@dataclass(frozen=True)
class ParsedInstrument:
    exchange: str
    token: str
    trading_symbol: str
    underlying: str
    expiry_date: Optional[date]
    strike: Optional[float]
    option_type: Optional[str]
    lot_size: int
    tick_size: float


def parse_expiry_date(raw: str) -> Optional[date]:
    cleaned = raw.strip()
    if not cleaned:
        return None
    for fmt in EXPIRY_DATE_FORMATS:
        try:
            return datetime.strptime(cleaned.upper(), fmt).date()
        except ValueError:
            continue
    return None


def _safe_float(raw: str) -> Optional[float]:
    cleaned = raw.strip()
    if not cleaned:
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def _safe_int(raw: str, default: int = 1) -> int:
    cleaned = raw.strip()
    if not cleaned:
        return default
    try:
        return max(1, int(float(cleaned)))
    except ValueError:
        return default


def parse_nse_symbols_csv(csv_text: str) -> list[ParsedInstrument]:
    """Parse NSE_symbols.txt CSV and extract supported index spot instruments."""
    reader = csv.DictReader(io.StringIO(csv_text))
    records: list[ParsedInstrument] = []
    for row in reader:
        instrument = (row.get("Instrument") or "").strip().upper()
        symbol = (row.get("Symbol") or "").strip()
        trading_symbol = (row.get("TradingSymbol") or symbol).strip()
        token = (row.get("Token") or "").strip()
        if not token:
            continue

        canonical = NSE_INDEX_MAP.get(symbol) or NSE_INDEX_MAP.get(trading_symbol)
        if canonical and instrument in ("INDEX", ""):
            records.append(
                ParsedInstrument(
                    exchange=(row.get("Exchange") or "NSE").strip().upper(),
                    token=token,
                    trading_symbol=trading_symbol or symbol,
                    underlying=canonical,
                    expiry_date=None,
                    strike=None,
                    option_type=None,
                    lot_size=_safe_int(row.get("LotSize") or "1", 1),
                    tick_size=_safe_float(row.get("TickSize") or "0.05") or 0.05,
                )
            )
    return records


def parse_nfo_symbols_csv(
    csv_text: str,
    allowed_underlyings: Optional[set[str]] = None,
) -> list[ParsedInstrument]:
    """Parse NFO_symbols.txt CSV and extract OPTIDX / OPTSTK contracts."""
    reader = csv.DictReader(io.StringIO(csv_text))
    records: list[ParsedInstrument] = []
    for row in reader:
        instrument = (row.get("Instrument") or "").strip().upper()
        if instrument not in ("OPTIDX", "OPTSTK"):
            continue

        token = (row.get("Token") or "").strip()
        symbol = (row.get("Symbol") or "").strip().upper()
        trading_symbol = (row.get("TradingSymbol") or "").strip()
        option_type = (row.get("OptionType") or "").strip().upper()
        expiry = parse_expiry_date(row.get("Expiry") or "")
        strike = _safe_float(row.get("StrikePrice") or "")

        if not token or not trading_symbol or option_type not in ("CE", "PE") or expiry is None or strike is None:
            continue
        if allowed_underlyings is not None and symbol not in allowed_underlyings:
            continue

        records.append(
            ParsedInstrument(
                exchange=(row.get("Exchange") or "NFO").strip().upper(),
                token=token,
                trading_symbol=trading_symbol,
                underlying=symbol,
                expiry_date=expiry,
                strike=strike,
                option_type=option_type,
                lot_size=_safe_int(row.get("LotSize") or "1", 1),
                tick_size=_safe_float(row.get("TickSize") or "0.05") or 0.05,
            )
        )
    return records


def extract_zip_text(zip_bytes: bytes) -> str:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for name in zf.namelist():
            if name.lower().endswith(".txt") or name.lower().endswith(".csv"):
                return zf.read(name).decode("utf-8", errors="ignore")
    raise ValueError("No .txt or .csv symbol master found inside archive.")


def resolve_atm_strikes(
    contracts: Iterable[ParsedInstrument | InstrumentRecord],
    *,
    underlying: str,
    spot_price: float,
    expiry_date: Optional[date] = None,
    strike_range: int = 10,
    today: Optional[date] = None,
) -> list[ParsedInstrument | InstrumentRecord]:
    """
    Resolve ATM +/- strike_range CE and PE contracts for an underlying and expiry.
    If expiry_date is omitted, selects the nearest upcoming expiry >= today.
    """
    ref_today = today or date.today()
    target_underlying = underlying.strip().upper()
    filtered = [
        c
        for c in contracts
        if c.underlying.upper() == target_underlying
        and c.option_type in ("CE", "PE")
        and c.expiry_date is not None
        and c.strike is not None
        and c.expiry_date >= ref_today
    ]
    if not filtered:
        return []

    resolved_expiry = expiry_date or min(c.expiry_date for c in filtered if c.expiry_date is not None)
    exp_contracts = [c for c in filtered if c.expiry_date == resolved_expiry]
    if not exp_contracts:
        return []

    unique_strikes = sorted({float(c.strike) for c in exp_contracts if c.strike is not None})
    if not unique_strikes:
        return []

    # Find closest strike to spot (ATM)
    atm_idx = min(range(len(unique_strikes)), key=lambda i: abs(unique_strikes[i] - spot_price))
    low_idx = max(0, atm_idx - strike_range)
    high_idx = min(len(unique_strikes) - 1, atm_idx + strike_range)
    selected_strikes = set(unique_strikes[low_idx : high_idx + 1])

    selected = [c for c in exp_contracts if c.strike is not None and float(c.strike) in selected_strikes]
    selected.sort(key=lambda c: (float(c.strike or 0.0), str(c.option_type)))
    return selected


def to_subscription_tokens(contracts: Iterable[ParsedInstrument | InstrumentRecord]) -> list[str]:
    return [f"{c.exchange}|{c.token}" for c in contracts]


class ZebuInstrumentManager:
    """Downloads, parses, caches, and queries Zebu MYNT NSE/NFO symbol masters."""

    def __init__(
        self,
        settings: Optional[Settings] = None,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.settings = settings or get_settings()
        self._http_client = http_client

    async def is_synced_today(self, db: AsyncSession) -> bool:
        result = await db.execute(select(func.max(InstrumentRecord.updated_at)))
        last_updated = result.scalar_one_or_none()
        if last_updated is None:
            return False
        if last_updated.tzinfo is None:
            last_updated = last_updated.replace(tzinfo=timezone.utc)
        return last_updated.date() == datetime.now(timezone.utc).date()

    async def sync_masters(
        self,
        db: AsyncSession,
        *,
        force: bool = False,
        allowed_underlyings: Optional[set[str]] = None,
    ) -> int:
        if not force and await self.is_synced_today(db):
            logger.info("Instrument master already synced today; skipping download.")
            return 0

        base = self.settings.zebu_symbol_master_base_url.rstrip("/")
        nse_zip = await self._download_bytes(f"{base}/NSE_symbols.txt.zip")
        nfo_zip = await self._download_bytes(f"{base}/NFO_symbols.txt.zip")

        nse_items = parse_nse_symbols_csv(extract_zip_text(nse_zip))
        nfo_items = parse_nfo_symbols_csv(
            extract_zip_text(nfo_zip),
            allowed_underlyings=allowed_underlyings or {"NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY"},
        )
        all_items = nse_items + nfo_items

        existing_result = await db.execute(select(InstrumentRecord))
        existing_by_tsym = {row.trading_symbol: row for row in existing_result.scalars().all()}

        now = datetime.now(timezone.utc)
        upserted = 0
        for item in all_items:
            row = existing_by_tsym.get(item.trading_symbol)
            if row is None:
                row = InstrumentRecord(
                    exchange=item.exchange,
                    token=item.token,
                    trading_symbol=item.trading_symbol,
                    underlying=item.underlying,
                    expiry_date=item.expiry_date,
                    strike=item.strike,
                    option_type=item.option_type,
                    lot_size=item.lot_size,
                    tick_size=item.tick_size,
                    updated_at=now,
                )
                db.add(row)
                existing_by_tsym[item.trading_symbol] = row
            else:
                row.exchange = item.exchange
                row.token = item.token
                row.underlying = item.underlying
                row.expiry_date = item.expiry_date
                row.strike = item.strike
                row.option_type = item.option_type
                row.lot_size = item.lot_size
                row.tick_size = item.tick_size
                row.updated_at = now
            upserted += 1

        await db.commit()
        logger.info("Synced %d Zebu instruments into instruments_cache", upserted)
        return upserted

    async def get_expiries(self, db: AsyncSession, underlying: str, limit: int = 3) -> list[date]:
        today = date.today()
        stmt = (
            select(InstrumentRecord.expiry_date)
            .where(
                InstrumentRecord.underlying == underlying.upper(),
                InstrumentRecord.expiry_date.is_not(None),
                InstrumentRecord.expiry_date >= today,
            )
            .distinct()
            .order_by(InstrumentRecord.expiry_date.asc())
            .limit(limit)
        )
        result = await db.execute(stmt)
        return [d for d in result.scalars().all() if d is not None]

    async def get_index_instrument(self, db: AsyncSession, underlying: str) -> Optional[InstrumentRecord]:
        stmt = (
            select(InstrumentRecord)
            .where(
                InstrumentRecord.underlying == underlying.upper(),
                InstrumentRecord.option_type.is_(None),
            )
            .limit(1)
        )
        result = await db.execute(stmt)
        return result.scalar_one_or_none()

    async def get_option_chain_from_cache(
        self,
        db: AsyncSession,
        *,
        underlying: str,
        spot_price: float,
        expiry_date: Optional[date] = None,
        strike_range: int = 10,
    ) -> list[InstrumentRecord]:
        stmt = select(InstrumentRecord).where(
            InstrumentRecord.underlying == underlying.upper(),
            InstrumentRecord.option_type.in_(("CE", "PE")),
        )
        if expiry_date is not None:
            stmt = stmt.where(InstrumentRecord.expiry_date == expiry_date)
        result = await db.execute(stmt)
        contracts = list(result.scalars().all())
        resolved = resolve_atm_strikes(
            contracts,
            underlying=underlying,
            spot_price=spot_price,
            expiry_date=expiry_date,
            strike_range=strike_range,
        )
        return [c for c in resolved if isinstance(c, InstrumentRecord)]

    async def _download_bytes(self, url: str) -> bytes:
        if self._http_client is not None:
            res = await self._http_client.get(url, timeout=30.0)
        else:
            async with httpx.AsyncClient(timeout=30.0) as client:
                res = await client.get(url, timeout=30.0)
        res.raise_for_status()
        return res.content
