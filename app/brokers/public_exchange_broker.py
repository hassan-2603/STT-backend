import asyncio
from collections import deque
from datetime import date, datetime, time as dt_time, timezone
import logging
from typing import Any, Callable, Coroutine, Optional

import httpx

try:
    from curl_cffi.requests import AsyncSession as CurlAsyncSession
except ImportError:  # pragma: no cover
    CurlAsyncSession = None  # type: ignore[assignment,misc]

from app.brokers.base import BrokerAdapter
from app.brokers.zebu_auth import IST
from app.brokers.zebu_instruments import STRIKE_STEPS, parse_expiry_date
from app.brokers.zebu_ws import NormalizedQuote, QuoteStateCache
from app.core.config import Settings, get_settings
from app.core.exceptions import ExecutionDisabledError
from app.models.db_models import InstrumentRecord
from app.models.schemas import ChartPoint, IndexName
from app.websocket.manager import ConnectionManager, ws_manager

logger = logging.getLogger(__name__)

NSE_HOME_URL = "https://www.nseindia.in"
NSE_OPTION_CHAIN_PAGE = "https://www.nseindia.in/option-chain"
NSE_OPTION_CHAIN_API = "https://www.nseindia.in/api/option-chain-indices"
NSE_CONTRACT_INFO_API = "https://www.nseindia.in/api/option-chain-contract-info"
NSE_OPTION_CHAIN_V3_API = "https://www.nseindia.in/api/option-chain-v3"
NSE_CHART_API = "https://www.nseindia.in/api/chart-databyindex"
NSE_ALL_INDICES_API = "https://www.nseindia.in/api/allIndices"
BSE_OPTION_CHAIN_API = "https://api.bseindia.com/BseIndiaAPI/api/DerivOptionChain_IV/w"
BSE_EXPIRY_API = "https://api.bseindia.com/BseIndiaAPI/api/ddlExpiry_IV/w"
BSE_SENSEX_API = "https://api.bseindia.com/BseIndiaAPI/api/Sensex/getSensexData"

NSE_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": NSE_OPTION_CHAIN_PAGE,
}

BSE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.bseindia.com/",
    "Origin": "https://www.bseindia.com",
}

DEFAULT_LOT_SIZES: dict[str, int] = {
    "NIFTY": 65,
    "BANKNIFTY": 30,
    "SENSEX": 20,
}

MAX_CHART_POINTS = 500


def _parse_num(val: Any) -> Optional[float]:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val)
    cleaned = str(val).replace(",", "").strip()
    if not cleaned or cleaned in ("-", "--", "NA", "N/A"):
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def _parse_int(val: Any) -> Optional[int]:
    num = _parse_num(val)
    return int(round(num)) if num is not None else None


def _is_indian_market_hours(now_ist: Optional[datetime] = None) -> bool:
    dt = now_ist or datetime.now(IST)
    if dt.weekday() >= 5:
        return False
    return dt_time(9, 0) <= dt.time() <= dt_time(15, 40)


def _compute_atm_window(spot: float, strikes: list[float], step: float, strike_range: int) -> set[float]:
    if not strikes:
        return set()
    sorted_strikes = sorted(set(strikes))
    atm = round(spot / step) * step
    atm_idx = min(range(len(sorted_strikes)), key=lambda i: abs(sorted_strikes[i] - atm))
    lo = max(0, atm_idx - strike_range)
    hi = min(len(sorted_strikes) - 1, atm_idx + strike_range)
    return set(sorted_strikes[lo : hi + 1])


class PublicExchangeAdapter(BrokerAdapter):
    """
    Zero-login, strictly read-only market data adapter that polls public
    NSE India (NIFTY, BANKNIFTY) and BSE India (SENSEX) option chain APIs
    and feeds normalized quotes into QuoteStateCache + /ws/stream.
    """

    def __init__(
        self,
        quote_cache: QuoteStateCache,
        *,
        settings: Optional[Settings] = None,
        broadcaster: Optional[ConnectionManager] = None,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.quote_cache = quote_cache
        self.settings = settings or get_settings()
        self.broadcaster = broadcaster or ws_manager
        self._external_http_client = http_client
        self._nse_client: Any = None
        self._bse_client: Optional[httpx.AsyncClient] = None
        self._nse_cookies_ready = False
        self._nse_warmup_lock = asyncio.Lock()
        self._nse_raw_expiries: dict[str, list[str]] = {}
        self._bse_raw_expiries: list[str] = []
        self._nse_identifiers: dict[str, str] = {}
        self._candles_5m: dict[str, list[ChartPoint]] = {}
        self._nse_chart_cache: dict[str, tuple[float, list[ChartPoint]]] = {}
        self._nse_chart_failed_at: dict[str, float] = {}
        self._nse_chart_inflight: dict[str, asyncio.Task[list[ChartPoint]]] = {}
        self._index_prev_close: dict[str, float] = {}
        self._prev_close_loaded = False
        self._active_expiry_index: int = 0
        self._poll_cycle_counter: int = 0

        self._running = False
        self._poll_task: Optional[asyncio.Task[None]] = None
        self._last_poll_at: Optional[datetime] = None

        self._expiries_by_index: dict[IndexName, list[date]] = {
            "NIFTY": [],
            "BANKNIFTY": [],
            "SENSEX": [],
        }
        self._contracts: dict[str, InstrumentRecord] = {}
        self._intraday_series: dict[str, deque[ChartPoint]] = {}

        # Register canonical index tokens in QuoteStateCache
        self.quote_cache.register_index_token("NIFTY", "NSE", "NIFTY")
        self.quote_cache.register_index_token("BANKNIFTY", "NSE", "BANKNIFTY")
        self.quote_cache.register_index_token("SENSEX", "BSE", "SENSEX")

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def last_poll_at(self) -> Optional[datetime]:
        return self._last_poll_at

    def set_active_expiry_index(self, expiry_index: int) -> None:
        self._active_expiry_index = max(0, min(2, int(expiry_index)))

    def get_cached_expiries(self) -> dict[IndexName, list[date]]:
        return {k: list(v) for k, v in self._expiries_by_index.items()}

    def get_cached_contracts(self) -> list[InstrumentRecord]:
        return list(self._contracts.values())

    def get_index_token(self, index: IndexName) -> tuple[str, str]:
        if index == "SENSEX":
            return ("BSE", "SENSEX")
        return ("NSE", index)

    def get_chart_history(self, instrument_token: str) -> list[ChartPoint]:
        key = instrument_token.strip().upper()
        candles = list(self._candles_5m.get(key, []))
        if candles:
            return candles
        return list(self._intraday_series.get(key, []))

    @staticmethod
    def _bucket_5m(ts: datetime) -> datetime:
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        ts_ist = ts.astimezone(IST)
        bucket_ist = ts_ist.replace(minute=(ts_ist.minute // 5) * 5, second=0, microsecond=0)
        return bucket_ist.astimezone(timezone.utc)

    @classmethod
    def aggregate_ticks_to_5m_candles(
        cls,
        ticks: list[tuple[datetime, float]],
    ) -> list[ChartPoint]:
        """Aggregate (timestamp, price) ticks into ascending 5-minute OHLC ChartPoints."""
        buckets: dict[datetime, dict[str, float]] = {}
        for ts, price in sorted(ticks, key=lambda x: x[0]):
            b = cls._bucket_5m(ts)
            bar = buckets.get(b)
            if bar is None:
                buckets[b] = {"o": price, "h": price, "l": price, "c": price}
            else:
                bar["h"] = max(bar["h"], price)
                bar["l"] = min(bar["l"], price)
                bar["c"] = price
        return [
            ChartPoint(
                ts=b,
                ltp=bar["c"],
                open=bar["o"],
                high=bar["h"],
                low=bar["l"],
                close=bar["c"],
            )
            for b, bar in sorted(buckets.items(), key=lambda x: x[0])
        ]

    async def _fetch_nse_chart_once(self, key: str, identifier: str) -> list[ChartPoint]:
        now_mono = asyncio.get_running_loop().time()
        try:
            client = await self._get_nse_client()
            if not self._nse_cookies_ready:
                await self._bootstrap_nse_cookies(client)
            url = f"{NSE_CHART_API}?index={identifier}"
            status, data = await asyncio.wait_for(
                self._request_nse_json(client, url),
                timeout=4.0,
            )
            if status in (401, 403):
                await asyncio.wait_for(self._bootstrap_nse_cookies(client, force=True), timeout=4.0)
                status, data = await asyncio.wait_for(
                    self._request_nse_json(client, url),
                    timeout=4.0,
                )
            raw_pts = data.get("grapthData") if isinstance(data, dict) else None
            if status == 200 and isinstance(raw_pts, list) and raw_pts:
                ticks: list[tuple[datetime, float]] = []
                for pt in raw_pts:
                    if not isinstance(pt, list) or len(pt) < 2:
                        continue
                    ms = _parse_num(pt[0])
                    px = _parse_num(pt[1])
                    if ms is None or px is None or px <= 0:
                        continue
                    # NSE chart-databyindex encodes IST wall-clock time as UTC epoch ms
                    ts_utc = datetime.fromtimestamp((ms / 1000.0) - 19800.0, tz=timezone.utc)
                    ticks.append((ts_utc, px))
                nse_candles = self.aggregate_ticks_to_5m_candles(ticks)
                if nse_candles:
                    self._nse_chart_cache[key] = (asyncio.get_running_loop().time(), list(nse_candles))
                    self._nse_chart_failed_at.pop(key, None)
                    return nse_candles
            self._nse_chart_failed_at[key] = now_mono
        except Exception as exc:
            self._nse_chart_failed_at[key] = now_mono
            logger.debug("NSE chart-databyindex fetch failed for %s: %s", key, exc)
        finally:
            self._nse_chart_inflight.pop(key, None)
        return []

    def _ensure_nse_chart_task(self, key: str, identifier: str) -> asyncio.Task[list[ChartPoint]]:
        existing = self._nse_chart_inflight.get(key)
        if existing is not None and not existing.done():
            return existing
        task = asyncio.create_task(
            self._fetch_nse_chart_once(key, identifier),
            name=f"nse-chart-{key}",
        )
        self._nse_chart_inflight[key] = task
        return task

    @staticmethod
    def _merge_local_candle(
        nse_candles: list[ChartPoint],
        local_candles: list[ChartPoint],
    ) -> list[ChartPoint]:
        if not local_candles:
            return nse_candles
        merged = list(nse_candles)
        last_local = local_candles[-1]
        if last_local.ts == merged[-1].ts:
            prev = merged[-1]
            merged[-1] = ChartPoint(
                ts=prev.ts,
                ltp=last_local.ltp,
                open=prev.open,
                high=max(prev.high or prev.ltp, last_local.high or last_local.ltp),
                low=min(prev.low or prev.ltp, last_local.low or last_local.ltp),
                close=last_local.ltp,
            )
        elif last_local.ts > merged[-1].ts:
            merged.append(last_local)
        return merged

    async def fetch_public_chart_5m(self, instrument_token: str) -> list[ChartPoint]:
        """
        Return real 5-minute OHLC candlesticks for an option or index token.
        Uses stale-while-revalidate caching and a tight wait budget so chart
        loads never stall waiting on slow NSE chart-databyindex responses.
        """
        key = instrument_token.strip().upper()
        local_candles = list(self._candles_5m.get(key, []))
        identifier = self._nse_identifiers.get(key)

        if identifier and self._external_http_client is None:
            now_mono = asyncio.get_running_loop().time()
            cached_entry = self._nse_chart_cache.get(key)
            if cached_entry is not None:
                cached_at, cached_candles = cached_entry
                if (now_mono - cached_at) >= 60.0:
                    # Stale-while-revalidate: return cached bars immediately and refresh in background
                    self._ensure_nse_chart_task(key, identifier)
                return self._merge_local_candle(cached_candles, local_candles)

            last_fail = self._nse_chart_failed_at.get(key)
            if last_fail is None or (now_mono - last_fail) >= 30.0:
                task = self._ensure_nse_chart_task(key, identifier)
                # Wait briefly for a fast NSE response; if slow, return local candles right away
                # while the background task finishes populating the cache.
                try:
                    nse_candles = await asyncio.wait_for(asyncio.shield(task), timeout=2.0)
                    if nse_candles:
                        return self._merge_local_candle(nse_candles, local_candles)
                except asyncio.TimeoutError:
                    pass

        return local_candles or self.get_chart_history(key)

    async def start_polling(self) -> None:
        if self._running:
            return
        self._running = True
        self._poll_task = asyncio.create_task(self._poll_loop(), name="public-exchange-poller")
        logger.info("Started PublicExchangeAdapter polling (NSE + BSE)")

    async def stop_polling(self) -> None:
        self._running = False
        if self._poll_task is not None:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
            self._poll_task = None
        await self._close_clients()
        logger.info("Stopped PublicExchangeAdapter polling")

    async def _close_clients(self) -> None:
        if self._nse_client is not None:
            if hasattr(self._nse_client, "close"):
                await self._nse_client.close()
            elif hasattr(self._nse_client, "aclose"):
                await self._nse_client.aclose()
            self._nse_client = None
            self._nse_cookies_ready = False
        if self._bse_client is not None:
            if hasattr(self._bse_client, "close"):
                await self._bse_client.close()
            elif hasattr(self._bse_client, "aclose"):
                await self._bse_client.aclose()
            self._bse_client = None

    async def _get_nse_client(self) -> Any:
        if self._external_http_client is not None:
            return self._external_http_client
        if self._nse_client is None:
            if CurlAsyncSession is not None:
                self._nse_client = CurlAsyncSession(
                    impersonate="chrome124",
                    headers=NSE_HEADERS,
                    timeout=15.0,
                )
            else:
                self._nse_client = httpx.AsyncClient(
                    headers={
                        "User-Agent": BSE_HEADERS["User-Agent"],
                        **NSE_HEADERS,
                    },
                    follow_redirects=True,
                    timeout=12.0,
                )
        return self._nse_client

    async def _get_bse_client(self) -> Any:
        if self._external_http_client is not None:
            return self._external_http_client
        if self._bse_client is None:
            if CurlAsyncSession is not None:
                self._bse_client = CurlAsyncSession(
                    impersonate="chrome124",
                    headers={
                        "Accept": "application/json, text/plain, */*",
                        "Accept-Language": "en-US,en;q=0.9",
                        "Referer": "https://www.bseindia.com/",
                        "Origin": "https://www.bseindia.com",
                    },
                    timeout=15.0,
                )
            else:
                self._bse_client = httpx.AsyncClient(
                    headers=BSE_HEADERS,
                    follow_redirects=True,
                    timeout=12.0,
                )
        return self._bse_client

    async def _bootstrap_nse_cookies(self, client: Any, *, force: bool = False) -> None:
        async with self._nse_warmup_lock:
            if self._nse_cookies_ready and not force:
                return
            try:
                await client.get(f"{NSE_HOME_URL}/", timeout=12.0)
                await client.get(NSE_OPTION_CHAIN_PAGE, timeout=12.0)
                await asyncio.sleep(0.3)
                self._nse_cookies_ready = True
            except Exception as exc:
                logger.warning("NSE cookie bootstrap warning: %s", exc)

    async def _request_nse_json(self, client: Any, url: str) -> tuple[int, dict[str, Any]]:
        res = await client.get(url, headers=NSE_HEADERS, timeout=12.0)
        status = int(res.status_code)
        if status != 200:
            return (status, {})
        try:
            data = res.json()
            return (status, dict(data) if isinstance(data, dict) else {})
        except Exception:
            return (status, {})

    async def _resolve_nse_expiries(self, client: Any, symbol: IndexName) -> list[str]:
        cached = self._nse_raw_expiries.get(symbol)
        if cached:
            return cached
        ci_url = f"{NSE_CONTRACT_INFO_API}?symbol={symbol}"
        status, data = await self._request_nse_json(client, ci_url)
        if status == 200 and isinstance(data.get("expiryDates"), list) and data["expiryDates"]:
            exps = [str(e) for e in data["expiryDates"][:3]]
            self._nse_raw_expiries[symbol] = exps
            return exps
        return []

    async def fetch_nse_option_chain(
        self,
        symbol: IndexName,
        *,
        strike_range: Optional[int] = None,
        expiry_index: Optional[int] = None,
    ) -> list[NormalizedQuote]:
        client = await self._get_nse_client()
        if not self._nse_cookies_ready and self._external_http_client is None:
            await self._bootstrap_nse_cookies(client)

        exp_idx = self._active_expiry_index if expiry_index is None else max(0, min(2, expiry_index))
        primary_url = f"{NSE_OPTION_CHAIN_API}?symbol={symbol}"
        payload: dict[str, Any] = {}

        try:
            # If we already discovered v3 expiries for this symbol, hit v3 directly for the selected expiry
            raw_expiries = self._nse_raw_expiries.get(symbol)
            if raw_expiries and self._external_http_client is None:
                target_exp = raw_expiries[min(exp_idx, len(raw_expiries) - 1)]
                v3_url = f"{NSE_OPTION_CHAIN_V3_API}?type=Indices&symbol={symbol}&expiry={target_exp}"
                status, payload = await self._request_nse_json(client, v3_url)
                if status in (401, 403) or not payload.get("records"):
                    await self._bootstrap_nse_cookies(client, force=True)
                    status, payload = await self._request_nse_json(client, v3_url)
            else:
                status, payload = await self._request_nse_json(client, primary_url)
                if status in (401, 403) and self._external_http_client is None:
                    logger.info(
                        "NSE primary returned status=%d for %s; warming cookies and retrying",
                        status,
                        symbol,
                    )
                    await self._bootstrap_nse_cookies(client, force=True)
                    status, payload = await self._request_nse_json(client, primary_url)

                if status in (401, 403, 404) or not payload.get("records"):
                    raw_expiries = await self._resolve_nse_expiries(client, symbol)
                    target_exp = (
                        raw_expiries[min(exp_idx, len(raw_expiries) - 1)]
                        if raw_expiries
                        else ""
                    )
                    v3_url = (
                        f"{NSE_OPTION_CHAIN_V3_API}?type=Indices&symbol={symbol}&expiry={target_exp}"
                        if target_exp
                        else f"{NSE_OPTION_CHAIN_V3_API}?type=Indices&symbol={symbol}"
                    )
                    v3_status, v3_payload = await self._request_nse_json(client, v3_url)
                    if v3_status == 200 and v3_payload.get("records"):
                        payload = v3_payload
                        if raw_expiries:
                            payload["records"]["expiryDates"] = raw_expiries
        except Exception as exc:
            logger.warning("NSE option chain fetch failed for %s: %s", symbol, exc)
            return []

        if not payload.get("records"):
            return []

        if self._nse_raw_expiries.get(symbol):
            payload["records"]["expiryDates"] = self._nse_raw_expiries[symbol]

        return self.ingest_nse_payload(
            symbol,
            payload,
            strike_range=strike_range or self.settings.scanner_strike_range,
        )

    def ingest_nse_payload(
        self,
        symbol: IndexName,
        payload: dict[str, Any],
        *,
        strike_range: int = 15,
    ) -> list[NormalizedQuote]:
        records = payload.get("records")
        if not isinstance(records, dict):
            return []

        spot = _parse_num(records.get("underlyingValue"))
        if spot is None or spot <= 0:
            return []

        raw_expiries = records.get("expiryDates") or []
        parsed_expiries: list[date] = []
        for raw_exp in raw_expiries:
            dt = parse_expiry_date(str(raw_exp))
            if dt is not None:
                parsed_expiries.append(dt)
        parsed_expiries = sorted(set(parsed_expiries))[:3]
        if parsed_expiries:
            self._expiries_by_index[symbol] = parsed_expiries

        nearest_expiry = parsed_expiries[0] if parsed_expiries else None
        updated_quotes: list[NormalizedQuote] = []

        # Push underlying spot quote
        self.quote_cache.register_index_token(symbol, "NSE", symbol)
        existing_spot = self.quote_cache.get("NSE", symbol)
        prev_close = self._index_prev_close.get(symbol) or (
            existing_spot.prev_close if existing_spot else None
        )
        if prev_close is None:
            prev_close = spot
            self._index_prev_close[symbol] = spot
        spot_pkt: dict[str, Any] = {
            "t": "tk",
            "e": "NSE",
            "tk": symbol,
            "ts": symbol,
            "lp": str(spot),
            "c": str(prev_close),
        }
        spot_q = self.quote_cache.apply_packet(spot_pkt, recompute_pcr=False)
        if spot_q is not None:
            self._record_chart_point(spot_q.key, spot)
            updated_quotes.append(spot_q)

        raw_rows = records.get("data") or []
        if not isinstance(raw_rows, list) or nearest_expiry is None:
            return updated_quotes

        # Collect strikes across the fetched rows (supports Expiry 1, 2, or 3)
        target_expiries = set(parsed_expiries[:3])
        strikes_in_payload: list[float] = []
        for row in raw_rows:
            if not isinstance(row, dict):
                continue
            row_exp = parse_expiry_date(str(row.get("expiryDate") or row.get("expiryDates") or ""))
            strike = _parse_num(row.get("strikePrice"))
            if row_exp in target_expiries and strike is not None:
                strikes_in_payload.append(strike)

        step = STRIKE_STEPS.get(symbol, 50.0)
        allowed_strikes = _compute_atm_window(spot, strikes_in_payload, step, strike_range)
        lot_size = DEFAULT_LOT_SIZES.get(symbol, 50)

        for row in raw_rows:
            if not isinstance(row, dict):
                continue
            row_exp = parse_expiry_date(str(row.get("expiryDate") or row.get("expiryDates") or ""))
            strike = _parse_num(row.get("strikePrice"))
            if row_exp is None or row_exp not in target_expiries or strike is None:
                continue
            if allowed_strikes and strike not in allowed_strikes:
                continue

            for side in ("CE", "PE"):
                leg = row.get(side)
                if not isinstance(leg, dict):
                    continue
                ltp = _parse_num(leg.get("lastPrice"))
                if ltp is None:
                    continue

                token = f"{symbol}_{row_exp.isoformat()}_{int(round(strike))}_{side}"
                tsym = f"{symbol} {int(round(strike))} {side}"
                raw_ident = leg.get("identifier")
                if raw_ident:
                    self._nse_identifiers[f"NFO|{token}"] = str(raw_ident)
                change = _parse_num(leg.get("change"))
                pchange = _parse_num(leg.get("pChange") if leg.get("pChange") is not None else leg.get("PChange"))
                oi = _parse_int(leg.get("openInterest"))
                oi_chg = _parse_int(leg.get("changeinOpenInterest"))
                vol = _parse_int(leg.get("totalTradedVolume"))
                bid = _parse_num(leg.get("bidprice") if leg.get("bidprice") is not None else leg.get("buyPrice1"))
                ask = _parse_num(leg.get("askPrice") if leg.get("askPrice") is not None else leg.get("sellPrice1"))
                bid_qty = _parse_int(leg.get("bidQty") if leg.get("bidQty") is not None else leg.get("buyQuantity1"))
                ask_qty = _parse_int(leg.get("askQty") if leg.get("askQty") is not None else leg.get("sellQuantity1"))
                nse_iv = _parse_num(leg.get("impliedVolatility"))

                prev_px = round(ltp - change, 4) if change is not None else None
                prev_oi = max(0, oi - oi_chg) if (oi is not None and oi_chg is not None) else None

                self.quote_cache.register_contract_meta(
                    exchange="NFO",
                    token=token,
                    underlying=symbol,
                    expiry_date=row_exp,
                    strike=strike,
                    option_type=side,
                )
                self._contracts[f"NFO|{token}"] = InstrumentRecord(
                    exchange="NFO",
                    token=token,
                    trading_symbol=tsym,
                    underlying=symbol,
                    expiry_date=row_exp,
                    strike=strike,
                    option_type=side,
                    lot_size=lot_size,
                    tick_size=0.05,
                )

                pkt: dict[str, Any] = {
                    "t": "tk",
                    "e": "NFO",
                    "tk": token,
                    "ts": tsym,
                    "lp": str(ltp),
                }
                if prev_px is not None:
                    pkt["c"] = str(prev_px)
                if pchange is not None:
                    pkt["pc"] = str(pchange)
                if oi is not None:
                    pkt["oi"] = str(oi)
                if prev_oi is not None:
                    pkt["poi"] = str(prev_oi)
                if vol is not None:
                    pkt["v"] = str(vol)
                if bid is not None:
                    pkt["bp1"] = str(bid)
                if ask is not None:
                    pkt["sp1"] = str(ask)
                if bid_qty is not None:
                    pkt["bq1"] = str(bid_qty)
                if ask_qty is not None:
                    pkt["sq1"] = str(ask_qty)

                near_atm = abs(strike - spot) <= step * 10
                quote = self.quote_cache.apply_packet(
                    pkt,
                    recompute_pcr=False,
                    compute_greeks=near_atm,
                )
                if quote is not None:
                    if quote.iv is None and nse_iv is not None and nse_iv > 0:
                        quote.iv = round(nse_iv, 2)
                    self._record_chart_point(quote.key, ltp)
                    updated_quotes.append(quote)

        self.quote_cache.refresh_pcr_for_underlying(symbol)
        return updated_quotes

    async def _resolve_bse_expiries(self, client: Any) -> list[str]:
        if self._bse_raw_expiries:
            return self._bse_raw_expiries
        try:
            res = await client.get(
                BSE_EXPIRY_API,
                params={"ProductType": "IO", "scrip_cd": "1"},
                headers=BSE_HEADERS,
                timeout=12.0,
            )
            if int(res.status_code) == 200:
                data = res.json()
                raw_list = data.get("Table1") or data.get("Table") or []
                exps: list[str] = []
                if isinstance(raw_list, list):
                    for item in raw_list:
                        if isinstance(item, str):
                            val = item.strip()
                        elif isinstance(item, dict):
                            val = str(
                                item.get("ExpiryDate")
                                or item.get("EXPIRY_DATE")
                                or next(iter(item.values()), "")
                            ).strip()
                        else:
                            val = ""
                        if val and parse_expiry_date(val) is not None:
                            exps.append(val)
                if exps:
                    self._bse_raw_expiries = exps[:3]
                    return self._bse_raw_expiries
        except Exception as exc:
            logger.warning("BSE ddlExpiry_IV fetch failed: %s", exc)
        return []

    async def fetch_bse_sensex_option_chain(
        self,
        *,
        strike_range: Optional[int] = None,
        expiry_index: Optional[int] = None,
    ) -> list[NormalizedQuote]:
        client = await self._get_bse_client()
        raw_expiries = (
            await self._resolve_bse_expiries(client)
            if self._external_http_client is None
            else []
        )
        exp_idx = self._active_expiry_index if expiry_index is None else max(0, min(2, expiry_index))
        target_exp = raw_expiries[min(exp_idx, len(raw_expiries) - 1)] if raw_expiries else ""
        params = {
            "Expiry": target_exp,
            "ProductType": "IO",
            "scrip_cd": "1",
            "strprice": "0",
        }
        try:
            res = await client.get(BSE_OPTION_CHAIN_API, params=params, headers=BSE_HEADERS, timeout=12.0)
            res.raise_for_status()
            payload = dict(res.json())
        except Exception as exc:
            logger.warning("BSE SENSEX option chain fetch failed: %s", exc)
            return []

        if raw_expiries:
            if not payload.get("Expiry"):
                payload["Expiry"] = target_exp
            payload["_all_expiries"] = raw_expiries

        return self.ingest_bse_sensex_payload(
            payload,
            strike_range=strike_range if strike_range is not None else 8,
        )

    def ingest_bse_sensex_payload(
        self,
        payload: dict[str, Any],
        *,
        strike_range: int = 8,
    ) -> list[NormalizedQuote]:
        rows = payload.get("Table") or payload.get("data") or []
        if not isinstance(rows, list) or not rows:
            return []

        first_row = rows[0] if isinstance(rows[0], dict) else {}
        spot = (
            _parse_num(payload.get("UlaValue"))
            or _parse_num(payload.get("UnderlyingValue"))
            or _parse_num(first_row.get("UlaValue"))
            or _parse_num(first_row.get("UnderlyingValue"))
        )
        if spot is None or spot <= 0:
            return []

        expiry_dt = (
            parse_expiry_date(str(payload.get("Expiry") or ""))
            or parse_expiry_date(str(first_row.get("Expiry_Date") or ""))
            or parse_expiry_date(str(first_row.get("End_TimeStamp") or ""))
            or date.today()
        )
        parsed_bse_exps = [
            d
            for raw_e in (payload.get("_all_expiries") or [])
            for d in (parse_expiry_date(str(raw_e)),)
            if d is not None
        ]
        self._expiries_by_index["SENSEX"] = parsed_bse_exps or [expiry_dt]

        updated_quotes: list[NormalizedQuote] = []
        self.quote_cache.register_index_token("SENSEX", "BSE", "SENSEX")
        existing_sensex = self.quote_cache.get("BSE", "SENSEX")
        sensex_prev = self._index_prev_close.get("SENSEX") or (
            existing_sensex.prev_close if existing_sensex else None
        )
        if sensex_prev is None:
            sensex_prev = spot
            self._index_prev_close["SENSEX"] = spot
        spot_q = self.quote_cache.apply_packet(
            {
                "t": "tk",
                "e": "BSE",
                "tk": "SENSEX",
                "ts": "SENSEX",
                "lp": str(spot),
                "c": str(sensex_prev),
            },
            recompute_pcr=False,
        )
        if spot_q is not None:
            self._record_chart_point(spot_q.key, spot)
            updated_quotes.append(spot_q)

        all_strikes = [
            s
            for r in rows
            if isinstance(r, dict)
            for s in (_parse_num(r.get("Strike_Price")),)
            if s is not None
        ]
        step = STRIKE_STEPS["SENSEX"]
        allowed_strikes = _compute_atm_window(spot, all_strikes, step, strike_range)
        lot_size = DEFAULT_LOT_SIZES["SENSEX"]

        for row in rows:
            if not isinstance(row, dict):
                continue
            strike = _parse_num(row.get("Strike_Price"))
            if strike is None or (allowed_strikes and strike not in allowed_strikes):
                continue

            legs = (
                (
                    "CE",
                    row.get("C_Last_Trd_Price"),
                    row.get("C_NetChange"),
                    row.get("C_Open_Interest"),
                    row.get("C_Absolute_Change_OI"),
                    row.get("C_Vol_Traded"),
                    row.get("C_BidPrice"),
                    row.get("C_OfferPrice"),
                    row.get("C_BIdQty"),
                    row.get("C_OfferQty"),
                    row.get("C_IV"),
                ),
                (
                    "PE",
                    row.get("P_Last_Trd_Price") if row.get("P_Last_Trd_Price") is not None else row.get("Last_Trd_Price"),
                    row.get("P_NetChange") if row.get("P_NetChange") is not None else row.get("NetChange"),
                    row.get("P_Open_Interest") if row.get("P_Open_Interest") is not None else row.get("Open_Interest"),
                    row.get("P_Absolute_Change_OI") if row.get("P_Absolute_Change_OI") is not None else row.get("Absolute_Change_OI"),
                    row.get("P_Vol_Traded") if row.get("P_Vol_Traded") is not None else row.get("Vol_Traded"),
                    row.get("P_BidPrice") if row.get("P_BidPrice") is not None else row.get("BidPrice"),
                    row.get("P_OfferPrice") if row.get("P_OfferPrice") is not None else row.get("OfferPrice"),
                    row.get("P_BIdQty") if row.get("P_BIdQty") is not None else row.get("BIdQty"),
                    row.get("P_OfferQty") if row.get("P_OfferQty") is not None else row.get("OfferQty"),
                    row.get("P_IV") if row.get("P_IV") is not None else row.get("IV"),
                ),
            )
            for (
                side,
                raw_ltp,
                raw_chg,
                raw_oi,
                raw_oi_chg,
                raw_vol,
                raw_bid,
                raw_ask,
                raw_bqty,
                raw_aqty,
                raw_iv,
            ) in legs:
                ltp = _parse_num(raw_ltp)
                if ltp is None:
                    continue

                token = f"SENSEX_{expiry_dt.isoformat()}_{int(round(strike))}_{side}"
                tsym = f"SENSEX {int(round(strike))} {side}"
                chg = _parse_num(raw_chg)
                oi = _parse_int(raw_oi)
                oi_chg = _parse_int(raw_oi_chg)
                vol = _parse_int(raw_vol)
                bid = _parse_num(raw_bid)
                ask = _parse_num(raw_ask)
                bqty = _parse_int(raw_bqty)
                aqty = _parse_int(raw_aqty)
                bse_iv = _parse_num(raw_iv)
                prev_px = round(ltp - chg, 4) if chg is not None else None
                prev_oi = max(0, oi - oi_chg) if (oi is not None and oi_chg is not None) else None

                self.quote_cache.register_contract_meta(
                    exchange="BFO",
                    token=token,
                    underlying="SENSEX",
                    expiry_date=expiry_dt,
                    strike=strike,
                    option_type=side,
                )
                self._contracts[f"BFO|{token}"] = InstrumentRecord(
                    exchange="BFO",
                    token=token,
                    trading_symbol=tsym,
                    underlying="SENSEX",
                    expiry_date=expiry_dt,
                    strike=strike,
                    option_type=side,
                    lot_size=lot_size,
                    tick_size=0.05,
                )

                pkt: dict[str, Any] = {
                    "t": "tk",
                    "e": "BFO",
                    "tk": token,
                    "ts": tsym,
                    "lp": str(ltp),
                }
                if prev_px is not None:
                    pkt["c"] = str(prev_px)
                if oi is not None:
                    pkt["oi"] = str(oi)
                if prev_oi is not None:
                    pkt["poi"] = str(prev_oi)
                if vol is not None:
                    pkt["v"] = str(vol)
                if bid is not None:
                    pkt["bp1"] = str(bid)
                if ask is not None:
                    pkt["sp1"] = str(ask)
                if bqty is not None:
                    pkt["bq1"] = str(bqty)
                if aqty is not None:
                    pkt["sq1"] = str(aqty)

                near_atm = abs(strike - spot) <= step * 10
                quote = self.quote_cache.apply_packet(
                    pkt,
                    recompute_pcr=False,
                    compute_greeks=near_atm,
                )
                if quote is not None:
                    if quote.iv is None and bse_iv is not None and bse_iv > 0:
                        quote.iv = round(bse_iv, 2)
                    self._record_chart_point(quote.key, ltp)
                    updated_quotes.append(quote)

        self.quote_cache.refresh_pcr_for_underlying("SENSEX")
        return updated_quotes

    async def _refresh_live_index_spots(self) -> None:
        """Fetch live NIFTY & BANKNIFTY spot + prev_close from NSE allIndices on every cycle."""
        if self._external_http_client is not None:
            return
        try:
            nse_client = await self._get_nse_client()
            if not self._nse_cookies_ready:
                await self._bootstrap_nse_cookies(nse_client)
            status, data = await self._request_nse_json(nse_client, NSE_ALL_INDICES_API)
            if status == 200 and isinstance(data.get("data"), list):
                for item in data["data"]:
                    if not isinstance(item, dict):
                        continue
                    name = str(item.get("index") or "").strip().upper()
                    sym = "NIFTY" if name == "NIFTY 50" else ("BANKNIFTY" if name == "NIFTY BANK" else None)
                    if sym is None:
                        continue
                    pc = _parse_num(item.get("previousClose"))
                    op = _parse_num(item.get("open"))
                    last_px = _parse_num(item.get("last"))
                    if pc is not None and pc > 0:
                        self._index_prev_close[sym] = pc
                    if not self._prev_close_loaded:
                        seed_pts = [p for p in (op, last_px) if p is not None and p > 0]
                        if seed_pts:
                            self.quote_cache.seed_sparkline("NSE", sym, seed_pts)
                    if last_px is not None and last_px > 0:
                        pkt: dict[str, Any] = {
                            "t": "tk",
                            "e": "NSE",
                            "tk": sym,
                            "ts": sym,
                            "lp": str(last_px),
                        }
                        if pc is not None and pc > 0:
                            pkt["c"] = str(pc)
                        self.quote_cache.apply_packet(pkt, recompute_pcr=False, compute_greeks=False)
                        self._record_chart_point(f"NSE|{sym}", last_px)
        except Exception as exc:
            logger.debug("NSE allIndices live spot refresh skipped: %s", exc)

        if not self._prev_close_loaded:
            self._prev_close_loaded = True
            try:
                bse_client = await self._get_bse_client()
                res = await bse_client.get(BSE_SENSEX_API, headers=BSE_HEADERS, timeout=6.0)
                if int(res.status_code) == 200:
                    raw = res.json()
                    row = raw[0] if isinstance(raw, list) and raw else (raw if isinstance(raw, dict) else {})
                    if isinstance(row, dict):
                        pc = _parse_num(row.get("Prev_Close") or row.get("prev_close") or row.get("pClose"))
                        if pc is not None and pc > 0:
                            self._index_prev_close["SENSEX"] = pc
            except Exception as exc:
                logger.debug("BSE Sensex prevClose lookup skipped: %s", exc)

    async def poll_once(self) -> list[NormalizedQuote]:
        # Rotate across Expiry 1 (every even cycle) and Expiry 2 / Expiry 3 (alternating odd cycles)
        # so all 3 expiry boxes per index stay continuously populated without tripling request latency.
        cycle = self._poll_cycle_counter
        self._poll_cycle_counter += 1
        if cycle == 0:
            exp_idx = 0
        elif cycle == 1:
            exp_idx = 1
        elif cycle == 2:
            exp_idx = 2
        else:
            exp_idx = 0 if (cycle % 2 == 0) else (1 if (cycle % 4 == 1) else 2)

        async def _poll_nse_sequential() -> tuple[list[NormalizedQuote], list[NormalizedQuote]]:
            await self._refresh_live_index_spots()
            nifty_q = await self.fetch_nse_option_chain("NIFTY", strike_range=45, expiry_index=exp_idx)
            await asyncio.sleep(0.15)
            banknifty_q = await self.fetch_nse_option_chain("BANKNIFTY", strike_range=45, expiry_index=exp_idx)
            return (nifty_q, banknifty_q)

        (nifty_q, banknifty_q), sensex_q = await asyncio.gather(
            _poll_nse_sequential(),
            self.fetch_bse_sensex_option_chain(strike_range=45, expiry_index=exp_idx),
            return_exceptions=False,
        )
        combined = [*nifty_q, *banknifty_q, *sensex_q]
        logger.info(
            "Public option-chain poll cycle complete — NIFTY: %d, BANKNIFTY: %d, SENSEX: %d (total=%d)",
            max(0, len(nifty_q) - 1),
            max(0, len(banknifty_q) - 1),
            max(0, len(sensex_q) - 1),
            len(combined),
        )
        if combined:
            self._last_poll_at = datetime.now(timezone.utc)
            await self.broadcaster.broadcast(
                "option_ltp",
                {"updated": len(combined)},
            )
        return combined

    async def _poll_loop(self) -> None:
        while self._running:
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("PublicExchangeAdapter poll cycle error: %s", exc)
            delay = (
                self.settings.public_poll_interval_sec
                if _is_indian_market_hours()
                else max(30.0, self.settings.public_poll_interval_sec * 10.0)
            )
            await asyncio.sleep(delay)

    def _record_chart_point(self, key: str, ltp: float) -> None:
        if ltp <= 0:
            return
        buf = self._intraday_series.setdefault(key, deque(maxlen=MAX_CHART_POINTS))
        now = datetime.now(timezone.utc)
        buf.append(ChartPoint(ts=now, ltp=ltp, open=ltp, high=ltp, low=ltp, close=ltp))

        bucket = self._bucket_5m(now)
        candles = self._candles_5m.setdefault(key, [])
        if candles and candles[-1].ts == bucket:
            prev = candles[-1]
            candles[-1] = ChartPoint(
                ts=bucket,
                ltp=ltp,
                open=prev.open if prev.open is not None else ltp,
                high=max(prev.high if prev.high is not None else ltp, ltp),
                low=min(prev.low if prev.low is not None else ltp, ltp),
                close=ltp,
            )
        else:
            candles.append(
                ChartPoint(ts=bucket, ltp=ltp, open=ltp, high=ltp, low=ltp, close=ltp)
            )
            if len(candles) > 120:
                del candles[:-120]

    # --- BrokerAdapter interface methods ---

    def get_oauth_login_url(self, state: str) -> str:
        return ""

    async def exchange_code_for_token(self, code: str) -> dict[str, Any]:
        return {}

    async def is_connected(self) -> bool:
        return self._running

    async def get_expiries(self, underlying: str) -> list[date]:
        key = underlying.strip().upper()
        if key in self._expiries_by_index:
            return list(self._expiries_by_index[key])  # type: ignore[index]
        return []

    async def get_option_chain(
        self,
        underlying: str,
        expiry: date,
        spot_price: float,
    ) -> list[dict[str, Any]]:
        sym = underlying.strip().upper()
        return [
            {
                "exchange": c.exchange,
                "token": c.token,
                "trading_symbol": c.trading_symbol,
                "strike": c.strike,
                "option_type": c.option_type,
                "lot_size": c.lot_size,
            }
            for c in self._contracts.values()
            if c.underlying == sym and c.expiry_date == expiry
        ]

    async def get_quote(self, exchange: str, token: str) -> dict[str, Any]:
        quote = self.quote_cache.get(exchange, token)
        return quote.to_dict() if quote else {}

    async def start_stream(
        self,
        on_tick: Callable[[dict[str, Any]], Coroutine[Any, Any, None]],
    ) -> None:
        await self.start_polling()

    async def subscribe(self, tokens: list[str]) -> None:
        return None

    async def unsubscribe(self, tokens: list[str]) -> None:
        return None

    async def place_order(self, order_params: dict[str, Any]) -> dict[str, Any]:
        raise ExecutionDisabledError("PublicExchangeAdapter is strictly read-only.")

    async def modify_order(self, broker_order_id: str, params: dict[str, Any]) -> dict[str, Any]:
        raise ExecutionDisabledError("PublicExchangeAdapter is strictly read-only.")

    async def cancel_order(self, broker_order_id: str) -> dict[str, Any]:
        raise ExecutionDisabledError("PublicExchangeAdapter is strictly read-only.")

    async def get_order_book(self) -> list[dict[str, Any]]:
        return []

    async def get_positions(self) -> list[dict[str, Any]]:
        return []
