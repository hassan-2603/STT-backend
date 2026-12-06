import asyncio
from collections import deque
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
import json
import logging
import time
from typing import Any, Awaitable, Callable, Iterable, Optional

import websockets

from app.brokers.greeks import compute_black76_greeks, compute_pcr
from app.brokers.zebu_instruments import (
    STRIKE_STEPS,
    ParsedInstrument,
    resolve_atm_strikes,
    to_subscription_tokens,
)
from app.core.config import Settings, get_settings
from app.models.db_models import InstrumentRecord
from app.websocket.manager import ConnectionManager, ws_manager

logger = logging.getLogger(__name__)

MAX_SPARKLINE_POINTS = 90
WS_CHUNK_SIZE = 50
WS_CHUNK_DELAY_SEC = 0.05
WS_MAX_SUBSCRIPTIONS = 250


def _to_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _to_int(val: Any) -> Optional[int]:
    if val is None or val == "":
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


def _to_exchange_iso(raw_ft: Any) -> Optional[str]:
    if raw_ft is None or raw_ft == "":
        return None
    try:
        epoch = int(float(raw_ft))
        return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()
    except (TypeError, ValueError, OSError):
        return str(raw_ft)


def chunk_tokens(tokens: list[str], chunk_size: int = WS_CHUNK_SIZE) -> list[list[str]]:
    if chunk_size <= 0:
        chunk_size = WS_CHUNK_SIZE
    return [tokens[i : i + chunk_size] for i in range(0, len(tokens), chunk_size)]


@dataclass(frozen=True)
class ContractMeta:
    underlying: str
    expiry_date: date
    strike: float
    option_type: str


@dataclass
class NormalizedQuote:
    exchange: str
    token: str
    trading_symbol: Optional[str] = None
    ltp: Optional[float] = None
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    prev_close: Optional[float] = None
    volume: Optional[int] = None
    open_interest: Optional[int] = None
    prev_oi: Optional[int] = None
    change: Optional[float] = None
    change_pct: Optional[float] = None
    bid: Optional[float] = None
    ask: Optional[float] = None
    bid_qty: Optional[int] = None
    ask_qty: Optional[int] = None
    oi_change: Optional[int] = None
    oi_change_pct: Optional[float] = None
    bid_ask_spread: Optional[float] = None
    spread_pct: Optional[float] = None
    iv: Optional[float] = None
    delta: Optional[float] = None
    gamma: Optional[float] = None
    theta: Optional[float] = None
    vega: Optional[float] = None
    pcr_oi: Optional[float] = None
    pcr_volume: Optional[float] = None
    exchange_ts: Optional[str] = None
    updated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    last_tick_mono: float = field(default_factory=time.monotonic)

    @property
    def key(self) -> str:
        return f"{self.exchange}|{self.token}"

    @property
    def last_tick_age_ms(self) -> int:
        return max(0, int((time.monotonic() - self.last_tick_mono) * 1000))

    def recompute_derived(self) -> None:
        if self.ltp is not None and self.prev_close is not None:
            self.change = round(self.ltp - self.prev_close, 4)
            if self.prev_close != 0 and self.change_pct is None:
                self.change_pct = round((self.change / self.prev_close) * 100.0, 4)
        if self.open_interest is not None and self.prev_oi is not None:
            self.oi_change = self.open_interest - self.prev_oi
            if self.prev_oi > 0:
                self.oi_change_pct = round((self.oi_change / self.prev_oi) * 100.0, 4)
            else:
                self.oi_change_pct = None
        if self.bid is not None and self.ask is not None:
            self.bid_ask_spread = round(self.ask - self.bid, 4)
            mid = (self.ask + self.bid) / 2.0
            self.spread_pct = round((self.bid_ask_spread / mid) * 100.0, 4) if mid > 0 else None

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "exchange": self.exchange,
            "token": self.token,
            "trading_symbol": self.trading_symbol,
            "ltp": self.ltp,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "prev_close": self.prev_close,
            "volume": self.volume,
            "open_interest": self.open_interest,
            "prev_oi": self.prev_oi,
            "change": self.change,
            "change_pct": self.change_pct,
            "bid": self.bid,
            "ask": self.ask,
            "bid_qty": self.bid_qty,
            "ask_qty": self.ask_qty,
            "oi_change": self.oi_change,
            "oi_change_pct": self.oi_change_pct,
            "bid_ask_spread": self.bid_ask_spread,
            "spread_pct": self.spread_pct,
            "iv": self.iv,
            "delta": self.delta,
            "gamma": self.gamma,
            "theta": self.theta,
            "vega": self.vega,
            "pcr_oi": self.pcr_oi,
            "pcr_volume": self.pcr_volume,
            "last_tick_age_ms": self.last_tick_age_ms,
            "exchange_ts": self.exchange_ts,
            "updated_at": self.updated_at,
        }


class QuoteStateCache:
    """
    Stateful in-memory cache that merges incremental Zebu NorenWS delta packets
    (tk / tf / dk / df) into complete, normalized per-token quote snapshots,
    protects valid prev_oi (poi), and enriches options with local Black-76 Greeks & PCR.
    """

    def __init__(self) -> None:
        self._quotes: dict[str, NormalizedQuote] = {}
        self._by_token: dict[str, str] = {}
        self._sparklines: dict[str, deque[float]] = {}
        self._forming_candles: dict[str, dict[str, Any]] = {}
        self._contract_meta: dict[str, ContractMeta] = {}
        self._index_keys: dict[str, str] = {}
        self._pcr_by_underlying: dict[str, tuple[Optional[float], Optional[float]]] = {}
        self._last_pcr_mono: dict[str, float] = {}

    def register_index_token(self, underlying: str, exchange: str, token: str) -> None:
        self._index_keys[underlying.strip().upper()] = f"{exchange.strip().upper()}|{token.strip()}"

    def register_contract_meta(
        self,
        *,
        exchange: str,
        token: str,
        underlying: str,
        expiry_date: date,
        strike: float,
        option_type: str,
    ) -> None:
        key = f"{exchange.strip().upper()}|{token.strip()}"
        self._contract_meta[key] = ContractMeta(
            underlying=underlying.strip().upper(),
            expiry_date=expiry_date,
            strike=float(strike),
            option_type=option_type.strip().upper(),
        )

    def get_pcr(self, underlying: str) -> tuple[Optional[float], Optional[float]]:
        return self._pcr_by_underlying.get(underlying.strip().upper(), (None, None))

    def refresh_pcr_for_underlying(self, underlying: str) -> tuple[Optional[float], Optional[float]]:
        """Recompute PCR across all cached option quotes for an underlying and stamp onto each quote."""
        sym = underlying.strip().upper()
        chain_rows: list[tuple[str, Optional[int], Optional[int]]] = []
        matched_quotes: list[NormalizedQuote] = []
        for qkey, qmeta in self._contract_meta.items():
            if qmeta.underlying == sym:
                qobj = self._quotes.get(qkey)
                if qobj is not None:
                    chain_rows.append((qmeta.option_type, qobj.open_interest, qobj.volume))
                    matched_quotes.append(qobj)
        pcr = compute_pcr(chain_rows)
        self._pcr_by_underlying[sym] = (pcr.pcr_oi, pcr.pcr_volume)
        for qobj in matched_quotes:
            qobj.pcr_oi = pcr.pcr_oi
            qobj.pcr_volume = pcr.pcr_volume
        return (pcr.pcr_oi, pcr.pcr_volume)

    def apply_packet(
        self,
        packet: dict[str, Any],
        *,
        recompute_pcr: bool = True,
        compute_greeks: bool = True,
    ) -> Optional[NormalizedQuote]:
        pkt_type = packet.get("t")
        if pkt_type not in ("tk", "tf", "dk", "df"):
            return None

        exchange = str(packet.get("e") or "").strip().upper()
        token = str(packet.get("tk") or "").strip()
        if not exchange or not token:
            return None

        key = f"{exchange}|{token}"
        quote = self._quotes.get(key)
        if quote is None:
            quote = NormalizedQuote(exchange=exchange, token=token)
            self._quotes[key] = quote
            self._by_token[token] = key

        if "ts" in packet and packet["ts"]:
            quote.trading_symbol = str(packet["ts"])

        # Only overwrite fields explicitly present in the incoming delta packet
        if "lp" in packet:
            val = _to_float(packet["lp"])
            if val is not None:
                quote.ltp = val
                self._record_ltp(key, val, packet.get("ft"))
        if "o" in packet:
            val = _to_float(packet["o"])
            if val is not None:
                quote.open = val
        if "h" in packet:
            val = _to_float(packet["h"])
            if val is not None:
                quote.high = val
        if "l" in packet:
            val = _to_float(packet["l"])
            if val is not None:
                quote.low = val
        if "c" in packet:
            val = _to_float(packet["c"])
            if val is not None:
                quote.prev_close = val
        if "v" in packet:
            val_i = _to_int(packet["v"])
            if val_i is not None:
                quote.volume = val_i
        if "oi" in packet:
            val_i = _to_int(packet["oi"])
            if val_i is not None:
                quote.open_interest = val_i
        if "poi" in packet:
            val_i = _to_int(packet["poi"])
            # Protect valid cached prev_oi from being wiped by 0/None in delta packets
            if val_i is not None and (val_i > 0 or quote.prev_oi is None):
                quote.prev_oi = val_i
        if "pc" in packet:
            val = _to_float(packet["pc"])
            if val is not None:
                quote.change_pct = val
        elif "lp" in packet and quote.ltp is not None and quote.prev_close:
            quote.change_pct = round(((quote.ltp - quote.prev_close) / quote.prev_close) * 100.0, 4)
        if "bp1" in packet:
            val = _to_float(packet["bp1"])
            if val is not None:
                quote.bid = val
        if "sp1" in packet:
            val = _to_float(packet["sp1"])
            if val is not None:
                quote.ask = val
        if "bq1" in packet:
            val_i = _to_int(packet["bq1"])
            if val_i is not None:
                quote.bid_qty = val_i
        if "sq1" in packet:
            val_i = _to_int(packet["sq1"])
            if val_i is not None:
                quote.ask_qty = val_i
        if "ft" in packet:
            quote.exchange_ts = _to_exchange_iso(packet["ft"])

        quote.updated_at = datetime.now(timezone.utc).isoformat()
        quote.last_tick_mono = time.monotonic()
        quote.recompute_derived()
        if compute_greeks or recompute_pcr:
            self._enrich_greeks_and_pcr(
                key,
                quote,
                recompute_pcr=recompute_pcr,
                compute_greeks=compute_greeks,
                force_pcr="oi" in packet,
            )
        return quote

    def _enrich_greeks_and_pcr(
        self,
        key: str,
        quote: NormalizedQuote,
        *,
        recompute_pcr: bool = True,
        compute_greeks: bool = True,
        force_pcr: bool = False,
    ) -> None:
        meta = self._contract_meta.get(key)
        if meta is None:
            return

        # Recompute Black-76 Greeks if underlying spot is known
        if compute_greeks:
            idx_key = self._index_keys.get(meta.underlying)
            idx_quote = self._quotes.get(idx_key) if idx_key else None
            if idx_quote is not None and idx_quote.ltp is not None and idx_quote.ltp > 0:
                greeks = compute_black76_greeks(
                    spot=idx_quote.ltp,
                    strike=meta.strike,
                    expiry_date=meta.expiry_date,
                    option_type=meta.option_type,
                    ltp=quote.ltp,
                    bid=quote.bid,
                    ask=quote.ask,
                )
                quote.iv = greeks.iv
                quote.delta = greeks.delta
                quote.gamma = greeks.gamma
                quote.theta = greeks.theta
                quote.vega = greeks.vega

        if not recompute_pcr:
            return

        # Recompute live PCR when OI changes or at most once per second for pure LTP ticks
        now_m = time.monotonic()
        if (
            not force_pcr
            and (now_m - self._last_pcr_mono.get(meta.underlying, 0.0)) < 1.0
            and meta.underlying in self._pcr_by_underlying
        ):
            pcr_oi, pcr_vol = self._pcr_by_underlying[meta.underlying]
            quote.pcr_oi = pcr_oi
            quote.pcr_volume = pcr_vol
            return

        self._last_pcr_mono[meta.underlying] = now_m
        chain_rows: list[tuple[str, Optional[int], Optional[int]]] = []
        for qkey, qobj in self._quotes.items():
            qmeta = self._contract_meta.get(qkey)
            if qmeta is not None and qmeta.underlying == meta.underlying:
                chain_rows.append((qmeta.option_type, qobj.open_interest, qobj.volume))
        pcr = compute_pcr(chain_rows)
        self._pcr_by_underlying[meta.underlying] = (pcr.pcr_oi, pcr.pcr_volume)
        quote.pcr_oi = pcr.pcr_oi
        quote.pcr_volume = pcr.pcr_volume

    def _record_ltp(self, key: str, ltp: float, raw_ft: Any) -> None:
        buf = self._sparklines.setdefault(key, deque(maxlen=MAX_SPARKLINE_POINTS))
        # Avoid flattening sparkline with duplicate consecutive identical CDN values
        if len(buf) == 0 or abs(buf[-1] - ltp) > 1e-6:
            buf.append(ltp)

        now = datetime.now(timezone.utc)
        if raw_ft is not None and raw_ft != "":
            try:
                now = datetime.fromtimestamp(int(float(raw_ft)), tz=timezone.utc)
            except (TypeError, ValueError, OSError):
                pass
        minute_bucket = now.replace(second=0, microsecond=0)
        candle = self._forming_candles.get(key)
        if candle is None or candle["ts"] != minute_bucket:
            self._forming_candles[key] = {
                "ts": minute_bucket,
                "open": ltp,
                "high": ltp,
                "low": ltp,
                "close": ltp,
                "ltp": ltp,
                "volume": 0,
            }
        else:
            candle["high"] = max(candle["high"], ltp)
            candle["low"] = min(candle["low"], ltp)
            candle["close"] = ltp
            candle["ltp"] = ltp

    def get(self, exchange: str, token: str) -> Optional[NormalizedQuote]:
        return self._quotes.get(f"{exchange.upper()}|{token}")

    def get_by_token(self, token: str) -> Optional[NormalizedQuote]:
        if "|" in token:
            return self._quotes.get(token.upper())
        key = self._by_token.get(token)
        return self._quotes.get(key) if key else None

    def get_sparkline(self, exchange: str, token: str) -> list[float]:
        buf = self._sparklines.get(f"{exchange.upper()}|{token}")
        return list(buf) if buf else []

    def seed_sparkline(self, exchange: str, token: str, points: list[float]) -> None:
        key = f"{exchange.upper()}|{token}"
        buf = self._sparklines.setdefault(key, deque(maxlen=MAX_SPARKLINE_POINTS))
        if len(buf) == 0:
            for val in points:
                if val > 0:
                    buf.append(val)

    def get_forming_candle(self, token_or_key: str) -> Optional[dict[str, Any]]:
        key = token_or_key.upper() if "|" in token_or_key else self._by_token.get(token_or_key)
        if not key:
            return None
        candle = self._forming_candles.get(key)
        return dict(candle) if candle else None

    def all_quotes(self) -> list[NormalizedQuote]:
        return list(self._quotes.values())

    def flush_intraday(self) -> None:
        """Clear stale intraday quotes/sparklines/candles at pre-market reset."""
        self._quotes.clear()
        self._by_token.clear()
        self._sparklines.clear()
        self._forming_candles.clear()
        self._pcr_by_underlying.clear()

    def clear(self) -> None:
        self.flush_intraday()
        self._contract_meta.clear()
        self._index_keys.clear()


class SpotDriftWatcher:
    """
    Monitors underlying index spot updates and dynamically shifts ATM +/- N option
    subscriptions whenever spot moves by >= 1 strike step from the last ATM center.
    """

    def __init__(
        self,
        *,
        strike_range: int = 10,
        subscribe_fn: Callable[[list[str]], Awaitable[None]],
        unsubscribe_fn: Callable[[list[str]], Awaitable[None]],
        hydrate_fn: Optional[Callable[[list[str]], Awaitable[Any]]] = None,
    ) -> None:
        self.strike_range = strike_range
        self._subscribe_fn = subscribe_fn
        self._unsubscribe_fn = unsubscribe_fn
        self._hydrate_fn = hydrate_fn
        self._last_atm: dict[str, float] = {}
        self._active_tokens: dict[str, set[str]] = {}

    def reset(self) -> None:
        self._last_atm.clear()
        self._active_tokens.clear()

    async def on_spot_update(
        self,
        *,
        underlying: str,
        spot_price: float,
        contracts: Iterable[ParsedInstrument | InstrumentRecord],
        expiry_date: Optional[date] = None,
    ) -> tuple[list[str], list[str]]:
        """
        Evaluate whether spot moved >= 1 strike step from last ATM center.
        Returns (newly_subscribed_tokens, unsubscribed_tokens).
        """
        sym = underlying.strip().upper()
        step = STRIKE_STEPS.get(sym, 50.0)
        new_atm = round(spot_price / step) * step
        prev_atm = self._last_atm.get(sym)

        if prev_atm is not None and abs(new_atm - prev_atm) < step:
            return ([], [])

        resolved = resolve_atm_strikes(
            contracts,
            underlying=sym,
            spot_price=spot_price,
            expiry_date=expiry_date,
            strike_range=self.strike_range,
        )
        new_token_set = set(to_subscription_tokens(resolved))
        old_token_set = self._active_tokens.get(sym, set())

        to_subscribe = sorted(new_token_set - old_token_set)
        to_unsubscribe = sorted(old_token_set - new_token_set)

        if to_unsubscribe:
            await self._unsubscribe_fn(to_unsubscribe)
        if to_subscribe:
            await self._subscribe_fn(to_subscribe)
            if self._hydrate_fn is not None:
                await self._hydrate_fn(to_subscribe)

        self._last_atm[sym] = new_atm
        self._active_tokens[sym] = new_token_set
        logger.info(
            "Spot-drift shift for %s (ATM %s -> %s): +%d sub, -%d unsub",
            sym,
            prev_atm,
            new_atm,
            len(to_subscribe),
            len(to_unsubscribe),
        )
        return (to_subscribe, to_unsubscribe)


class ZebuWebSocketClient:
    """
    Async Zebu MYNT (NorenWS) WebSocket client with:
    - Session handshake (`t: "c"`)
    - Exponential backoff auto-reconnect + heartbeat ping
    - Chunked subscribe/unsubscribe frames (max 50 tokens/frame, 50ms spacing)
    - Hard active-token safety cap (max 250 tokens)
    - Cold-start GetQuotes hydration hook on new subscriptions
    - 150ms throttled broadcast of merged full quotes to frontend clients
    """

    def __init__(
        self,
        quote_cache: QuoteStateCache,
        *,
        settings: Optional[Settings] = None,
        broadcaster: Optional[ConnectionManager] = None,
        throttle_ms: int = 150,
        chunk_size: int = WS_CHUNK_SIZE,
        chunk_delay_sec: float = WS_CHUNK_DELAY_SEC,
        max_subscriptions: int = WS_MAX_SUBSCRIPTIONS,
    ) -> None:
        self.quote_cache = quote_cache
        self.settings = settings or get_settings()
        self.broadcaster = broadcaster or ws_manager
        self.throttle_sec = max(0.05, throttle_ms / 1000.0)
        self.chunk_size = chunk_size
        self.chunk_delay_sec = chunk_delay_sec
        self.max_subscriptions = max_subscriptions

        self._ws: Any = None
        self._running = False
        self._connected = False
        self._task: Optional[asyncio.Task[None]] = None
        self._flush_task: Optional[asyncio.Task[None]] = None
        self._uid: str = ""
        self._actid: str = ""
        self._susertoken: str = ""
        self._subscriptions: set[str] = set()
        self._dirty_keys: set[str] = set()
        self._on_tick_callback: Optional[Callable[[dict[str, Any]], Awaitable[None]]] = None
        self._hydrate_callback: Optional[Callable[[list[str]], Awaitable[Any]]] = None

    @property
    def is_connected(self) -> bool:
        return self._connected

    @property
    def active_subscriptions(self) -> set[str]:
        return set(self._subscriptions)

    def set_hydrate_callback(
        self,
        callback: Optional[Callable[[list[str]], Awaitable[Any]]],
    ) -> None:
        self._hydrate_callback = callback

    async def start(
        self,
        *,
        user_id: str,
        account_id: str,
        susertoken: str,
        on_tick: Optional[Callable[[dict[str, Any]], Awaitable[None]]] = None,
    ) -> None:
        self._uid = user_id
        self._actid = account_id
        self._susertoken = susertoken
        self._on_tick_callback = on_tick

        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._run_loop(), name="zebu-ws-loop")
        self._flush_task = asyncio.create_task(self._flush_loop(), name="zebu-ws-flush")
        logger.info("Started Zebu MYNT WebSocket client")

    async def stop(self) -> None:
        self._running = False
        self._connected = False
        for task in (self._task, self._flush_task):
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._task = None
        self._flush_task = None
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
            self._ws = None
        logger.info("Stopped Zebu MYNT WebSocket client")

    async def subscribe(
        self,
        tokens: list[str],
        *,
        depth: bool = True,
        hydrate: bool = True,
    ) -> list[str]:
        cleaned = [t.strip().upper() for t in tokens if t and "|" in t]
        # Preserve order while deduplicating and filtering already-subscribed tokens
        new_tokens = list(dict.fromkeys(t for t in cleaned if t not in self._subscriptions))
        if not new_tokens:
            return []

        remaining_cap = max(0, self.max_subscriptions - len(self._subscriptions))
        if len(new_tokens) > remaining_cap:
            logger.warning(
                "Subscription cap (%d) reached; truncating %d requested tokens to %d",
                self.max_subscriptions,
                len(new_tokens),
                remaining_cap,
            )
            new_tokens = new_tokens[:remaining_cap]

        if not new_tokens:
            return []

        self._subscriptions.update(new_tokens)
        if self._connected and self._ws is not None:
            await self._send_subscribe_chunked(new_tokens, depth=depth)

        if hydrate and self._hydrate_callback is not None:
            await self._hydrate_callback(new_tokens)
            self._dirty_keys.update(new_tokens)

        return new_tokens

    async def unsubscribe(self, tokens: list[str]) -> list[str]:
        cleaned = list(dict.fromkeys(t.strip().upper() for t in tokens if t and "|" in t))
        removed = [t for t in cleaned if t in self._subscriptions]
        if not removed:
            return []
        for t in removed:
            self._subscriptions.discard(t)
        if self._connected and self._ws is not None:
            await self._send_unsubscribe_chunked(removed)
        return removed

    async def _send_subscribe_chunked(self, tokens: list[str], *, depth: bool = True) -> None:
        if not tokens or self._ws is None:
            return
        chunks = chunk_tokens(tokens, self.chunk_size)
        for idx, chunk in enumerate(chunks):
            joined = "#".join(chunk)
            await self._ws.send(json.dumps({"t": "t", "k": joined}))
            if depth:
                await self._ws.send(json.dumps({"t": "d", "k": joined}))
            if idx < len(chunks) - 1 and self.chunk_delay_sec > 0:
                await asyncio.sleep(self.chunk_delay_sec)

    async def _send_unsubscribe_chunked(self, tokens: list[str]) -> None:
        if not tokens or self._ws is None:
            return
        chunks = chunk_tokens(tokens, self.chunk_size)
        for idx, chunk in enumerate(chunks):
            joined = "#".join(chunk)
            await self._ws.send(json.dumps({"t": "u", "k": joined}))
            await self._ws.send(json.dumps({"t": "ud", "k": joined}))
            if idx < len(chunks) - 1 and self.chunk_delay_sec > 0:
                await asyncio.sleep(self.chunk_delay_sec)

    async def _run_loop(self) -> None:
        backoff = 1.0
        while self._running:
            try:
                async with websockets.connect(
                    self.settings.zebu_ws_url,
                    ping_interval=20,
                    ping_timeout=10,
                ) as ws:
                    self._ws = ws
                    handshake = {
                        "t": "c",
                        "uid": self._uid,
                        "actid": self._actid,
                        "susertoken": self._susertoken,
                        "source": "API",
                    }
                    await ws.send(json.dumps(handshake))
                    backoff = 1.0
                    last_heartbeat = time.monotonic()

                    while self._running:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=15.0)
                        except asyncio.TimeoutError:
                            if time.monotonic() - last_heartbeat >= 15.0:
                                await ws.send(json.dumps({"t": "h"}))
                                last_heartbeat = time.monotonic()
                            continue

                        await self._handle_message(raw)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._connected = False
                self._ws = None
                logger.warning("Zebu WS disconnected (%s); reconnecting in %.1fs", exc, backoff)
                await self.broadcaster.broadcast(
                    "broker_status",
                    {"connected": True, "ws_connected": False, "message": f"Reconnecting ({backoff:.0f}s)"},
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 30.0)

    async def _handle_message(self, raw: str | bytes) -> None:
        text = raw.decode("utf-8", errors="ignore") if isinstance(raw, bytes) else raw
        try:
            packet = json.loads(text)
        except json.JSONDecodeError:
            return

        pkt_type = packet.get("t")
        if pkt_type == "ck":
            if packet.get("s") == "OK":
                self._connected = True
                logger.info("Zebu WS handshake acknowledged (ck OK)")
                if self._subscriptions:
                    await self._send_subscribe_chunked(sorted(self._subscriptions))
                await self.broadcaster.broadcast(
                    "broker_status",
                    {"connected": True, "ws_connected": True, "message": "Zebu live feed active"},
                )
            else:
                logger.error("Zebu WS handshake failed: %s", packet)
            return

        quote = self.quote_cache.apply_packet(packet)
        if quote is not None:
            self._dirty_keys.add(quote.key)
            if self._on_tick_callback is not None:
                await self._on_tick_callback(quote.to_dict())

    async def _flush_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self.throttle_sec)
            if not self._dirty_keys:
                continue
            keys = list(self._dirty_keys)
            self._dirty_keys.clear()
            batch = []
            for k in keys:
                q = self.quote_cache.get_by_token(k)
                if q is not None:
                    batch.append(q.to_dict())
            if batch:
                await self.broadcaster.broadcast("option_ltp", {"quotes": batch})
