from datetime import datetime, timedelta, timezone
import json
import logging
from typing import Any, Optional

import httpx

from app.brokers.zebu_auth import IST, ZebuSession
from app.core.config import Settings, get_settings
from app.models.schemas import ChartPoint

logger = logging.getLogger(__name__)

VALID_INTERVALS = {"1", "3", "5", "15"}


def parse_zebu_bar_time(raw_time: str) -> Optional[datetime]:
    """Parse Zebu TPSeries timestamp (`DD-MM-YYYY HH:MM:SS` in IST) into UTC datetime."""
    cleaned = (raw_time or "").strip()
    if not cleaned:
        return None
    for fmt in ("%d-%m-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%d-%b-%Y %H:%M:%S"):
        try:
            dt_ist = datetime.strptime(cleaned, fmt).replace(tzinfo=IST)
            return dt_ist.astimezone(timezone.utc)
        except ValueError:
            continue
    return None


def _num_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _num_int(val: Any) -> Optional[int]:
    if val is None or val == "":
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


def normalize_tpseries_bars(
    raw_bars: list[dict[str, Any]],
    *,
    forming_candle: Optional[dict[str, Any]] = None,
) -> list[ChartPoint]:
    """
    Normalize raw Zebu TPSeries bars into ascending-sorted ChartPoints
    and optionally merge the live forming candle from QuoteStateCache.
    """
    parsed: list[ChartPoint] = []
    for bar in raw_bars:
        if not isinstance(bar, dict):
            continue
        if bar.get("stat") == "Not_Ok":
            continue
        ts = parse_zebu_bar_time(str(bar.get("time") or ""))
        close_px = _num_float(bar.get("intc"))
        if ts is None or close_px is None:
            continue

        open_px = _num_float(bar.get("into"))
        high_px = _num_float(bar.get("inth"))
        low_px = _num_float(bar.get("intl"))
        vol = _num_int(bar.get("intv"))

        parsed.append(
            ChartPoint(
                ts=ts,
                ltp=close_px,
                open=open_px,
                high=high_px,
                low=low_px,
                close=close_px,
                volume=vol,
            )
        )

    parsed.sort(key=lambda p: p.ts)

    if forming_candle and forming_candle.get("ts") is not None and forming_candle.get("ltp") is not None:
        fc_ts: datetime = forming_candle["ts"]
        if fc_ts.tzinfo is None:
            fc_ts = fc_ts.replace(tzinfo=timezone.utc)
        fc_ltp = float(forming_candle["ltp"])
        fc_open = float(forming_candle.get("open", fc_ltp))
        fc_high = float(forming_candle.get("high", fc_ltp))
        fc_low = float(forming_candle.get("low", fc_ltp))
        fc_vol = _num_int(forming_candle.get("volume"))

        if parsed and parsed[-1].ts == fc_ts:
            last = parsed[-1]
            parsed[-1] = ChartPoint(
                ts=last.ts,
                ltp=fc_ltp,
                open=last.open if last.open is not None else fc_open,
                high=max(last.high, fc_high) if last.high is not None else fc_high,
                low=min(last.low, fc_low) if last.low is not None else fc_low,
                close=fc_ltp,
                volume=fc_vol if fc_vol is not None else last.volume,
            )
        elif not parsed or fc_ts > parsed[-1].ts:
            parsed.append(
                ChartPoint(
                    ts=fc_ts,
                    ltp=fc_ltp,
                    open=fc_open,
                    high=fc_high,
                    low=fc_low,
                    close=fc_ltp,
                    volume=fc_vol,
                )
            )

    return parsed


class ZebuHistoryClient:
    """Fetches historical OHLCV bars via Zebu MYNT's TPSeries REST endpoint."""

    def __init__(
        self,
        settings: Optional[Settings] = None,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.settings = settings or get_settings()
        self._http_client = http_client

    async def fetch_tpseries(
        self,
        *,
        session: ZebuSession,
        exchange: str,
        token: str,
        interval: str = "1",
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        forming_candle: Optional[dict[str, Any]] = None,
    ) -> list[ChartPoint]:
        intrv = interval if interval in VALID_INTERVALS else "1"
        now = end_time or datetime.now(timezone.utc)
        start = start_time or (now - timedelta(hours=6))

        payload = {
            "uid": session.user_id,
            "exch": exchange.upper(),
            "token": token,
            "st": str(int(start.timestamp())),
            "et": str(int(now.timestamp())),
            "intrv": intrv,
        }
        url = f"{self.settings.zebu_base_url.rstrip('/')}/TPSeries"
        body = f"jData={json.dumps(payload, separators=(',', ':'))}&jKey={session.susertoken}"
        headers = {"Content-Type": "application/x-www-form-urlencoded"}

        try:
            if self._http_client is not None:
                res = await self._http_client.post(url, content=body, headers=headers, timeout=15.0)
            else:
                async with httpx.AsyncClient(timeout=15.0) as client:
                    res = await client.post(url, content=body, headers=headers)
            res.raise_for_status()
            data = res.json()
        except Exception as exc:
            logger.warning("Zebu TPSeries fetch failed for %s|%s: %s", exchange, token, exc)
            return normalize_tpseries_bars([], forming_candle=forming_candle)

        raw_bars = data if isinstance(data, list) else []
        return normalize_tpseries_bars(raw_bars, forming_candle=forming_candle)
