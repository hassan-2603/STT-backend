import asyncio
import json
import logging
from typing import Any, Optional

import httpx

from app.brokers.zebu_auth import ZebuSession
from app.brokers.zebu_ws import NormalizedQuote, QuoteStateCache
from app.core.config import Settings, get_settings

logger = logging.getLogger(__name__)


class ZebuQuoteHydrator:
    """
    Cold-start REST hydrator for Zebu MYNT GetQuotes.
    Uses a bounded asyncio.Semaphore(5) so burst subscriptions never hit broker rate limits.
    """

    def __init__(
        self,
        quote_cache: QuoteStateCache,
        *,
        settings: Optional[Settings] = None,
        http_client: Optional[httpx.AsyncClient] = None,
        max_concurrency: int = 5,
    ) -> None:
        self.quote_cache = quote_cache
        self.settings = settings or get_settings()
        self._http_client = http_client
        self._semaphore = asyncio.Semaphore(max(1, max_concurrency))

    async def fetch_initial_quotes(
        self,
        *,
        session: ZebuSession,
        tokens: list[str],
    ) -> list[NormalizedQuote]:
        cleaned = [t.strip().upper() for t in tokens if t and "|" in t]
        if not cleaned:
            return []

        if self._http_client is not None:
            results = await asyncio.gather(
                *(self._fetch_single(self._http_client, session, t) for t in cleaned),
                return_exceptions=False,
            )
        else:
            async with httpx.AsyncClient(timeout=10.0) as client:
                results = await asyncio.gather(
                    *(self._fetch_single(client, session, t) for t in cleaned),
                    return_exceptions=False,
                )

        hydrated = [q for q in results if q is not None]
        logger.info("Cold-start hydrated %d/%d tokens via GetQuotes", len(hydrated), len(cleaned))
        return hydrated

    async def _fetch_single(
        self,
        client: httpx.AsyncClient,
        session: ZebuSession,
        exchange_token: str,
    ) -> Optional[NormalizedQuote]:
        exchange, token = exchange_token.split("|", 1)
        payload = {
            "uid": session.user_id,
            "exch": exchange,
            "token": token,
        }
        url = f"{self.settings.zebu_base_url.rstrip('/')}/GetQuotes"
        body = (
            f"jData={json.dumps(payload, separators=(',', ':'))}"
            f"&jKey={session.susertoken}"
        )
        headers = {"Content-Type": "application/x-www-form-urlencoded"}

        async with self._semaphore:
            try:
                res = await client.post(url, content=body, headers=headers, timeout=10.0)
                res.raise_for_status()
                data: dict[str, Any] = dict(res.json())
            except Exception as exc:
                logger.warning("GetQuotes failed for %s: %s", exchange_token, exc)
                return None

        if data.get("stat") != "Ok":
            return None

        packet: dict[str, Any] = {
            "t": "tk",
            "e": exchange,
            "tk": token,
            "ts": data.get("tsym"),
            "lp": data.get("lp"),
            "o": data.get("o"),
            "h": data.get("h"),
            "l": data.get("l"),
            "c": data.get("c"),
            "v": data.get("v"),
            "oi": data.get("oi"),
            "poi": data.get("poi"),
            "pc": data.get("pc"),
            "bp1": data.get("bp1"),
            "sp1": data.get("sp1"),
            "bq1": data.get("bq1"),
            "sq1": data.get("sq1"),
            "ft": data.get("ft"),
        }
        return self.quote_cache.apply_packet(packet)
