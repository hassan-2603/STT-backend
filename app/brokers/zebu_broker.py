from datetime import date
import json
import logging
from typing import Any, Callable, Coroutine, Optional

import httpx

from app.brokers.base import BrokerAdapter
from app.brokers.zebu_auth import ZebuAuthService, ZebuSession
from app.brokers.zebu_history import ZebuHistoryClient
from app.brokers.zebu_instruments import ZebuInstrumentManager
from app.brokers.zebu_quotes import ZebuQuoteHydrator
from app.brokers.zebu_ws import QuoteStateCache, SpotDriftWatcher, ZebuWebSocketClient
from app.core.config import Settings, get_settings
from app.core.exceptions import BrokerNotConnectedError, ExecutionDisabledError
from app.models.db_models import InstrumentRecord
from app.strategies.scanner_engine import ScannerEngine

logger = logging.getLogger(__name__)


class ZebuMyntBroker(BrokerAdapter):
    """
    Strictly read-only Zebu MYNT (NorenOMS) broker adapter for Phases 2–3.
    Enforces READ_ONLY_MODE on all order execution methods.
    """

    def __init__(
        self,
        settings: Optional[Settings] = None,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.settings = settings or get_settings()
        self._http_client = http_client
        self.auth = ZebuAuthService(settings=self.settings, http_client=http_client)
        self.instruments = ZebuInstrumentManager(settings=self.settings, http_client=http_client)
        self.quote_cache = QuoteStateCache()
        self.hydrator = ZebuQuoteHydrator(
            self.quote_cache,
            settings=self.settings,
            http_client=http_client,
            max_concurrency=5,
        )
        self.ws_client = ZebuWebSocketClient(self.quote_cache, settings=self.settings)
        self.ws_client.set_hydrate_callback(self._hydrate_tokens_if_authenticated)
        self.drift_watcher = SpotDriftWatcher(
            strike_range=self.settings.scanner_strike_range,
            subscribe_fn=self._subscribe_only,
            unsubscribe_fn=self._unsubscribe_only,
            hydrate_fn=None,
        )
        self.history = ZebuHistoryClient(settings=self.settings, http_client=http_client)
        self.scanner = ScannerEngine(self.quote_cache)
        self._active_session: Optional[ZebuSession] = None
        self.active_option_contracts: list[InstrumentRecord] = []

    async def _subscribe_only(self, tokens: list[str]) -> None:
        await self.ws_client.subscribe(tokens)

    async def _unsubscribe_only(self, tokens: list[str]) -> None:
        await self.ws_client.unsubscribe(tokens)

    async def _hydrate_tokens_if_authenticated(self, tokens: list[str]) -> None:
        if self._active_session is None or not tokens:
            return
        await self.hydrator.fetch_initial_quotes(
            session=self._active_session,
            tokens=tokens,
        )

    def register_instruments_in_cache(self, records: list[InstrumentRecord]) -> None:
        for rec in records:
            if rec.option_type in ("CE", "PE") and rec.expiry_date is not None and rec.strike is not None:
                self.quote_cache.register_contract_meta(
                    exchange=rec.exchange,
                    token=rec.token,
                    underlying=rec.underlying,
                    expiry_date=rec.expiry_date,
                    strike=float(rec.strike),
                    option_type=rec.option_type,
                )
            elif rec.option_type is None:
                self.quote_cache.register_index_token(rec.underlying, rec.exchange, rec.token)

    def set_session(self, session: Optional[ZebuSession]) -> None:
        self._active_session = session

    def get_oauth_login_url(self, state: str) -> str:
        base = self.settings.zebu_base_url.rstrip("/")
        return (
            f"{base}/oauth/authorize"
            f"?client_id={self.settings.zebu_client_id}"
            f"&redirect_uri={self.settings.zebu_redirect_uri}"
            f"&state={state}"
        )

    async def exchange_code_for_token(self, code: str) -> dict[str, Any]:
        raise NotImplementedError("Use ZebuAuthService.login() for QuickAuth session login.")

    async def is_connected(self) -> bool:
        return self._active_session is not None

    async def get_expiries(self, underlying: str) -> list[date]:
        return []

    async def get_option_chain(
        self,
        underlying: str,
        expiry: date,
        spot_price: float,
    ) -> list[dict[str, Any]]:
        if self._active_session is None:
            raise BrokerNotConnectedError()
        return []

    async def get_quote(self, exchange: str, token: str) -> dict[str, Any]:
        if self._active_session is None:
            raise BrokerNotConnectedError()

        payload = {
            "uid": self._active_session.user_id,
            "exch": exchange.upper(),
            "token": token,
        }
        url = f"{self.settings.zebu_base_url.rstrip('/')}/GetQuotes"
        body = (
            f"jData={json.dumps(payload, separators=(',', ':'))}"
            f"&jKey={self._active_session.susertoken}"
        )
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        if self._http_client is not None:
            res = await self._http_client.post(url, content=body, headers=headers, timeout=10.0)
        else:
            async with httpx.AsyncClient(timeout=10.0) as client:
                res = await client.post(url, content=body, headers=headers)
        res.raise_for_status()
        data = dict(res.json())
        if data.get("stat") == "Ok":
            # Normalize GetQuotes snapshot into QuoteStateCache as a full tk snapshot
            normalized_pkt = {
                "t": "tk",
                "e": exchange.upper(),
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
            quote = self.quote_cache.apply_packet(normalized_pkt)
            if quote is not None:
                return quote.to_dict()
        return data

    async def start_stream(
        self,
        on_tick: Callable[[dict[str, Any]], Coroutine[Any, Any, None]],
    ) -> None:
        if self._active_session is None:
            raise BrokerNotConnectedError()
        await self.ws_client.start(
            user_id=self._active_session.user_id,
            account_id=self._active_session.account_id,
            susertoken=self._active_session.susertoken,
            on_tick=on_tick,
        )

    async def subscribe(self, tokens: list[str]) -> None:
        await self.ws_client.subscribe(tokens)

    async def unsubscribe(self, tokens: list[str]) -> None:
        await self.ws_client.unsubscribe(tokens)

    def _assert_execution_allowed(self) -> None:
        if self.settings.read_only_mode:
            logger.warning("Blocked broker order call: READ_ONLY_MODE is enabled.")
            raise ExecutionDisabledError()

    async def place_order(self, order_params: dict[str, Any]) -> dict[str, Any]:
        self._assert_execution_allowed()
        raise ExecutionDisabledError()

    async def modify_order(self, broker_order_id: str, params: dict[str, Any]) -> dict[str, Any]:
        self._assert_execution_allowed()
        raise ExecutionDisabledError()

    async def cancel_order(self, broker_order_id: str) -> dict[str, Any]:
        self._assert_execution_allowed()
        raise ExecutionDisabledError()

    async def get_order_book(self) -> list[dict[str, Any]]:
        if self._active_session is None:
            raise BrokerNotConnectedError()
        return []

    async def get_positions(self) -> list[dict[str, Any]]:
        if self._active_session is None:
            raise BrokerNotConnectedError()
        return []


zebu_broker = ZebuMyntBroker()
