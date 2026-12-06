import logging
from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession

from app.brokers.public_exchange_broker import PublicExchangeAdapter
from app.brokers.zebu_broker import ZebuMyntBroker, zebu_broker
from app.brokers.zebu_instruments import to_subscription_tokens
from app.core.config import Settings, get_settings
from app.models.schemas import ActiveDataSource, DataSourceMode, IndexName, MarketSourceResponse
from app.services.scheduler import refresh_market_chain
from app.websocket.manager import ConnectionManager, ws_manager

logger = logging.getLogger(__name__)

CANONICAL_ZEBU_INDEX_TOKENS: dict[IndexName, tuple[str, str]] = {
    "NIFTY": ("NSE", "26000"),
    "BANKNIFTY": ("NSE", "26009"),
    "SENSEX": ("BSE", "1"),
}


def _normalize_mode(raw: str) -> DataSourceMode:
    lowered = (raw or "auto").strip().lower()
    if lowered in ("auto", "public", "zebu"):
        return lowered  # type: ignore[return-value]
    return "auto"


class MarketDataSourceManager:
    """
    Coordinates dual-source market data between PublicExchangeAdapter (zero-login NSE/BSE)
    and ZebuMyntBroker (authenticated MYNT NorenWS) while feeding the exact same
    QuoteStateCache, ScannerEngine, and /ws/stream hub.
    """

    def __init__(
        self,
        *,
        zebu: ZebuMyntBroker = zebu_broker,
        public_adapter: Optional[PublicExchangeAdapter] = None,
        settings: Optional[Settings] = None,
        broadcaster: Optional[ConnectionManager] = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.zebu = zebu
        self.broadcaster = broadcaster or ws_manager
        self.public_adapter = public_adapter or PublicExchangeAdapter(
            quote_cache=self.zebu.quote_cache,
            settings=self.settings,
            broadcaster=self.broadcaster,
        )
        self._mode: DataSourceMode = _normalize_mode(self.settings.data_source_mode)
        self._zebu_has_quotes: bool = False

    @property
    def mode(self) -> DataSourceMode:
        return self._mode

    def mark_zebu_quote_received(self) -> None:
        self._zebu_has_quotes = True

    def resolve_active_source(self, zebu_connected: bool) -> ActiveDataSource:
        if self._mode == "public":
            return "public_nse_bse"
        if self._mode == "zebu":
            return "zebu_mynt" if zebu_connected else "none"
        # "auto" mode: prefer Zebu once connected & hydrated/streaming; otherwise seamless public NSE/BSE fallback
        return "zebu_mynt" if (zebu_connected and self._zebu_has_quotes) else "public_nse_bse"

    def get_status(self, zebu_connected: bool) -> MarketSourceResponse:
        active = self.resolve_active_source(zebu_connected)
        return MarketSourceResponse(
            mode=self._mode,
            active_source=active,
            zebu_connected=zebu_connected,
            public_feed_active=self.public_adapter.is_running,
            last_public_poll_at=self.public_adapter.last_poll_at,
        )

    async def start(self, *, zebu_connected: bool = False) -> None:
        active = self.resolve_active_source(zebu_connected)
        if active == "public_nse_bse":
            await self.public_adapter.start_polling()
        logger.info("MarketDataSourceManager started (mode=%s, active=%s)", self._mode, active)

    async def stop(self) -> None:
        await self.public_adapter.stop_polling()

    async def set_mode(
        self,
        new_mode: DataSourceMode,
        *,
        zebu_connected: bool = False,
    ) -> MarketSourceResponse:
        prev_active = self.resolve_active_source(zebu_connected)
        self._mode = _normalize_mode(new_mode)
        next_active = self.resolve_active_source(zebu_connected)

        if next_active == "public_nse_bse":
            await self.public_adapter.start_polling()
        else:
            await self.public_adapter.stop_polling()

        if prev_active != next_active:
            logger.info("Switched active market data source: %s -> %s (QuoteStateCache preserved)", prev_active, next_active)

        status = self.get_status(zebu_connected)
        await self.broadcaster.broadcast("market_source", status.model_dump(mode="json"))
        return status

    async def hydrate_and_subscribe_zebu(
        self,
        db: AsyncSession,
        *,
        strike_range: int = 15,
        expiry_index: int = 0,
    ) -> dict[str, int]:
        """
        Immediately hydrate NIFTY (NSE|26000), BANKNIFTY (NSE|26009), SENSEX (BSE|1),
        and ATM +/- N CE/PE strikes via Zebu REST GetQuotes, subscribe those exact
        tokens on Zebu's WebSocket touchline feed, and broadcast to /ws/stream.
        """
        session = self.zebu._active_session
        if session is None:
            session = await self.zebu.auth.get_active_session(db)
            self.zebu.set_session(session)
        if session is None:
            logger.warning("Skipping Zebu hydration: no active authenticated session.")
            return {"resolved_tokens": 0, "hydrated_quotes": 0}

        # 1. Resolve canonical index tokens (preferring instruments_cache if present)
        index_tokens: dict[IndexName, str] = {}
        for idx, (default_exch, default_tok) in CANONICAL_ZEBU_INDEX_TOKENS.items():
            inst = await self.zebu.instruments.get_index_instrument(db, idx)
            exch = inst.exchange if inst is not None else default_exch
            tok = inst.token if inst is not None else default_tok
            self.zebu.quote_cache.register_index_token(idx, exch, tok)
            index_tokens[idx] = f"{exch}|{tok}"

        idx_token_list = list(index_tokens.values())
        hydrated_indices = await self.zebu.hydrator.fetch_initial_quotes(
            session=session,
            tokens=idx_token_list,
        )

        # 2. Resolve ATM +/- strike_range CE/PE tokens for the selected expiry (0, 1, or 2)
        option_records = []
        for idx, idx_key in index_tokens.items():
            spot_quote = self.zebu.quote_cache.get_by_token(idx_key)
            if spot_quote is None or spot_quote.ltp is None or spot_quote.ltp <= 0:
                continue
            expiries = await self.zebu.instruments.get_expiries(db, idx, limit=3)
            target_expiry = (
                expiries[min(max(0, expiry_index), len(expiries) - 1)]
                if expiries
                else None
            )
            chain = await self.zebu.instruments.get_option_chain_from_cache(
                db,
                underlying=idx,
                spot_price=spot_quote.ltp,
                expiry_date=target_expiry,
                strike_range=strike_range,
            )
            option_records.extend(chain)

        if option_records:
            self.zebu.active_option_contracts = list(option_records)
            self.zebu.register_instruments_in_cache(option_records)

        option_tokens = to_subscription_tokens(option_records)
        hydrated_options = (
            await self.zebu.hydrator.fetch_initial_quotes(
                session=session,
                tokens=option_tokens,
            )
            if option_tokens
            else []
        )

        # Recompute full-chain PCR for each underlying after batch hydration
        for idx in CANONICAL_ZEBU_INDEX_TOKENS:
            self.zebu.quote_cache.refresh_pcr_for_underlying(idx)

        # 3. Subscribe those exact tokens on Zebu's WebSocket touchline feed for seamless 09:15 IST handoff
        all_tokens = [*idx_token_list, *option_tokens]
        await self.zebu.ws_client.subscribe(all_tokens, depth=False, hydrate=False)

        all_hydrated = [*hydrated_indices, *hydrated_options]
        logger.info(
            "Zebu connect hydration complete: resolved_tokens=%d (indices=%d, options=%d), hydrated_quotes=%d",
            len(all_tokens),
            len(idx_token_list),
            len(option_tokens),
            len(all_hydrated),
        )

        if all_hydrated:
            await self.broadcaster.broadcast(
                "option_ltp",
                {"quotes": [q.to_dict() for q in all_hydrated]},
            )

        return {
            "resolved_tokens": len(all_tokens),
            "hydrated_quotes": len(all_hydrated),
        }

    async def on_zebu_connected(
        self,
        db: Optional[AsyncSession] = None,
        *,
        strike_range: int = 10,
    ) -> MarketSourceResponse:
        # Default to auto mode on Zebu connect unless explicitly forced to zebu-only
        if self._mode == "public":
            self._mode = "auto"

        if db is not None:
            summary = await self.hydrate_and_subscribe_zebu(db, strike_range=strike_range)
            self._zebu_has_quotes = summary["hydrated_quotes"] > 0
        else:
            self._zebu_has_quotes = True

        if self._mode == "auto":
            if self._zebu_has_quotes:
                await self.public_adapter.stop_polling()
                logger.info(
                    "Auto mode: handed off market data from Public NSE/BSE to Zebu MYNT (QuoteStateCache preserved)"
                )
            else:
                if not self.public_adapter.is_running:
                    await self.public_adapter.start_polling()
                logger.warning(
                    "Auto mode: Zebu returned 0 hydrated quotes; keeping Public NSE/BSE feed active until Zebu quotes arrive"
                )

        status = self.get_status(zebu_connected=True)
        await self.broadcaster.broadcast("market_source", status.model_dump(mode="json"))
        return status

    async def on_zebu_disconnected(self) -> MarketSourceResponse:
        self._zebu_has_quotes = False
        if self._mode == "auto":
            await self.public_adapter.start_polling()
            logger.info("Auto mode: Zebu disconnected; reverted to Public NSE/BSE feed (QuoteStateCache preserved)")
        status = self.get_status(zebu_connected=False)
        await self.broadcaster.broadcast("market_source", status.model_dump(mode="json"))
        return status

    async def refresh_active_source(
        self,
        db: AsyncSession,
        *,
        zebu_connected: bool,
        force_sync: bool = True,
    ) -> dict[str, int | bool | str]:
        active = self.resolve_active_source(zebu_connected)
        if active == "public_nse_bse":
            quotes = await self.public_adapter.poll_once()
            return {
                "active_source": active,
                "synced_instruments": len(self.public_adapter.get_cached_contracts()),
                "hydrated_quotes": len(quotes),
                "session_valid": zebu_connected,
            }
        res = await refresh_market_chain(db, broker=self.zebu, force_sync=force_sync)
        return {"active_source": active, **res}


source_manager = MarketDataSourceManager()
