from datetime import date, timedelta

import httpx
import pytest

from app.brokers.public_exchange_broker import PublicExchangeAdapter
from app.brokers.source_manager import MarketDataSourceManager
from app.brokers.zebu_broker import ZebuMyntBroker
from app.brokers.zebu_ws import QuoteStateCache
from app.core.config import Settings
from app.core.exceptions import ExecutionDisabledError


@pytest.mark.asyncio
async def test_public_adapter_read_only_blocks_orders() -> None:
    cache = QuoteStateCache()
    adapter = PublicExchangeAdapter(quote_cache=cache)

    with pytest.raises(ExecutionDisabledError):
        await adapter.place_order({"tradingsymbol": "NIFTY 26000 CE", "quantity": 75})

    with pytest.raises(ExecutionDisabledError):
        await adapter.modify_order("ORD1", {"price": 190.0})

    with pytest.raises(ExecutionDisabledError):
        await adapter.cancel_order("ORD1")


@pytest.mark.asyncio
async def test_nse_option_chain_parsing_and_atm_filter() -> None:
    exp1 = (date.today() + timedelta(days=4)).strftime("%d-%b-%Y")
    exp2 = (date.today() + timedelta(days=11)).strftime("%d-%b-%Y")

    # Build 7 NIFTY strikes (25850..26150) with spot=26010 -> ATM=26000
    nifty_rows = []
    for strike in (25850, 25900, 25950, 26000, 26050, 26100, 26150):
        nifty_rows.append(
            {
                "strikePrice": strike,
                "expiryDate": exp1,
                "CE": {
                    "lastPrice": 192.5 if strike == 26000 else 120.0,
                    "change": 12.5,
                    "pChange": 6.94,
                    "openInterest": 150000,
                    "changeinOpenInterest": 25000,
                    "totalTradedVolume": 82000,
                    "impliedVolatility": 13.4,
                    "bidprice": 192.0,
                    "askPrice": 193.0,
                    "bidQty": 750,
                    "askQty": 600,
                },
                "PE": {
                    "lastPrice": 188.0 if strike == 26000 else 110.0,
                    "change": -8.0,
                    "pChange": -4.08,
                    "openInterest": 180000,
                    "changeinOpenInterest": 30000,
                    "totalTradedVolume": 90000,
                    "impliedVolatility": 14.1,
                    "bidprice": 187.5,
                    "askPrice": 188.5,
                    "bidQty": 500,
                    "askQty": 450,
                },
            }
        )

    banknifty_rows = [
        {
            "strikePrice": 59400,
            "expiryDate": exp1,
            "CE": {
                "lastPrice": 391.0,
                "change": 15.0,
                "pChange": 3.99,
                "openInterest": 90000,
                "changeinOpenInterest": 10000,
                "totalTradedVolume": 40000,
                "impliedVolatility": 15.2,
                "bidprice": 390.5,
                "askPrice": 391.5,
                "bidQty": 300,
                "askQty": 300,
            },
            "PE": {
                "lastPrice": 388.0,
                "change": -12.0,
                "pChange": -3.0,
                "openInterest": 99000,
                "changeinOpenInterest": 12000,
                "totalTradedVolume": 44000,
                "impliedVolatility": 15.5,
                "bidprice": 387.5,
                "askPrice": 388.5,
                "bidQty": 300,
                "askQty": 300,
            },
        }
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        if "symbol=NIFTY" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "records": {
                        "underlyingValue": 26010.25,
                        "expiryDates": [exp1, exp2],
                        "data": nifty_rows,
                    }
                },
            )
        return httpx.Response(
            200,
            json={
                "records": {
                    "underlyingValue": 59420.5,
                    "expiryDates": [exp1],
                    "data": banknifty_rows,
                }
            },
        )

    cache = QuoteStateCache()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        adapter = PublicExchangeAdapter(quote_cache=cache, http_client=client)
        # strike_range=1 around ATM 26000 -> strikes {25950, 26000, 26050} (6 option quotes + 1 spot = 7)
        nifty_quotes = await adapter.fetch_nse_option_chain("NIFTY", strike_range=1)
        assert len(nifty_quotes) == 7

        spot_q = cache.get("NSE", "NIFTY")
        assert spot_q is not None
        assert spot_q.ltp == 26010.25

        exp_iso = (date.today() + timedelta(days=4)).isoformat()
        ce_atm = cache.get("NFO", f"NIFTY_{exp_iso}_26000_CE")
        assert ce_atm is not None
        assert ce_atm.ltp == 192.5
        assert ce_atm.open_interest == 150000
        assert ce_atm.prev_oi == 125000
        assert ce_atm.bid == 192.0
        assert ce_atm.ask == 193.0
        assert ce_atm.pcr_oi == 1.2

        # Far OTM 25850 must have been filtered out by ATM +/- 1
        assert cache.get("NFO", f"NIFTY_{exp_iso}_25850_CE") is None

        bn_quotes = await adapter.fetch_nse_option_chain("BANKNIFTY", strike_range=1)
        assert len(bn_quotes) == 3
        bn_spot = cache.get("NSE", "BANKNIFTY")
        assert bn_spot is not None and bn_spot.ltp == 59420.5


@pytest.mark.asyncio
async def test_bse_sensex_option_chain_parsing() -> None:
    exp = (date.today() + timedelta(days=5)).strftime("%d-%b-%Y")
    bse_payload = {
        "UlaValue": "85,620.50",
        "Expiry": exp,
        "Table": [
            {
                "Strike_Price": "85,500",
                "C_Last_Trd_Price": "392.00",
                "C_NetChange": "18.50",
                "C_Open_Interest": "45,000",
                "C_Vol_Traded": "12,000",
                "C_BidPrice": "391.50",
                "C_OfferPrice": "392.50",
                "P_Last_Trd_Price": "189.00",
                "P_NetChange": "-9.00",
                "P_Open_Interest": "54,000",
                "P_Vol_Traded": "15,000",
                "P_BidPrice": "188.50",
                "P_OfferPrice": "189.50",
            },
            {
                "Strike_Price": "85,600",
                "C_Last_Trd_Price": "295.00",
                "C_NetChange": "10.00",
                "C_Open_Interest": "60,000",
                "C_Vol_Traded": "18,000",
                "C_BidPrice": "294.50",
                "C_OfferPrice": "295.50",
                "P_Last_Trd_Price": "285.00",
                "P_NetChange": "-5.00",
                "P_Open_Interest": "66,000",
                "P_Vol_Traded": "20,000",
                "P_BidPrice": "284.50",
                "P_OfferPrice": "285.50",
            },
        ],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert "DerivOptionChain_IV" in str(request.url)
        return httpx.Response(200, json=bse_payload)

    cache = QuoteStateCache()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        adapter = PublicExchangeAdapter(quote_cache=cache, http_client=client)
        quotes = await adapter.fetch_bse_sensex_option_chain(strike_range=2)
        assert len(quotes) == 5  # 1 spot + 2 strikes * 2 sides

        spot = cache.get("BSE", "SENSEX")
        assert spot is not None and spot.ltp == 85620.5

        exp_iso = (date.today() + timedelta(days=5)).isoformat()
        ce_tok = f"SENSEX_{exp_iso}_85500_CE"
        ce = cache.get("BFO", ce_tok)
        assert ce is not None
        assert ce.ltp == 392.0
        assert ce.open_interest == 45000
        assert ce.bid == 391.5
        assert ce.ask == 392.5

        # Intraday chart history accumulates automatically for public tokens
        chart = adapter.get_chart_history(f"BFO|{ce_tok}")
        assert len(chart) >= 1
        assert chart[-1].ltp == 392.0


@pytest.mark.asyncio
async def test_auto_source_handoff_public_to_zebu_and_back() -> None:
    settings = Settings(data_source_mode="auto", public_poll_interval_sec=60.0)
    zebu = ZebuMyntBroker(settings=settings)

    # Mock client returning empty JSON so background poll doesn't hit live internet
    transport = httpx.MockTransport(lambda _req: httpx.Response(200, json={}))
    async with httpx.AsyncClient(transport=transport) as client:
        public_adapter = PublicExchangeAdapter(
            quote_cache=zebu.quote_cache,
            settings=settings,
            http_client=client,
        )
        manager = MarketDataSourceManager(
            zebu=zebu,
            public_adapter=public_adapter,
            settings=settings,
        )

        # 1. Startup with Zebu disconnected -> Public NSE/BSE feed active
        await manager.start(zebu_connected=False)
        status1 = manager.get_status(zebu_connected=False)
        assert status1.mode == "auto"
        assert status1.active_source == "public_nse_bse"
        assert status1.public_feed_active is True

        # 2. Zebu logs in -> seamlessly hands off to Zebu MYNT & pauses public poller
        status2 = await manager.on_zebu_connected()
        assert status2.active_source == "zebu_mynt"
        assert status2.zebu_connected is True
        assert status2.public_feed_active is False

        # 3. Zebu disconnects -> automatically reverts to Public NSE/BSE feed
        status3 = await manager.on_zebu_disconnected()
        assert status3.active_source == "public_nse_bse"
        assert status3.zebu_connected is False
        assert status3.public_feed_active is True

        await manager.stop()


@pytest.mark.asyncio
async def test_zebu_connect_hydrates_indices_and_atm_options_after_hours(tmp_path) -> None:
    from datetime import datetime, timezone
    import json
    from urllib.parse import unquote
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from app.brokers.zebu_auth import ZebuSession
    from app.database.base import Base
    from app.models.db_models import InstrumentRecord

    exp = date.today() + timedelta(days=4)
    db_file = tmp_path / "zebu_hydrate.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file.as_posix()}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    async with session_factory() as db:
        db.add_all(
            [
                InstrumentRecord(
                    exchange="NFO",
                    token="55001",
                    trading_symbol="NIFTY26DEC25650CE",
                    underlying="NIFTY",
                    expiry_date=exp,
                    strike=25650.0,
                    option_type="CE",
                    lot_size=75,
                    tick_size=0.05,
                ),
                InstrumentRecord(
                    exchange="NFO",
                    token="55002",
                    trading_symbol="NIFTY26DEC25650PE",
                    underlying="NIFTY",
                    expiry_date=exp,
                    strike=25650.0,
                    option_type="PE",
                    lot_size=75,
                    tick_size=0.05,
                ),
            ]
        )
        await db.commit()

    quote_map = {
        ("NSE", "26000"): {"stat": "Ok", "tsym": "Nifty 50", "lp": "25648.50", "c": "25500.00"},
        ("NSE", "26009"): {"stat": "Ok", "tsym": "Nifty Bank", "lp": "63275.70", "c": "63000.00"},
        ("BSE", "1"): {"stat": "Ok", "tsym": "SENSEX", "lp": "83367.37", "c": "83100.00"},
        ("NFO", "55001"): {
            "stat": "Ok",
            "tsym": "NIFTY26DEC25650CE",
            "lp": "193.20",
            "c": "180.00",
            "oi": "450000",
            "poi": "400000",
            "v": "90000",
        },
        ("NFO", "55002"): {
            "stat": "Ok",
            "tsym": "NIFTY26DEC25650PE",
            "lp": "188.50",
            "c": "195.00",
            "oi": "495000",
            "poi": "420000",
            "v": "95000",
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        body = request.content.decode("utf-8")
        jdata_raw = unquote(body.split("&")[0].removeprefix("jData="))
        jdata = json.loads(jdata_raw)
        resp = quote_map.get((jdata["exch"], jdata["token"]), {"stat": "Not_Ok"})
        return httpx.Response(200, json=resp)

    settings = Settings(data_source_mode="auto")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        zebu = ZebuMyntBroker(settings=settings, http_client=client)
        zebu.set_session(
            ZebuSession(
                user_id="Z12345",
                account_id="Z12345",
                susertoken="TOKEN_123",
                expires_at=datetime.now(timezone.utc) + timedelta(hours=6),
            )
        )
        manager = MarketDataSourceManager(zebu=zebu, settings=settings)

        async with session_factory() as db:
            summary = await manager.hydrate_and_subscribe_zebu(db, strike_range=10)

        assert summary["resolved_tokens"] == 5
        assert summary["hydrated_quotes"] == 5
        assert zebu.quote_cache.get("NSE", "26000").ltp == 25648.5
        assert zebu.quote_cache.get("NSE", "26009").ltp == 63275.7
        assert zebu.quote_cache.get("BSE", "1").ltp == 83367.37
        ce_q = zebu.quote_cache.get("NFO", "55001")
        assert ce_q is not None and ce_q.ltp == 193.2 and ce_q.open_interest == 450000
        assert ce_q.pcr_oi == 1.1

        # Verify exact tokens are queued/subscribed on Zebu WS touchline feed
        assert zebu.ws_client.active_subscriptions == {
            "NSE|26000",
            "NSE|26009",
            "BSE|1",
            "NFO|55001",
            "NFO|55002",
        }

    await engine.dispose()


@pytest.mark.asyncio
async def test_zebu_connect_zero_quotes_preserves_cache_and_falls_back_to_public(tmp_path) -> None:
    from datetime import datetime, timezone
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from app.brokers.zebu_auth import ZebuSession
    from app.database.base import Base

    db_file = tmp_path / "zebu_fallback.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file.as_posix()}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    # Mock Zebu GetQuotes returning Not_Ok (0 hydrated quotes)
    transport = httpx.MockTransport(lambda _req: httpx.Response(200, json={"stat": "Not_Ok"}))
    settings = Settings(data_source_mode="auto", public_poll_interval_sec=60.0)

    async with httpx.AsyncClient(transport=transport) as client:
        zebu = ZebuMyntBroker(settings=settings, http_client=client)
        zebu.set_session(
            ZebuSession(
                user_id="Z12345",
                account_id="Z12345",
                susertoken="TOKEN_123",
                expires_at=datetime.now(timezone.utc) + timedelta(hours=6),
            )
        )
        # Seed existing public NIFTY spot in QuoteStateCache
        zebu.quote_cache.apply_packet({"t": "tk", "e": "NSE", "tk": "NIFTY", "lp": "25648.50"})

        public_adapter = PublicExchangeAdapter(
            quote_cache=zebu.quote_cache,
            settings=settings,
            http_client=client,
        )
        manager = MarketDataSourceManager(zebu=zebu, public_adapter=public_adapter, settings=settings)

        async with session_factory() as db:
            status = await manager.on_zebu_connected(db=db)

        # Must NOT wipe QuoteStateCache and must stay on public_nse_bse fallback until Zebu quotes arrive
        assert zebu.quote_cache.get("NSE", "NIFTY").ltp == 25648.50
        assert status.mode == "auto"
        assert status.active_source == "public_nse_bse"
        assert status.public_feed_active is True

        await manager.stop()

    await engine.dispose()
