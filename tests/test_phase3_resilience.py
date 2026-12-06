from datetime import date, datetime, timedelta, timezone
import json

import httpx
import pytest

from app.brokers.greeks import compute_black76_greeks
from app.brokers.zebu_auth import IST, ZebuSession
from app.brokers.zebu_instruments import ParsedInstrument
from app.brokers.zebu_quotes import ZebuQuoteHydrator
from app.brokers.zebu_ws import QuoteStateCache, SpotDriftWatcher, ZebuWebSocketClient
from app.services.scheduler import PreMarketScheduler


class _FakeWebSocket:
    def __init__(self) -> None:
        self.sent: list[dict[str, str]] = []

    async def send(self, payload: str) -> None:
        self.sent.append(json.loads(payload))


@pytest.mark.asyncio
async def test_chunked_ws_subscriptions() -> None:
    cache = QuoteStateCache()
    ws_client = ZebuWebSocketClient(
        cache,
        chunk_size=50,
        chunk_delay_sec=0.0,
        max_subscriptions=250,
    )
    fake_ws = _FakeWebSocket()
    ws_client._ws = fake_ws
    ws_client._connected = True

    tokens_130 = [f"NFO|{50000 + i}" for i in range(130)]
    added = await ws_client.subscribe(tokens_130, depth=False)
    assert len(added) == 130

    # Verify 130 tokens were split into 3 frames: 50, 50, 30
    t_frames = [f for f in fake_ws.sent if f["t"] == "t"]
    assert len(t_frames) == 3
    frame_sizes = [len(f["k"].split("#")) for f in t_frames]
    assert frame_sizes == [50, 50, 30]

    # Verify hard cap enforcement (250 total max -> only 120 more allowed out of 150 requested)
    tokens_more = [f"NFO|{60000 + i}" for i in range(150)]
    added_more = await ws_client.subscribe(tokens_more, depth=False)
    assert len(added_more) == 120
    assert len(ws_client.active_subscriptions) == 250


@pytest.mark.asyncio
async def test_spot_drift_triggers_resubscription() -> None:
    exp = date.today() + timedelta(days=4)
    contracts: list[ParsedInstrument] = []
    tok = 70000
    for strike in range(25700, 26550, 50):
        for side in ("CE", "PE"):
            tok += 1
            contracts.append(
                ParsedInstrument(
                    exchange="NFO",
                    token=str(tok),
                    trading_symbol=f"NIFTY{strike}{side}",
                    underlying="NIFTY",
                    expiry_date=exp,
                    strike=float(strike),
                    option_type=side,
                    lot_size=65,
                    tick_size=0.05,
                )
            )

    sub_log: list[list[str]] = []
    unsub_log: list[list[str]] = []
    hydrated_log: list[list[str]] = []

    async def fake_sub(tokens: list[str]) -> None:
        sub_log.append(tokens)

    async def fake_unsub(tokens: list[str]) -> None:
        unsub_log.append(tokens)

    async def fake_hydrate(tokens: list[str]) -> None:
        hydrated_log.append(tokens)

    watcher = SpotDriftWatcher(
        strike_range=2,
        subscribe_fn=fake_sub,
        unsubscribe_fn=fake_unsub,
        hydrate_fn=fake_hydrate,
    )

    # Initial spot 26000 -> ATM 26000, window {25900, 25950, 26000, 26050, 26100} (10 contracts)
    added1, removed1 = await watcher.on_spot_update(
        underlying="NIFTY",
        spot_price=26000.0,
        contracts=contracts,
        expiry_date=exp,
    )
    assert len(added1) == 10
    assert removed1 == []
    assert len(hydrated_log) == 1

    # Small move (+20 pts) stays on ATM 26000 -> no resubscription
    added_noop, removed_noop = await watcher.on_spot_update(
        underlying="NIFTY",
        spot_price=26020.0,
        contracts=contracts,
        expiry_date=exp,
    )
    assert added_noop == []
    assert removed_noop == []

    # Spot moves +150 pts to 26150 -> ATM 26150, window {26050, 26100, 26150, 26200, 26250}
    # Drops {25900, 25950, 26000} (6 contracts) and adds {26150, 26200, 26250} (6 contracts)
    added2, removed2 = await watcher.on_spot_update(
        underlying="NIFTY",
        spot_price=26150.0,
        contracts=contracts,
        expiry_date=exp,
    )
    assert len(added2) == 6
    assert len(removed2) == 6
    assert len(sub_log) == 2
    assert len(unsub_log) == 1
    assert len(hydrated_log) == 2


@pytest.mark.asyncio
async def test_cold_start_getquotes_hydration_and_poi_preservation() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url).endswith("/GetQuotes")
        return httpx.Response(
            200,
            json={
                "stat": "Ok",
                "tsym": "NIFTY26DEC26000CE",
                "lp": "190.50",
                "o": "182.00",
                "h": "195.00",
                "l": "179.00",
                "c": "185.00",
                "v": "95000",
                "oi": "480000",
                "poi": "420000",
                "bp1": "190.25",
                "sp1": "190.75",
                "bq1": "650",
                "sq1": "520",
            },
        )

    cache = QuoteStateCache()
    session = ZebuSession(
        user_id="Z12345",
        account_id="Z12345",
        susertoken="TOKEN_ABC",
        expires_at=datetime.now(timezone.utc) + timedelta(hours=6),
    )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        hydrator = ZebuQuoteHydrator(cache, http_client=client, max_concurrency=5)
        hydrated = await hydrator.fetch_initial_quotes(session=session, tokens=["NFO|55123"])
        assert len(hydrated) == 1
        assert hydrated[0].prev_oi == 420000
        assert hydrated[0].prev_close == 185.00
        assert hydrated[0].oi_change == 60000

    # Subsequent WS delta packet sends poi="0" -> must NOT wipe valid cached prev_oi=420000
    updated = cache.apply_packet(
        {
            "t": "tf",
            "e": "NFO",
            "tk": "55123",
            "lp": "194.00",
            "oi": "490000",
            "poi": "0",
        }
    )
    assert updated is not None
    assert updated.ltp == 194.00
    assert updated.prev_oi == 420000
    assert updated.oi_change == 70000
    assert updated.prev_close == 185.00


def test_black76_iv_and_greeks_accuracy() -> None:
    now = datetime(2026, 12, 3, 10, 0, 0, tzinfo=IST)
    expiry = date(2026, 12, 10)  # ~7.23 days to expiry

    # Realistic ATM Nifty CE & PE (~15% IV at spot=26000, strike=26000 -> ~218 premium)
    ce = compute_black76_greeks(
        spot=26000.0,
        strike=26000.0,
        expiry_date=expiry,
        option_type="CE",
        ltp=218.0,
        bid=217.5,
        ask=218.5,
        now=now,
    )
    assert ce.iv is not None and 10.0 <= ce.iv <= 20.0
    assert ce.delta is not None and 0.45 <= ce.delta <= 0.55
    assert ce.gamma is not None and ce.gamma > 0
    assert ce.theta is not None and ce.theta < 0
    assert ce.vega is not None and ce.vega > 0

    pe = compute_black76_greeks(
        spot=26000.0,
        strike=26000.0,
        expiry_date=expiry,
        option_type="PE",
        ltp=218.0,
        bid=217.5,
        ask=218.5,
        now=now,
    )
    assert pe.iv is not None and 10.0 <= pe.iv <= 20.0
    assert pe.delta is not None and -0.55 <= pe.delta <= -0.45

    # Verify QuoteStateCache enriches quotes with Greeks, PCR, and last_tick_age_ms
    cache = QuoteStateCache()
    cache.register_index_token("NIFTY", "NSE", "26000")
    cache.register_contract_meta(
        exchange="NFO",
        token="80001",
        underlying="NIFTY",
        expiry_date=date.today() + timedelta(days=7),
        strike=26000.0,
        option_type="CE",
    )
    cache.register_contract_meta(
        exchange="NFO",
        token="80002",
        underlying="NIFTY",
        expiry_date=date.today() + timedelta(days=7),
        strike=26000.0,
        option_type="PE",
    )
    cache.apply_packet({"t": "tk", "e": "NSE", "tk": "26000", "lp": "26000.0"})
    cache.apply_packet({"t": "tk", "e": "NFO", "tk": "80001", "lp": "218.0", "oi": "100000", "v": "50000"})
    q_pe = cache.apply_packet({"t": "tk", "e": "NFO", "tk": "80002", "lp": "218.0", "oi": "125000", "v": "60000"})
    assert q_pe is not None
    assert q_pe.pcr_oi == 1.25
    assert q_pe.pcr_volume == 1.2
    payload = q_pe.to_dict()
    assert payload["iv"] is not None
    assert payload["delta"] is not None
    assert payload["theta"] is not None
    assert payload["pcr_oi"] == 1.25
    assert isinstance(payload["last_tick_age_ms"], int)


def test_pre_market_scheduler_weekday_window() -> None:
    scheduler = PreMarketScheduler()
    # Wednesday 08:44 IST -> False
    assert scheduler.should_run_reset(datetime(2026, 12, 2, 8, 44, 0, tzinfo=IST)) is False
    # Wednesday 08:45 IST -> True
    assert scheduler.should_run_reset(datetime(2026, 12, 2, 8, 45, 0, tzinfo=IST)) is True
    # Saturday 09:00 IST -> False
    assert scheduler.should_run_reset(datetime(2026, 12, 5, 9, 0, 0, tzinfo=IST)) is False
