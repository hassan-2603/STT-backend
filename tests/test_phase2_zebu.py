import asyncio
from datetime import date, datetime, timedelta, timezone
import io
import json
from pathlib import Path
from urllib.parse import unquote
import zipfile

from cryptography.fernet import Fernet
import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.brokers.zebu_auth import IST, ZebuAuthService, sha256_hex
from app.brokers.zebu_broker import ZebuMyntBroker
from app.brokers.zebu_history import ZebuHistoryClient, normalize_tpseries_bars
from app.brokers.zebu_instruments import (
    extract_zip_text,
    parse_nfo_symbols_csv,
    parse_nse_symbols_csv,
    resolve_atm_strikes,
    to_subscription_tokens,
)
from app.brokers.zebu_ws import QuoteStateCache
from app.core.config import Settings
from app.core.exceptions import ExecutionDisabledError
from app.core.security import SecretVault
from app.database.base import Base
from app.models.db_models import BrokerAccount, InstrumentRecord
from app.models.schemas import ScannerConfigSchema
from app.strategies.scanner_engine import ScannerEngine


@pytest.mark.asyncio
async def test_read_only_lock_blocks_orders() -> None:
    settings = Settings(read_only_mode=True)
    broker = ZebuMyntBroker(settings=settings)

    with pytest.raises(ExecutionDisabledError):
        await broker.place_order({"tradingsymbol": "NIFTY26DEC26000CE", "quantity": 65})

    with pytest.raises(ExecutionDisabledError):
        await broker.modify_order("ORD123", {"price": 190.0})

    with pytest.raises(ExecutionDisabledError):
        await broker.cancel_order("ORD123")


@pytest.mark.asyncio
async def test_zebu_auth_encrypts_token(tmp_path: Path) -> None:
    captured: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["body"] = request.content.decode("utf-8")
        return httpx.Response(
            200,
            json={
                "stat": "Ok",
                "susertoken": "SUPER_SECRET_SESSION_TOKEN_999",
                "actid": "Z12345",
            },
        )

    transport = httpx.MockTransport(handler)
    fernet_key = Fernet.generate_key().decode("utf-8")
    settings = Settings(
        zebu_base_url="https://go.mynt.in/NorenWClientTP",
        app_encryption_key=fernet_key,
    )
    vault = SecretVault(fernet_key)

    db_file = tmp_path / "auth_test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file.as_posix()}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    async with httpx.AsyncClient(transport=transport) as http_client:
        auth = ZebuAuthService(settings=settings, vault=vault, http_client=http_client)
        async with session_factory() as db:
            account = await auth.login(
                db,
                user_id="Z12345",
                password="MyPassword!123",
                factor2="654321",
                vendor_code="Z12345_U",
                api_secret="MY_API_SECRET",
            )

            # Verify SHA-256 request signing
            assert captured["url"].endswith("/QuickAuth")
            raw_jdata = unquote(captured["body"].removeprefix("jData="))
            sent_payload = json.loads(raw_jdata)
            assert sent_payload["uid"] == "Z12345"
            assert sent_payload["pwd"] == sha256_hex("MyPassword!123")
            assert sent_payload["appkey"] == sha256_hex("Z12345|MY_API_SECRET")
            assert sent_payload["factor2"] == "654321"

            # Verify encrypted storage in SQLite (raw token must NOT appear in DB column)
            res = await db.execute(select(BrokerAccount).limit(1))
            stored = res.scalar_one()
            assert stored.is_connected is True
            assert stored.encrypted_access_token is not None
            assert "SUPER_SECRET_SESSION_TOKEN_999" not in stored.encrypted_access_token
            assert stored.user_id_masked == "Z1**45"
            assert stored.token_expires_at is not None

            # Verify server-side decryption succeeds
            active = await auth.get_active_session(db)
            assert active is not None
            assert active.susertoken == "SUPER_SECRET_SESSION_TOKEN_999"
            assert active.user_id == "Z12345"
            assert account.id == stored.id

    await engine.dispose()


def test_instrument_master_parsing_and_atm_selection() -> None:
    nse_csv = (
        "Exchange,Token,LotSize,Symbol,TradingSymbol,Instrument,TickSize\n"
        "NSE,26000,1,Nifty 50,Nifty 50,INDEX,0.05\n"
        "NSE,26009,1,Nifty Bank,Nifty Bank,INDEX,0.05\n"
        "NSE,26037,1,Nifty Fin Service,Nifty Fin Service,INDEX,0.05\n"
    )
    # Test zip extraction helper
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("NSE_symbols.txt", nse_csv)
    extracted = extract_zip_text(buf.getvalue())
    nse_parsed = parse_nse_symbols_csv(extracted)
    assert {i.underlying: i.token for i in nse_parsed} == {
        "NIFTY": "26000",
        "BANKNIFTY": "26009",
        "FINNIFTY": "26037",
    }

    near_exp = date.today() + timedelta(days=5)
    far_exp = date.today() + timedelta(days=12)
    near_str = near_exp.strftime("%d-%b-%Y").upper()
    far_str = far_exp.strftime("%d-%b-%Y").upper()

    rows = [
        "Exchange,Token,LotSize,Symbol,TradingSymbol,Expiry,Instrument,OptionType,StrikePrice,TickSize"
    ]
    token_num = 50000
    for strike in (25900, 25950, 26000, 26050, 26100, 26150, 26200):
        for opt in ("CE", "PE"):
            token_num += 1
            rows.append(
                f"NFO,{token_num},65,NIFTY,NIFTY{near_str}{strike}{opt},{near_str},OPTIDX,{opt},{strike},0.05"
            )
            token_num += 1
            rows.append(
                f"NFO,{token_num},65,NIFTY,NIFTY{far_str}{strike}{opt},{far_str},OPTIDX,{opt},{strike},0.05"
            )

    nfo_parsed = parse_nfo_symbols_csv("\n".join(rows), allowed_underlyings={"NIFTY"})
    assert len(nfo_parsed) == 28

    # Spot 26040 -> nearest ATM strike is 26050; range=1 -> strikes {26000, 26050, 26100} (6 contracts)
    selected = resolve_atm_strikes(
        nfo_parsed,
        underlying="NIFTY",
        spot_price=26040.0,
        strike_range=1,
    )
    assert len(selected) == 6
    assert {c.expiry_date for c in selected} == {near_exp}
    assert sorted({c.strike for c in selected}) == [26000.0, 26050.0, 26100.0]

    sub_tokens = to_subscription_tokens(selected)
    assert len(sub_tokens) == 6
    assert all(t.startswith("NFO|") for t in sub_tokens)


def test_ws_delta_merge_preserves_fields() -> None:
    cache = QuoteStateCache()

    # Initial full touchline snapshot (tk)
    full = cache.apply_packet(
        {
            "t": "tk",
            "e": "NFO",
            "tk": "55123",
            "ts": "NIFTY26DEC26050CE",
            "lp": "192.50",
            "o": "180.00",
            "h": "198.00",
            "l": "175.00",
            "c": "185.00",
            "v": "120000",
            "oi": "500000",
            "poi": "400000",
            "bp1": "192.00",
            "sp1": "193.00",
            "bq1": "650",
            "sq1": "520",
            "ft": "1764750000",
        }
    )
    assert full is not None
    assert full.ltp == 192.50
    assert full.open_interest == 500000
    assert full.oi_change == 100000
    assert full.oi_change_pct == 25.0
    assert full.bid == 192.00
    assert full.ask == 193.00
    assert full.bid_ask_spread == 1.0

    # Incremental delta update (tf) updating ONLY lp and v
    delta = cache.apply_packet(
        {
            "t": "tf",
            "e": "NFO",
            "tk": "55123",
            "lp": "195.00",
            "v": "125500",
        }
    )
    assert delta is not None
    assert delta.ltp == 195.00
    assert delta.volume == 125500
    # Untouched fields must be preserved accurately
    assert delta.open == 180.00
    assert delta.high == 198.00
    assert delta.low == 175.00
    assert delta.prev_close == 185.00
    assert delta.open_interest == 500000
    assert delta.prev_oi == 400000
    assert delta.bid == 192.00
    assert delta.ask == 193.00
    assert delta.bid_qty == 650
    assert delta.ask_qty == 520
    assert delta.change == 10.0


def test_tpseries_chart_sorting_and_normalization() -> None:
    # Reverse-chronological raw bars as returned by Zebu TPSeries
    raw_bars = [
        {
            "stat": "Ok",
            "time": "03-12-2026 09:17:00",
            "into": "191.00",
            "inth": "194.50",
            "intl": "190.50",
            "intc": "193.25",
            "intv": "8400",
        },
        {
            "stat": "Ok",
            "time": "03-12-2026 09:15:00",
            "into": "185.00",
            "inth": "190.00",
            "intl": "184.00",
            "intc": "189.50",
            "intv": "12000",
        },
        {
            "stat": "Ok",
            "time": "03-12-2026 09:16:00",
            "into": "189.50",
            "inth": "192.00",
            "intl": "189.00",
            "intc": "191.00",
            "intv": "9600",
        },
    ]

    # Live forming candle for 09:18 IST
    forming_ts = datetime(2026, 12, 3, 9, 18, 0, tzinfo=IST).astimezone(timezone.utc)
    forming = {
        "ts": forming_ts,
        "open": 193.25,
        "high": 196.00,
        "low": 193.00,
        "close": 195.50,
        "ltp": 195.50,
        "volume": 2100,
    }

    points = normalize_tpseries_bars(raw_bars, forming_candle=forming)
    assert len(points) == 4
    # Strictly ascending timestamps
    assert [p.ts for p in points] == sorted(p.ts for p in points)
    # Numeric OHLCV values preserved
    assert points[0].open == 185.00
    assert points[0].ltp == 189.50
    assert points[0].volume == 12000
    assert points[-1].ts == forming_ts
    assert points[-1].ltp == 195.50
    assert points[-1].high == 196.00


def test_scanner_engine_buffer_and_hold_timer() -> None:
    cache = QuoteStateCache()
    engine = ScannerEngine(cache)
    exp = date.today() + timedelta(days=3)
    contract = InstrumentRecord(
        exchange="NFO",
        token="77001",
        trading_symbol="NIFTY26DEC26000CE",
        underlying="NIFTY",
        expiry_date=exp,
        strike=26000.0,
        option_type="CE",
        lot_size=65,
        tick_size=0.05,
    )
    cfg = ScannerConfigSchema(targets=(390.0, 190.0, 90.0), buffer=5.0, hold_seconds=60, active_expiry_index=0)

    # Tick inside 190 +/- 5 buffer
    cache.apply_packet({"t": "tk", "e": "NFO", "tk": "77001", "lp": "192.00"})
    cells = engine.evaluate(
        config=cfg,
        expiries_by_index={"NIFTY": [exp], "BANKNIFTY": [], "SENSEX": []},
        contracts=[contract],
        now_ts=1000.0,
    )
    nifty_190_ce = next(
        c for c in cells if c.index == "NIFTY" and c.target_index == 1 and c.option_type == "CE"
    )
    assert nifty_190_ce.status == "IN_BUFFER"
    assert nifty_190_ce.strike == 26000.0
    assert nifty_190_ce.ltp == 192.00

    # Tick leaves buffer -> transitions to HELD for 60s
    cache.apply_packet({"t": "tf", "e": "NFO", "tk": "77001", "lp": "205.00"})
    cells_held = engine.evaluate(
        config=cfg,
        expiries_by_index={"NIFTY": [exp], "BANKNIFTY": [], "SENSEX": []},
        contracts=[contract],
        now_ts=1020.0,
    )
    held_cell = next(
        c for c in cells_held if c.index == "NIFTY" and c.target_index == 1 and c.option_type == "CE"
    )
    assert held_cell.status == "HELD"
    assert held_cell.hold_remaining_sec == 40

    # After hold_seconds elapse -> slot clears to EMPTY
    cells_cleared = engine.evaluate(
        config=cfg,
        expiries_by_index={"NIFTY": [exp], "BANKNIFTY": [], "SENSEX": []},
        contracts=[contract],
        now_ts=1065.0,
    )
    cleared_cell = next(
        c for c in cells_cleared if c.index == "NIFTY" and c.target_index == 1 and c.option_type == "CE"
    )
    assert cleared_cell.status == "EMPTY"
