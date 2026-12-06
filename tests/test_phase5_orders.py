from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
from urllib.parse import unquote

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.brokers.zebu_auth import ZebuSession
from app.brokers.zebu_broker import ZebuMyntBroker
from app.brokers.zebu_orders import ZebuOrderClient
from app.core.config import Settings
from app.core.exceptions import AppError
from app.database.base import Base
from app.models.db_models import TradeAuditRecord
from app.services.order_manager import OrderManager, SebiOrderRateLimiter


def _make_session() -> ZebuSession:
    return ZebuSession(
        user_id="Z12345",
        account_id="Z12345",
        susertoken="TOKEN_LIVE_999",
        expires_at=datetime.now(timezone.utc) + timedelta(hours=6),
    )


@pytest.mark.asyncio
async def test_zebu_place_modify_cancel_and_books() -> None:
    calls: list[tuple[str, dict]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        ep = request.url.path.rsplit("/", 1)[-1]
        raw_body = request.content.decode("utf-8")
        jdata_str = unquote(raw_body.split("&")[0].removeprefix("jData="))
        jdata = json.loads(jdata_str)
        calls.append((ep, jdata))

        if ep == "PlaceOrder":
            return httpx.Response(200, json={"stat": "Ok", "norenordno": "26120600001234"})
        if ep == "SingleOrdHist":
            return httpx.Response(
                200,
                json=[{"status": "COMPLETE", "avgprc": "191.50", "fillshares": "65", "rejreason": ""}],
            )
        if ep == "ModifyOrder":
            return httpx.Response(200, json={"stat": "Ok", "result": "26120600001234"})
        if ep == "CancelOrder":
            return httpx.Response(200, json={"stat": "Ok", "result": "26120600001234"})
        if ep == "OrderBook":
            return httpx.Response(
                200,
                json=[
                    {
                        "norenordno": "26120600001234",
                        "tsym": "NIFTY08DEC26C25650",
                        "exch": "NFO",
                        "trantype": "B",
                        "prd": "M",
                        "prctyp": "LMT",
                        "qty": "65",
                        "fillshares": "65",
                        "prc": "192.00",
                        "avgprc": "191.50",
                        "status": "COMPLETE",
                        "rejreason": "",
                        "norentm": "10:15:02 06-12-2026",
                    }
                ],
            )
        if ep == "PositionBook":
            return httpx.Response(
                200,
                json=[
                    {
                        "tsym": "NIFTY08DEC26C25650",
                        "exch": "NFO",
                        "prd": "M",
                        "token": "55001",
                        "netqty": "65",
                        "ls": "65",
                        "netavgprc": "191.50",
                        "lp": "198.00",
                        "urmtom": "422.50",
                        "rpnl": "0.00",
                    }
                ],
            )
        if ep == "Limits":
            return httpx.Response(
                200,
                json={"stat": "Ok", "cash": "250000.00", "marginused": "15000.00", "payin": "0", "payout": "0"},
            )
        return httpx.Response(200, json=[])

    session = _make_session()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = ZebuOrderClient(http_client=http)

        # PlaceOrder (LMT, exact lot multiple 65)
        placed = await client.place_order(
            session=session,
            exchange="NFO",
            tsym="NIFTY08DEC26C25650",
            trantype="B",
            prd="M",
            prctyp="LMT",
            qty=65,
            lot_size=65,
            prc=192.02,
            tick_size=0.05,
        )
        assert placed.ok is True
        assert placed.norenordno == "26120600001234"
        assert placed.status == "COMPLETE"
        assert placed.avgprc == 191.50
        assert calls[0][0] == "PlaceOrder"
        assert calls[0][1]["prc"] == "192.00"  # rounded to 0.05 tick size
        assert calls[0][1]["ordersource"] == "API"

        # ModifyOrder
        mod = await client.modify_order(
            session=session,
            norenordno="26120600001234",
            exchange="NFO",
            tsym="NIFTY08DEC26C25650",
            qty=65,
            prctyp="LMT",
            prc=193.00,
            lot_size=65,
        )
        assert mod.ok is True
        assert mod.status == "MODIFIED"

        # CancelOrder
        can = await client.cancel_order(session=session, norenordno="26120600001234")
        assert can.ok is True
        assert can.status == "CANCELLED"

        # OrderBook, PositionBook, Limits
        orders = await client.get_order_book(session=session)
        assert len(orders) == 1 and orders[0]["norenordno"] == "26120600001234"

        positions = await client.get_positions(session=session)
        assert len(positions) == 1 and positions[0]["netqty"] == 65 and positions[0]["urmtom"] == 422.50

        limits = await client.get_limits(session=session)
        assert limits["available_margin"] == 235000.0


@pytest.mark.asyncio
async def test_zebu_place_order_surfaces_exchange_rejection() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        ep = request.url.path.rsplit("/", 1)[-1]
        if ep == "PlaceOrder":
            return httpx.Response(200, json={"stat": "Ok", "norenordno": "26120600009999"})
        if ep == "SingleOrdHist":
            return httpx.Response(
                200,
                json=[{"status": "REJECTED", "rejreason": "RMS:Margin Exceeds, Required: 25000, Available: 5000"}],
            )
        return httpx.Response(200, json=[])

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = ZebuOrderClient(http_client=http)
        res = await client.place_order(
            session=_make_session(),
            exchange="NFO",
            tsym="NIFTY08DEC26C25650",
            trantype="B",
            prd="M",
            prctyp="MKT",
            qty=65,
            lot_size=65,
        )
        assert res.ok is False
        assert res.status == "REJECTED"
        assert "Margin Exceeds" in (res.rejreason or "")


@pytest.mark.asyncio
async def test_lot_size_validation_and_sebi_rate_limiter() -> None:
    client = ZebuOrderClient()
    with pytest.raises(AppError) as exc_info:
        await client.place_order(
            session=_make_session(),
            exchange="NFO",
            tsym="NIFTY08DEC26C25650",
            trantype="B",
            prd="M",
            prctyp="MKT",
            qty=70,  # NOT a multiple of 65!
            lot_size=65,
        )
    assert exc_info.value.code == "invalid_lot_multiple"

    limiter = SebiOrderRateLimiter(max_orders_per_sec=3.0)
    await limiter.acquire()
    await limiter.acquire()
    await limiter.acquire()
    with pytest.raises(AppError) as rl_exc:
        await limiter.acquire()
    assert rl_exc.value.status_code == 429
    assert rl_exc.value.code == "sebi_rate_limit_exceeded"


@pytest.mark.asyncio
async def test_paper_order_lifecycle_and_trade_audit(tmp_path: Path) -> None:
    db_file = tmp_path / "orders_test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file.as_posix()}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    settings = Settings(max_order_lots=10)
    broker = ZebuMyntBroker(settings=settings)
    broker.quote_cache.apply_packet({"t": "tk", "e": "NFO", "tk": "55001", "lp": "190.00"})
    manager = OrderManager(broker=broker, settings=settings)

    async with session_factory() as db:
        # Exceeding MAX_ORDER_LOTS must fail
        with pytest.raises(AppError) as cap_exc:
            await manager.place_order(
                db,
                underlying="NIFTY",
                exchange="NFO",
                instrument_token="NFO|55001",
                trading_symbol="NIFTY 25650 CE",
                expiry_date=date.today() + timedelta(days=3),
                strike=25650.0,
                option_type="CE",
                side="BUY",
                product="NRML",
                order_type="MKT",
                lots=15,
                lot_size=65,
            )
        assert cap_exc.value.code == "max_order_lots_exceeded"

        # Valid paper buy
        placed = await manager.place_order(
            db,
            underlying="NIFTY",
            exchange="NFO",
            instrument_token="NFO|55001",
            trading_symbol="NIFTY 25650 CE",
            expiry_date=date.today() + timedelta(days=3),
            strike=25650.0,
            option_type="CE",
            side="BUY",
            product="NRML",
            order_type="MKT",
            lots=2,
            lot_size=65,
        )
        assert placed["ok"] is True
        assert placed["quantity"] == 130
        assert placed["avg_fill_price"] == 190.0

        # Price moves to 200 -> check MTM and square off
        broker.quote_cache.apply_packet({"t": "tf", "e": "NFO", "tk": "55001", "lp": "200.00"})
        pos_data = await manager.get_positions(db)
        assert len(pos_data["positions"]) == 1
        assert pos_data["open_pnl"] == 1300.0

        exited = await manager.square_off_position(db, position_id=pos_data["positions"][0]["id"])
        assert exited["ok"] is True
        assert exited["realized_pnl"] == 1300.0

        # Verify trade_audit persisted both PLACE_ORDER and SQUARE_OFF
        audits = (await db.execute(select(TradeAuditRecord))).scalars().all()
        assert [a.action for a in audits] == ["PLACE_ORDER", "SQUARE_OFF"]

    await engine.dispose()
