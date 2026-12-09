import asyncio
from datetime import date, datetime, timezone
from typing import Optional

from fastapi import APIRouter, Depends, Query, WebSocket, WebSocketDisconnect
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.brokers.source_manager import CANONICAL_ZEBU_INDEX_TOKENS, source_manager
from app.brokers.zebu_broker import zebu_broker
from app.core.config import get_settings
from app.database.session import get_db, get_session_factory
from app.models.db_models import InstrumentRecord, PositionRecord
from app.models.schemas import (
    BrokerStatusResponse,
    ChartHistoryResponse,
    ClosedPositionSnapshot,
    ExpiryInfo,
    HealthResponse,
    IndexName,
    IndexTickerSnapshot,
    MarketSnapshotResponse,
    MarketSourceResponse,
    MarketSourceUpdateRequest,
    ModifyOrderRequest,
    OpenPositionSnapshot,
    OptionChainContractSnapshot,
    PlaceOrderRequest,
    PnlSummary,
    ScannerConfigSchema,
    ScannerConfigUpdateRequest,
    SquareOffRequest,
    TradingModeResponse,
    TradingModeUpdateRequest,
    ZebuLoginRequest,
)
from app.services.config_service import (
    get_broker_status,
    get_or_create_scanner_config,
    to_config_schema,
    to_trading_mode_response,
    update_scanner_config,
)
from app.services.order_manager import order_manager
from app.strategies.nifty_390_auto.engine import nifty_390_auto_engine
from app.strategies.nifty_390_800.engine import nifty_390_800_engine
from app.websocket.manager import ws_manager

router = APIRouter()

INDICES: tuple[IndexName, ...] = ("NIFTY", "BANKNIFTY", "SENSEX")


@router.get("/api/v1/health", response_model=HealthResponse, tags=["system"])
async def health_check(db: AsyncSession = Depends(get_db)) -> HealthResponse:
    settings = get_settings()
    record = await get_or_create_scanner_config(db)
    broker = await get_broker_status(db, ws_connected=zebu_broker.ws_client.is_connected)
    trading = to_trading_mode_response(record, broker.connected)
    return HealthResponse(
        status="ok",
        app_env=settings.app_env,
        trading_mode=trading.mode,
        broker_connected=broker.connected,
        server_time=datetime.now(timezone.utc),
    )


@router.get("/api/v1/auth/zebu/status", response_model=BrokerStatusResponse, tags=["broker"])
async def zebu_auth_status(db: AsyncSession = Depends(get_db)) -> BrokerStatusResponse:
    return await get_broker_status(db, ws_connected=zebu_broker.ws_client.is_connected)


@router.post("/api/v1/auth/zebu/login", response_model=BrokerStatusResponse, tags=["broker"])
async def zebu_login(
    payload: ZebuLoginRequest,
    db: AsyncSession = Depends(get_db),
) -> BrokerStatusResponse:
    await zebu_broker.auth.login(
        db,
        user_id=payload.user_id,
        password=payload.password,
        factor2=payload.factor2,
        totp_secret=payload.totp_secret,
        vendor_code=payload.vendor_code,
        api_secret=payload.api_secret,
        imei=payload.imei,
    )
    session = await zebu_broker.auth.get_active_session(db)
    zebu_broker.set_session(session)

    if payload.sync_instruments:
        await zebu_broker.instruments.sync_masters(db)

    if payload.start_stream and session is not None:
        async def _on_zebu_tick(_quote: dict) -> None:
            source_manager.mark_zebu_quote_received()
            exch = str(_quote.get("exchange") or _quote.get("e") or "")
            tok = str(_quote.get("token") or _quote.get("tk") or "")
            if exch and tok:
                nifty_390_auto_engine.notify_live_tick(exch, tok)
                nifty_390_800_engine.notify_live_tick(exch, tok)

        await zebu_broker.ws_client.start(
            user_id=session.user_id,
            account_id=session.account_id,
            susertoken=session.susertoken,
            on_tick=_on_zebu_tick,
        )

    await source_manager.on_zebu_connected(db=db)
    try:
        await nifty_390_auto_engine.ensure_expiry2_subscribed(db)
        await nifty_390_800_engine.ensure_expiry2_subscribed(db)
    except Exception:
        pass
    cfg = await get_or_create_scanner_config(db)
    if session is not None and not cfg.kill_switch_active:
        mode_res = await order_manager.set_trading_mode(db, "LIVE")
        await ws_manager.broadcast("trading_mode", mode_res)
    status = await get_broker_status(db, ws_connected=zebu_broker.ws_client.is_connected)
    await ws_manager.broadcast("broker_status", status.model_dump(mode="json"))
    return status


@router.post("/api/v1/auth/zebu/disconnect", response_model=BrokerStatusResponse, tags=["broker"])
async def zebu_disconnect(db: AsyncSession = Depends(get_db)) -> BrokerStatusResponse:
    await zebu_broker.ws_client.stop()
    zebu_broker.set_session(None)
    await zebu_broker.auth.disconnect(db)
    await source_manager.on_zebu_disconnected()
    mode_res = await order_manager.set_trading_mode(db, "PAPER")
    await ws_manager.broadcast("trading_mode", mode_res)
    status = await get_broker_status(db, ws_connected=False)
    await ws_manager.broadcast("broker_status", status.model_dump(mode="json"))
    return status


@router.get("/api/v1/market/source", response_model=MarketSourceResponse, tags=["market"])
async def get_market_source(db: AsyncSession = Depends(get_db)) -> MarketSourceResponse:
    broker = await get_broker_status(db, ws_connected=zebu_broker.ws_client.is_connected)
    return source_manager.get_status(zebu_connected=broker.connected)


@router.post("/api/v1/market/source", response_model=MarketSourceResponse, tags=["market"])
async def set_market_source(
    payload: MarketSourceUpdateRequest,
    db: AsyncSession = Depends(get_db),
) -> MarketSourceResponse:
    broker = await get_broker_status(db, ws_connected=zebu_broker.ws_client.is_connected)
    return await source_manager.set_mode(payload.mode, zebu_connected=broker.connected)


@router.post("/api/v1/instruments/sync", tags=["broker"])
async def sync_instruments(
    force: bool = Query(default=False),
    db: AsyncSession = Depends(get_db),
) -> dict[str, int]:
    count = await zebu_broker.instruments.sync_masters(db, force=force)
    if await zebu_broker.is_connected():
        async def _bg_hydrate() -> None:
            try:
                async with get_session_factory()() as bg_db:
                    await source_manager.hydrate_and_subscribe_zebu(bg_db)
            except Exception:
                logger.exception("Background Zebu hydration failed after instrument sync")

        asyncio.create_task(_bg_hydrate(), name="zebu-bg-hydrate")
    return {"synced": count}


@router.post("/api/v1/market/refresh-chain", tags=["market"])
async def post_refresh_chain(
    force_sync: bool = Query(default=True),
    db: AsyncSession = Depends(get_db),
) -> dict[str, int | bool | str]:
    broker = await get_broker_status(db, ws_connected=zebu_broker.ws_client.is_connected)
    return await source_manager.refresh_active_source(
        db,
        zebu_connected=broker.connected,
        force_sync=force_sync,
    )


@router.get("/api/v1/scanner/config", response_model=ScannerConfigSchema, tags=["scanner"])
async def get_scanner_config(db: AsyncSession = Depends(get_db)) -> ScannerConfigSchema:
    record = await get_or_create_scanner_config(db)
    return to_config_schema(record)


@router.put("/api/v1/scanner/config", response_model=ScannerConfigSchema, tags=["scanner"])
async def put_scanner_config(
    payload: ScannerConfigUpdateRequest,
    db: AsyncSession = Depends(get_db),
) -> ScannerConfigSchema:
    prev_record = await get_or_create_scanner_config(db)
    prev_exp_idx = prev_record.active_expiry_index
    record = await update_scanner_config(db, payload)
    schema = to_config_schema(record)
    zebu_broker.scanner.reset_slots()
    source_manager.public_adapter.set_active_expiry_index(schema.active_expiry_index)

    # Immediately fetch/hydrate the newly selected expiry (Expiry 1, 2, or 3)
    if payload.active_expiry_index is not None and payload.active_expiry_index != prev_exp_idx:
        broker = await get_broker_status(db, ws_connected=zebu_broker.ws_client.is_connected)
        active_src = source_manager.resolve_active_source(zebu_connected=broker.connected)
        if active_src == "zebu_mynt":
            await source_manager.hydrate_and_subscribe_zebu(
                db,
                expiry_index=schema.active_expiry_index,
            )
        elif active_src == "public_nse_bse" and source_manager.public_adapter.is_running:
            await source_manager.public_adapter.poll_once()

    await ws_manager.broadcast("config_update", schema.model_dump(mode="json"))
    return schema


@router.get("/api/v1/trading/mode", response_model=TradingModeResponse, tags=["trading"])
async def get_trading_mode(db: AsyncSession = Depends(get_db)) -> TradingModeResponse:
    record = await get_or_create_scanner_config(db)
    broker = await get_broker_status(db, ws_connected=zebu_broker.ws_client.is_connected)
    return to_trading_mode_response(record, broker.connected)


@router.post("/api/v1/trading/mode", response_model=TradingModeResponse, tags=["trading"])
async def post_trading_mode(
    payload: TradingModeUpdateRequest,
    db: AsyncSession = Depends(get_db),
) -> TradingModeResponse:
    res = await order_manager.set_trading_mode(db, payload.mode)
    resp = TradingModeResponse(**res)
    await ws_manager.broadcast("trading_mode", resp.model_dump(mode="json"))
    return resp


@router.post("/api/v1/orders", tags=["trading"])
async def post_place_order(
    payload: PlaceOrderRequest,
    db: AsyncSession = Depends(get_db),
) -> dict:
    result = await order_manager.place_order(
        db,
        underlying=payload.underlying,
        exchange=payload.exchange,
        instrument_token=payload.instrument_token,
        trading_symbol=payload.trading_symbol,
        expiry_date=payload.expiry_date,
        strike=payload.strike,
        option_type=payload.option_type,
        side=payload.side,
        product=payload.product,
        order_type=payload.order_type,
        lots=payload.lots,
        lot_size=payload.lot_size,
        price=payload.price,
        trigger_price=payload.trigger_price,
        retention=payload.retention,
        target_pct=payload.target_pct,
        idempotency_key=payload.idempotency_key,
    )
    await ws_manager.broadcast("order_update", result)
    return result


@router.put("/api/v1/orders/{order_id}", tags=["trading"])
async def put_modify_order(
    order_id: str,
    payload: ModifyOrderRequest,
    db: AsyncSession = Depends(get_db),
) -> dict:
    result = await order_manager.modify_order(
        db,
        order_id=order_id,
        exchange=payload.exchange,
        trading_symbol=payload.trading_symbol,
        qty=payload.qty,
        order_type=payload.order_type,
        price=payload.price,
        trigger_price=payload.trigger_price,
        lot_size=payload.lot_size,
    )
    await ws_manager.broadcast("order_update", result)
    return result


@router.delete("/api/v1/orders/{order_id}", tags=["trading"])
async def delete_cancel_order(
    order_id: str,
    db: AsyncSession = Depends(get_db),
) -> dict:
    result = await order_manager.cancel_order(db, order_id=order_id)
    await ws_manager.broadcast("order_update", result)
    return result


@router.get("/api/v1/orders", tags=["trading"])
async def get_orders(db: AsyncSession = Depends(get_db)) -> dict:
    return await order_manager.get_orders_and_trades(db)


@router.get("/api/v1/positions", tags=["trading"])
async def get_positions(db: AsyncSession = Depends(get_db)) -> dict:
    return await order_manager.get_positions(db)


@router.post("/api/v1/positions/square-off", tags=["trading"])
async def post_square_off(
    payload: SquareOffRequest,
    db: AsyncSession = Depends(get_db),
) -> dict:
    result = await order_manager.square_off_position(
        db,
        position_id=payload.position_id,
        exchange=payload.exchange,
        tsym=payload.tsym,
        prd=payload.prd,
        netqty=payload.netqty,
        lot_size=payload.lot_size,
    )
    await ws_manager.broadcast("position_update", result)
    return result


@router.post("/api/v1/positions/square-off-all", tags=["trading"])
async def post_square_off_all(db: AsyncSession = Depends(get_db)) -> dict:
    result = await order_manager.square_off_all(db)
    await ws_manager.broadcast("position_update", result)
    return result


@router.get("/api/v1/account/limits", tags=["trading"])
async def get_account_limits(db: AsyncSession = Depends(get_db)) -> dict:
    return await order_manager.get_limits(db)


@router.get("/api/v1/trades/calendar", tags=["trading"])
async def get_trades_calendar(
    year: int = Query(..., ge=2020, le=2100),
    month: int = Query(..., ge=1, le=12),
    db: AsyncSession = Depends(get_db),
) -> dict:
    return await order_manager.get_trade_calendar_month(db, year=year, month=month)


@router.get("/api/v1/trades/by-date", tags=["trading"])
async def get_trades_by_date(
    trade_date: date = Query(...),
    db: AsyncSession = Depends(get_db),
) -> dict:
    return await order_manager.get_trades_by_date(db, target_date=trade_date)


@router.get("/api/v1/market/snapshot", response_model=MarketSnapshotResponse, tags=["market"])
async def get_market_snapshot(db: AsyncSession = Depends(get_db)) -> MarketSnapshotResponse:
    record = await get_or_create_scanner_config(db)
    config = to_config_schema(record)
    broker = await get_broker_status(db, ws_connected=zebu_broker.ws_client.is_connected)
    source = source_manager.get_status(zebu_connected=broker.connected)
    trading = to_trading_mode_response(record, broker.connected)

    expiries_by_index: dict[IndexName, list[date]] = {}
    tickers: list[IndexTickerSnapshot] = []
    use_public = source.active_source == "public_nse_bse"

    if use_public:
        public_expiries = source_manager.public_adapter.get_cached_expiries()
        for idx in INDICES:
            expiries_by_index[idx] = public_expiries.get(idx, [])
            exch, tok = source_manager.public_adapter.get_index_token(idx)
            quote = zebu_broker.quote_cache.get(exch, tok)
            sparkline = zebu_broker.quote_cache.get_sparkline(exch, tok)
            tickers.append(
                IndexTickerSnapshot(
                    index=idx,
                    spot=quote.ltp if quote else None,
                    prev_close=quote.prev_close if quote else None,
                    change=quote.change if quote else None,
                    change_pct=quote.change_pct if quote else None,
                    sparkline=sparkline,
                )
            )
        option_contracts = source_manager.public_adapter.get_cached_contracts()
    else:
        public_expiries = source_manager.public_adapter.get_cached_expiries()
        for idx in INDICES:
            zebu_exps = await zebu_broker.instruments.get_expiries(db, idx, limit=3)
            expiries_by_index[idx] = zebu_exps or public_expiries.get(idx, [])
            idx_inst = await zebu_broker.instruments.get_index_instrument(db, idx)
            default_exch, default_tok = CANONICAL_ZEBU_INDEX_TOKENS[idx]
            exch = idx_inst.exchange if idx_inst is not None else default_exch
            tok = idx_inst.token if idx_inst is not None else default_tok
            quote = zebu_broker.quote_cache.get(exch, tok)
            sparkline = zebu_broker.quote_cache.get_sparkline(exch, tok)
            # Never wipe spot to None if an earlier public quote is already cached
            if quote is None or quote.ltp is None:
                pub_exch, pub_tok = source_manager.public_adapter.get_index_token(idx)
                pub_quote = zebu_broker.quote_cache.get(pub_exch, pub_tok)
                if pub_quote is not None and pub_quote.ltp is not None:
                    quote = pub_quote
                    sparkline = zebu_broker.quote_cache.get_sparkline(pub_exch, pub_tok)
            tickers.append(
                IndexTickerSnapshot(
                    index=idx,
                    spot=quote.ltp if quote else None,
                    prev_close=quote.prev_close if quote else None,
                    change=quote.change if quote else None,
                    change_pct=quote.change_pct if quote else None,
                    sparkline=sparkline,
                )
            )

        if zebu_broker.active_option_contracts:
            option_contracts = zebu_broker.active_option_contracts
        else:
            active_exp_dates = [
                exps[config.active_expiry_index]
                for exps in expiries_by_index.values()
                if config.active_expiry_index < len(exps)
            ]
            if active_exp_dates:
                opt_result = await db.execute(
                    select(InstrumentRecord).where(
                        InstrumentRecord.option_type.in_(("CE", "PE")),
                        InstrumentRecord.expiry_date.in_(active_exp_dates),
                    )
                )
                option_contracts = list(opt_result.scalars().all())
            else:
                option_contracts = []
        if not option_contracts:
            option_contracts = source_manager.public_adapter.get_cached_contracts()

    scanner_cells = zebu_broker.scanner.evaluate(
        config=config,
        expiries_by_index=expiries_by_index,
        contracts=option_contracts,
    )
    all_expiry_cells = [
        *zebu_broker.scanner.evaluate(
            config=config,
            expiries_by_index=expiries_by_index,
            contracts=option_contracts,
            expiry_index_override=0,
        ),
        *zebu_broker.scanner.evaluate(
            config=config,
            expiries_by_index=expiries_by_index,
            contracts=option_contracts,
            expiry_index_override=1,
        ),
        *zebu_broker.scanner.evaluate(
            config=config,
            expiries_by_index=expiries_by_index,
            contracts=option_contracts,
            expiry_index_override=2,
        ),
    ]

    # Build option_chain including every active scanner contract (across all 3 expiries & strikes)
    # plus ATM +/- 8 for the active expiry so Bid/Ask, OI, Vol, and IV are always populated.
    index_order = {"NIFTY": 0, "BANKNIFTY": 1, "SENSEX": 2}
    spot_by_index = {t.index: t.spot for t in tickers if t.spot is not None}
    strike_step_map = {"NIFTY": 50.0, "BANKNIFTY": 100.0, "SENSEX": 100.0}
    active_exp_by_index = {
        idx: exps[config.active_expiry_index]
        for idx, exps in expiries_by_index.items()
        if config.active_expiry_index < len(exps)
    }
    active_scanner_tokens = {
        c.instrument_token
        for c in all_expiry_cells
        if c.status != "EMPTY" and c.instrument_token
    }
    option_chain_rows: list[OptionChainContractSnapshot] = []
    for contract in option_contracts:
        underlying = contract.underlying.upper()
        if (
            underlying not in index_order
            or contract.expiry_date is None
            or contract.strike is None
            or contract.option_type not in ("CE", "PE")
        ):
            continue
        full_token = f"{contract.exchange}|{contract.token}"
        if full_token not in active_scanner_tokens:
            target_exp = active_exp_by_index.get(underlying)  # type: ignore[arg-type]
            if target_exp is not None and contract.expiry_date != target_exp:
                continue
            spot_px = spot_by_index.get(underlying)  # type: ignore[arg-type]
            if spot_px is not None:
                step = strike_step_map[underlying]
                atm = round(spot_px / step) * step
                if abs(float(contract.strike) - atm) > step * 8:
                    continue
        q = zebu_broker.quote_cache.get(contract.exchange, contract.token)
        if q is None or q.ltp is None or q.ltp <= 0:
            continue
        option_chain_rows.append(
            OptionChainContractSnapshot(
                index=underlying,  # type: ignore[arg-type]
                exchange=contract.exchange,
                instrument_token=f"{contract.exchange}|{contract.token}",
                trading_symbol=contract.trading_symbol,
                expiry_date=contract.expiry_date,
                strike=float(contract.strike),
                option_type=contract.option_type,  # type: ignore[arg-type]
                lot_size=contract.lot_size,
                ltp=q.ltp,
                change=q.change,
                change_pct=q.change_pct,
                open_interest=q.open_interest,
                oi_change=q.oi_change,
                volume=q.volume,
                iv=q.iv,
                delta=q.delta,
                theta=q.theta,
                bid=q.bid,
                ask=q.ask,
                pcr_oi=q.pcr_oi,
            )
        )
    option_chain_rows.sort(
        key=lambda r: (index_order.get(r.index, 99), r.expiry_date, r.strike, r.option_type)
    )

    # Load persisted paper positions for snapshot P&L summary
    open_pos_res = await db.execute(
        select(PositionRecord).where(PositionRecord.mode == trading.mode, PositionRecord.is_open.is_(True))
    )
    closed_pos_res = await db.execute(
        select(PositionRecord)
        .where(PositionRecord.mode == trading.mode, PositionRecord.is_open.is_(False))
        .limit(20)
    )
    open_pos_snapshots: list[OpenPositionSnapshot] = []
    total_open_pnl = 0.0
    for pos in open_pos_res.scalars().all():
        q = zebu_broker.quote_cache.get_by_token(pos.instrument_token)
        ltp = q.ltp if (q and q.ltp is not None) else pos.entry_price
        urmtom = round((ltp - pos.entry_price) * pos.quantity, 2)
        total_open_pnl += urmtom
        open_pos_snapshots.append(
            OpenPositionSnapshot(
                id=pos.id,
                mode="LIVE" if pos.mode == "LIVE" else "PAPER",
                underlying=pos.underlying,  # type: ignore[arg-type]
                instrument_token=pos.instrument_token,
                trading_symbol=pos.trading_symbol,
                expiry_date=pos.expiry_date,
                strike=pos.strike,
                option_type=pos.option_type,  # type: ignore[arg-type]
                lots=pos.lots,
                lot_size=pos.lot_size,
                quantity=pos.quantity,
                entry_price=pos.entry_price,
                ltp=ltp,
                target_pct=pos.target_pct,
                target_price=round(pos.entry_price * (1.0 + pos.target_pct / 100.0), 2),
                unrealized_pnl=urmtom,
            )
        )
    closed_pos_snapshots: list[ClosedPositionSnapshot] = []
    total_booked_pnl = 0.0
    for cpos in closed_pos_res.scalars().all():
        rpnl = float(cpos.realized_pnl or 0.0)
        total_booked_pnl += rpnl
        c_pct: Optional[float] = None
        if cpos.entry_price and cpos.entry_price > 0 and cpos.exit_price is not None:
            c_pct = round(((cpos.exit_price - cpos.entry_price) / cpos.entry_price) * 100.0, 2)
        closed_pos_snapshots.append(
            ClosedPositionSnapshot(
                id=cpos.id,
                mode="LIVE" if cpos.mode == "LIVE" else "PAPER",
                trading_symbol=cpos.trading_symbol,
                underlying=cpos.underlying,  # type: ignore[arg-type]
                strike=cpos.strike,
                option_type=cpos.option_type,  # type: ignore[arg-type]
                close_reason=cpos.close_reason or "Closed",
                realized_pnl=round(rpnl, 2),
                entry_price=cpos.entry_price,
                exit_price=cpos.exit_price,
                close_pct=c_pct,
                closed_at=cpos.closed_at or datetime.now(timezone.utc),
            )
        )

    return MarketSnapshotResponse(
        server_time=datetime.now(timezone.utc),
        broker=broker,
        source=source,
        trading=trading,
        config=config,
        tickers=tickers,
        expiries=[ExpiryInfo(index=idx, expiries=expiries_by_index[idx]) for idx in INDICES],
        scanner_cells=scanner_cells,
        all_expiry_cells=all_expiry_cells,
        option_chain=option_chain_rows,
        open_positions=open_pos_snapshots,
        closed_positions=closed_pos_snapshots,
        pnl=PnlSummary(
            open_pnl=round(total_open_pnl, 2),
            booked_pnl=round(total_booked_pnl, 2),
            open_count=len(open_pos_snapshots),
        ),
    )


@router.get(
    "/api/v1/market/chart/{instrument_token}",
    response_model=ChartHistoryResponse,
    tags=["market"],
)
async def get_chart_history(
    instrument_token: str,
    interval: str = Query(default="5", pattern="^(1|3|5|15)$"),
    db: AsyncSession = Depends(get_db),
) -> ChartHistoryResponse:
    broker = await get_broker_status(db, ws_connected=zebu_broker.ws_client.is_connected)
    source = source_manager.get_status(zebu_connected=broker.connected)

    if source.active_source == "public_nse_bse":
        points = await source_manager.public_adapter.fetch_public_chart_5m(instrument_token)
        return ChartHistoryResponse(
            instrument_token=instrument_token,
            label=instrument_token,
            points=points,
        )

    session = await zebu_broker.auth.get_active_session(db)
    if session is None:
        return ChartHistoryResponse(
            instrument_token=instrument_token,
            label=instrument_token,
            points=[],
        )

    exchange: Optional[str] = None
    token: str = instrument_token
    label: str = instrument_token

    if "|" in instrument_token:
        parts = instrument_token.split("|", 1)
        exchange, token = parts[0].upper(), parts[1]
        # Resolve synthetic public token (e.g. NIFTY_2026-12-22_26100_CE) to real numeric Zebu token
        if "_" in token and not token.isdigit():
            tok_parts = token.split("_")
            if len(tok_parts) == 4:
                try:
                    u_sym = tok_parts[0].upper()
                    exp_dt = date.fromisoformat(tok_parts[1])
                    strike_val = float(tok_parts[2])
                    opt_t = tok_parts[3].upper()
                    inst_res = await db.execute(
                        select(InstrumentRecord)
                        .where(
                            InstrumentRecord.underlying == u_sym,
                            InstrumentRecord.expiry_date == exp_dt,
                            InstrumentRecord.strike == strike_val,
                            InstrumentRecord.option_type == opt_t,
                        )
                        .limit(1)
                    )
                    inst = inst_res.scalar_one_or_none()
                    if inst is not None:
                        exchange = inst.exchange
                        token = inst.token
                        label = inst.trading_symbol
                except (ValueError, TypeError):
                    pass
    else:
        inst_res = await db.execute(
            select(InstrumentRecord).where(InstrumentRecord.token == instrument_token).limit(1)
        )
        inst = inst_res.scalar_one_or_none()
        if inst is not None:
            exchange = inst.exchange
            token = inst.token
            label = inst.trading_symbol

    if not exchange:
        return ChartHistoryResponse(
            instrument_token=instrument_token,
            label=label,
            points=[],
        )

    forming = zebu_broker.quote_cache.get_forming_candle(f"{exchange}|{token}")
    points = await zebu_broker.history.fetch_tpseries(
        session=session,
        exchange=exchange,
        token=token,
        interval=interval,
        forming_candle=forming,
    )
    if not points:
        points = await source_manager.public_adapter.fetch_public_chart_5m(instrument_token)
    return ChartHistoryResponse(
        instrument_token=f"{exchange}|{token}",
        label=label,
        points=points,
    )


@router.websocket("/ws/stream")
async def websocket_stream(websocket: WebSocket) -> None:
    await ws_manager.connect(websocket)
    try:
        await websocket.send_json(
            {
                "type": "connected",
                "data": {"server_time": datetime.now(timezone.utc).isoformat()},
            }
        )
        while True:
            msg = await websocket.receive_json()
            if msg.get("type") == "ping":
                await websocket.send_json(
                    {
                        "type": "pong",
                        "data": {"server_time": datetime.now(timezone.utc).isoformat()},
                    }
                )
    except WebSocketDisconnect:
        await ws_manager.disconnect(websocket)
    except Exception:
        await ws_manager.disconnect(websocket)
