from contextlib import asynccontextmanager
import logging
import os
from collections.abc import AsyncIterator

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api.auto_390_routes import router as auto_390_router
from app.api.nifty_390_800_routes import router as nifty_390_800_router
from app.api.routes import router as api_router
from app.brokers.source_manager import source_manager
from app.brokers.zebu_broker import zebu_broker
from app.core.config import get_settings
from app.core.exceptions import AppError
from app.core.logging import setup_logging
from app.database.session import dispose_db, get_session_factory, init_db
from app.services.order_manager import order_manager
from app.services.scheduler import pre_market_scheduler
from app.strategies.nifty_390_auto.engine import nifty_390_auto_engine
from app.strategies.nifty_390_800.engine import nifty_390_800_engine

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    setup_logging(settings.log_level)
    logger.info("Starting Option Premium Scanner backend (env=%s)", settings.app_env)
    await init_db()
    await pre_market_scheduler.start()
    if not os.environ.get("PYTEST_CURRENT_TEST"):
        restored_connected = False
        try:
            async with get_session_factory()() as db:
                session = await zebu_broker.auth.get_active_session(db)
                if session is not None:
                    zebu_broker.set_session(session)
                    restored_connected = True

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
                    logger.info("Restored persisted Zebu MYNT session on startup")
        except Exception:
            logger.exception("Failed to restore Zebu MYNT session on startup")
        await source_manager.start(zebu_connected=restored_connected)
        if restored_connected:
            try:
                async with get_session_factory()() as db:
                    await source_manager.on_zebu_connected(db=db)
                    await nifty_390_auto_engine.ensure_expiry2_subscribed(db)
                    await nifty_390_800_engine.ensure_expiry2_subscribed(db)
            except Exception:
                logger.exception("Failed to subscribe ATM/Expiry 2 options after startup restore")
        await order_manager.start_target_watcher()
        try:
            async with get_session_factory()() as db:
                await nifty_390_auto_engine.reconcile_with_broker(db)
                await nifty_390_800_engine.reconcile_with_broker(db)
        except Exception:
            logger.exception("Startup NIFTY 390 Auto broker reconciliation failed")
        await nifty_390_auto_engine.start()
        await nifty_390_800_engine.start()
    yield
    logger.info("Shutting down Option Premium Scanner backend")
    await nifty_390_800_engine.stop()
    await nifty_390_auto_engine.stop()
    await order_manager.stop_target_watcher()
    await source_manager.stop()
    await pre_market_scheduler.stop()
    await zebu_broker.ws_client.stop()
    await dispose_db()


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title="Option Premium Scanner API",
        version="0.1.0",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.exception_handler(AppError)
    async def handle_app_error(_request: Request, exc: AppError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.code, "message": exc.message},
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("Unhandled error on %s %s", request.method, request.url.path)
        return JSONResponse(
            status_code=500,
            content={"error": "internal_server_error", "message": str(exc) or "Internal server error"},
        )

    app.include_router(api_router)
    app.include_router(auto_390_router)
    app.include_router(nifty_390_800_router)
    return app


app = create_app()
