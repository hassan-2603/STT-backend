from contextlib import asynccontextmanager
import logging
import os
from collections.abc import AsyncIterator

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api.routes import router as api_router
from app.brokers.source_manager import source_manager
from app.brokers.zebu_broker import zebu_broker
from app.core.config import get_settings
from app.core.exceptions import AppError
from app.core.logging import setup_logging
from app.database.session import dispose_db, init_db
from app.services.scheduler import pre_market_scheduler

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    setup_logging(settings.log_level)
    logger.info("Starting Option Premium Scanner backend (env=%s)", settings.app_env)
    await init_db()
    await pre_market_scheduler.start()
    if not os.environ.get("PYTEST_CURRENT_TEST"):
        await source_manager.start(zebu_connected=await zebu_broker.is_connected())
    yield
    logger.info("Shutting down Option Premium Scanner backend")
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

    app.include_router(api_router)
    return app


app = create_app()
