import asyncio
from datetime import date, datetime, time as dt_time
import logging
from typing import Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.brokers.zebu_auth import IST
from app.brokers.zebu_broker import ZebuMyntBroker, zebu_broker
from app.database.session import get_session_factory
from app.models.db_models import InstrumentRecord, SystemLogRecord
from app.services.config_service import get_broker_status
from app.websocket.manager import ws_manager

logger = logging.getLogger(__name__)

PRE_MARKET_RESET_TIME = dt_time(8, 45)


async def refresh_market_chain(
    db: AsyncSession,
    *,
    broker: ZebuMyntBroker = zebu_broker,
    force_sync: bool = True,
) -> dict[str, int | bool]:
    """
    Flush stale intraday data, re-sync symbol masters, register contract metadata
    for Greeks/PCR, verify session validity, and hydrate active subscriptions.
    """
    broker.quote_cache.flush_intraday()
    broker.scanner.reset_slots()
    broker.drift_watcher.reset()

    synced_count = 0
    try:
        synced_count = await broker.instruments.sync_masters(db, force=force_sync)
    except Exception as exc:
        logger.warning("Symbol master sync failed during refresh: %s", exc)

    inst_res = await db.execute(select(InstrumentRecord))
    all_instruments = list(inst_res.scalars().all())
    broker.register_instruments_in_cache(all_instruments)

    session = await broker.auth.get_active_session(db)
    broker.set_session(session)

    hydrated_count = 0
    if session is not None:
        active_tokens = sorted(broker.ws_client.active_subscriptions)
        if active_tokens:
            hydrated = await broker.hydrator.fetch_initial_quotes(
                session=session,
                tokens=active_tokens,
            )
            hydrated_count = len(hydrated)

    status = await get_broker_status(db, ws_connected=broker.ws_client.is_connected)
    await ws_manager.broadcast("broker_status", status.model_dump(mode="json"))

    db.add(
        SystemLogRecord(
            level="INFO",
            category="scheduler",
            message=(
                f"Chain refresh completed (synced={synced_count}, "
                f"hydrated={hydrated_count}, session_valid={session is not None})"
            ),
        )
    )
    await db.commit()
    return {
        "synced_instruments": synced_count,
        "hydrated_quotes": hydrated_count,
        "session_valid": session is not None,
    }


class PreMarketScheduler:
    """
    Lightweight asyncio scheduler that executes a daily pre-market reset at
    08:45 IST on weekdays (Mon–Fri).
    """

    def __init__(
        self,
        *,
        broker: ZebuMyntBroker = zebu_broker,
        poll_interval_sec: float = 30.0,
    ) -> None:
        self.broker = broker
        self.poll_interval_sec = poll_interval_sec
        self._task: Optional[asyncio.Task[None]] = None
        self._running = False
        self._last_reset_date: Optional[date] = None

    def should_run_reset(self, now_ist: datetime) -> bool:
        if now_ist.weekday() >= 5:  # Saturday=5, Sunday=6
            return False
        if self._last_reset_date == now_ist.date():
            return False
        return now_ist.time() >= PRE_MARKET_RESET_TIME

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="pre-market-scheduler")
        logger.info("Started 08:45 IST pre-market reset scheduler")

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        logger.info("Stopped pre-market reset scheduler")

    async def _loop(self) -> None:
        # Mark today as already passed if booting after 08:45 IST so startup doesn't unexpectedly wipe live state
        boot_ist = datetime.now(IST)
        if boot_ist.time() >= PRE_MARKET_RESET_TIME:
            self._last_reset_date = boot_ist.date()

        while self._running:
            try:
                now_ist = datetime.now(IST)
                if self.should_run_reset(now_ist):
                    self._last_reset_date = now_ist.date()
                    logger.info("Running 08:45 IST pre-market reset for %s", now_ist.date().isoformat())
                    session_factory = get_session_factory()
                    async with session_factory() as db:
                        await refresh_market_chain(db, broker=self.broker, force_sync=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("Pre-market scheduler error: %s", exc)
            await asyncio.sleep(self.poll_interval_sec)


pre_market_scheduler = PreMarketScheduler()
