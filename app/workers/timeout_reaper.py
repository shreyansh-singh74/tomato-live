import asyncio
import contextlib
import logging

from app.config import get_settings
from app.db import get_session_factory
from app.services.dispatch import expire_stale_offers
from app.services.locations import sweep_offline_riders

logger = logging.getLogger(__name__)


class TimeoutReaper:
    """Sweeps 30s expired dispatch offers and 60s silent offline riders."""

    def __init__(self) -> None:
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run(), name="timeout-reaper")
        logger.info("TimeoutReaper started")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        logger.info("TimeoutReaper stopped")

    async def _run(self) -> None:
        settings = get_settings()
        factory = get_session_factory()
        tick = 0

        while not self._stop_event.is_set():
            try:
                async with factory() as session:
                    expired = await expire_stale_offers(session)
                    if expired:
                        logger.info("Expired %d stale dispatch offer(s)", expired)

                tick += 1
                # Sweep offline riders every 5 ticks (~5s) to stay cheap on Redis.
                if tick % 5 == 0:
                    stale = await sweep_offline_riders()
                    if stale:
                        logger.info("Marked %d silent rider(s) offline", len(stale))
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("TimeoutReaper sweep failed")

            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=settings.reaper_interval_seconds
                )


timeout_reaper = TimeoutReaper()
