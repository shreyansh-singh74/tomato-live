import asyncio
import contextlib
import logging

from redis.asyncio.client import PubSub

from app.config import get_settings
from app.db import get_session_factory
from app.redis_client import get_redis
from app.services.dispatch import claim_dispatch_jobs, process_dispatch_job
from app.services.events import DISPATCH_WAKE_CHANNEL

logger = logging.getLogger(__name__)


class DispatchWorker:
    """Event-driven async dispatch worker driven by the Postgres outbox queue."""

    def __init__(self) -> None:
        self._stop_event = asyncio.Event()
        self._wake_event = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None
        self._listener_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._loop_task is not None and not self._loop_task.done():
            return
        self._stop_event.clear()
        self._loop_task = asyncio.create_task(self._run_loop(), name="dispatch-worker")
        self._listener_task = asyncio.create_task(
            self._run_wake_listener(), name="dispatch-wake-listener"
        )
        logger.info("DispatchWorker started")

    async def stop(self) -> None:
        self._stop_event.set()
        self._wake_event.set()
        for task in (self._listener_task, self._loop_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._listener_task = None
        self._loop_task = None
        logger.info("DispatchWorker stopped")

    def wake(self) -> None:
        self._wake_event.set()

    async def _run_wake_listener(self) -> None:
        backoff = 0.5
        while not self._stop_event.is_set():
            pubsub: PubSub | None = None
            try:
                client = get_redis()
                pubsub = client.pubsub(ignore_subscribe_messages=True)
                await pubsub.subscribe(DISPATCH_WAKE_CHANNEL)
                backoff = 0.5
                while not self._stop_event.is_set():
                    msg = await pubsub.get_message(timeout=1.0)
                    if msg is not None:
                        self._wake_event.set()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("Dispatch wake listener reconnecting in %.1fs", backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 5.0)
            finally:
                if pubsub is not None:
                    with contextlib.suppress(Exception):
                        await pubsub.aclose()

    async def _run_loop(self) -> None:
        settings = get_settings()
        factory = get_session_factory()

        while not self._stop_event.is_set():
            try:
                async with factory() as claim_session:
                    jobs = await claim_dispatch_jobs(claim_session, settings.dispatch_batch_size)

                if jobs:
                    # Process claimed batch concurrently with independent sessions.
                    await asyncio.gather(
                        *(
                            self._handle_one(factory, job_id, order_id, attempts)
                            for job_id, order_id, attempts in jobs
                        ),
                        return_exceptions=True,
                    )
                    # Immediately check for more queued jobs without waiting.
                    if len(jobs) == settings.dispatch_batch_size:
                        continue

                self._wake_event.clear()
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        self._wake_event.wait(),
                        timeout=settings.dispatch_poll_interval_seconds,
                    )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("DispatchWorker iteration failed")
                await asyncio.sleep(0.5)

    async def _handle_one(self, factory, job_id: str, order_id: str, attempts: int) -> None:
        try:
            async with factory() as session:
                await process_dispatch_job(
                    session, job_id=job_id, order_id=order_id, attempts=attempts
                )
        except Exception:
            logger.exception("Failed processing dispatch job %s for order %s", job_id, order_id)


dispatch_worker = DispatchWorker()
