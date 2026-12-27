import asyncio
import logging
from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from typing import Any

import orjson
from redis.asyncio import Redis
from redis.asyncio.client import PubSub

from app.redis_client import get_redis

logger = logging.getLogger(__name__)

ORDER_CHANNEL_PREFIX = "order:"
ORDER_CHANNEL_SUFFIX = ":events"
ORDER_PATTERN = f"{ORDER_CHANNEL_PREFIX}*{ORDER_CHANNEL_SUFFIX}"
DISPATCH_WAKE_CHANNEL = "dispatch:wake"


def order_channel(order_id: str) -> str:
    return f"{ORDER_CHANNEL_PREFIX}{order_id}{ORDER_CHANNEL_SUFFIX}"


async def publish_order_event(
    order_id: str,
    event_type: str,
    payload: dict[str, Any],
    redis: Redis | None = None,
) -> None:
    """Publish a compact JSON event for SSE subscribers listening to an order."""
    client = redis or get_redis()
    envelope = {"event": event_type, "data": payload}
    encoded = orjson.dumps(envelope).decode("utf-8")
    try:
        await client.publish(order_channel(order_id), encoded)
    except Exception:
        logger.warning("Failed to publish %s event for order %s", event_type, order_id)


async def notify_dispatch_worker(redis: Redis | None = None) -> None:
    """Wake the dispatch worker immediately when a new READY job is enqueued."""
    client = redis or get_redis()
    try:
        await client.publish(DISPATCH_WAKE_CHANNEL, "1")
    except Exception:
        # Outbox poll fallback guarantees eventual pickup even if Redis blips.
        logger.debug("Dispatch wake publish skipped")


class OrderEventHub:
    """Single-connection Redis Pub/Sub multiplexer for SSE tracking streams.

    Instead of opening one Redis TCP connection per connected SSE client,
    one background PSUBSCRIBE listener fans out updates to per-order asyncio queues.
    """

    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue[dict[str, Any]]]] = defaultdict(set)
        self._task: asyncio.Task[None] | None = None
        self._pubsub: PubSub | None = None
        self._stop_event = asyncio.Event()

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run(), name="order-event-hub")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._pubsub is not None:
            try:
                await self._pubsub.punsubscribe(ORDER_PATTERN)
                await self._pubsub.aclose()
            except Exception:
                pass
            self._pubsub = None
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _run(self) -> None:
        backoff = 0.25
        while not self._stop_event.is_set():
            pubsub: PubSub | None = None
            try:
                client = get_redis()
                pubsub = client.pubsub(ignore_subscribe_messages=True)
                self._pubsub = pubsub
                await pubsub.psubscribe(ORDER_PATTERN)
                backoff = 0.25
                logger.info("OrderEventHub subscribed to %s", ORDER_PATTERN)

                while not self._stop_event.is_set():
                    message = await pubsub.get_message(timeout=1.0)
                    if message is None:
                        continue
                    channel = message.get("channel")
                    raw_data = message.get("data")
                    if not isinstance(channel, str) or not isinstance(raw_data, str):
                        continue
                    if not (
                        channel.startswith(ORDER_CHANNEL_PREFIX)
                        and channel.endswith(ORDER_CHANNEL_SUFFIX)
                    ):
                        continue
                    order_id = channel[len(ORDER_CHANNEL_PREFIX) : -len(ORDER_CHANNEL_SUFFIX)]
                    queues = self._subscribers.get(order_id)
                    if not queues:
                        continue
                    try:
                        decoded = orjson.loads(raw_data)
                    except orjson.JSONDecodeError:
                        continue
                    for q in list(queues):
                        if q.full():
                            with suppress(asyncio.QueueEmpty):
                                q.get_nowait()
                        q.put_nowait(decoded)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning("OrderEventHub listener error; reconnecting in %.2fs", backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 5.0)
            finally:
                if pubsub is not None:
                    with suppress(Exception):
                        await pubsub.aclose()
                if self._pubsub is pubsub:
                    self._pubsub = None

    @asynccontextmanager
    async def subscribe(self, order_id: str) -> AsyncIterator[asyncio.Queue[dict[str, Any]]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=64)
        self._subscribers[order_id].add(queue)
        try:
            yield queue
        finally:
            queues = self._subscribers.get(order_id)
            if queues is not None:
                queues.discard(queue)
                if not queues:
                    self._subscribers.pop(order_id, None)


event_hub = OrderEventHub()
