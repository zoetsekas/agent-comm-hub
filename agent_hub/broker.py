"""In-memory asyncio pub/sub broker for WebSockets and zero-polling MCP wakeups."""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

from agent_hub.models import HubEvent

logger = logging.getLogger(__name__)


class EventBroker:
    """Broadcasts ``HubEvent`` notifications to global and per-project subscribers."""

    def __init__(self, default_queue_size: int = 256) -> None:
        self._default_queue_size = max(1, default_queue_size)
        self._global_subscribers: set[asyncio.Queue[HubEvent]] = set()
        self._project_subscribers: dict[str, set[asyncio.Queue[HubEvent]]] = defaultdict(set)

    @asynccontextmanager
    async def subscribe(
        self,
        project_id: str | None = None,
        maxsize: int | None = None,
    ) -> AsyncIterator[asyncio.Queue[HubEvent]]:
        """Register a bounded subscriber queue for all events or a single project."""
        queue_size = max(1, maxsize if maxsize is not None else self._default_queue_size)
        queue: asyncio.Queue[HubEvent] = asyncio.Queue(maxsize=queue_size)
        if project_id is None:
            self._global_subscribers.add(queue)
        else:
            self._project_subscribers[project_id].add(queue)

        try:
            yield queue
        finally:
            if project_id is None:
                self._global_subscribers.discard(queue)
            else:
                subscribers = self._project_subscribers.get(project_id)
                if subscribers is not None:
                    subscribers.discard(queue)
                    if not subscribers:
                        self._project_subscribers.pop(project_id, None)

    def publish(self, event: HubEvent) -> None:
        """Fan out an event to matching subscribers without blocking on slow consumers."""
        targets = list(self._global_subscribers)
        project_queues = self._project_subscribers.get(event.project_id)
        if project_queues:
            targets.extend(project_queues)

        for queue in targets:
            self._enqueue_drop_oldest(queue, event)

    def _enqueue_drop_oldest(self, queue: asyncio.Queue[HubEvent], event: HubEvent) -> None:
        if queue.full():
            try:
                dropped = queue.get_nowait()
                logger.warning(
                    "Subscriber queue full; dropped oldest event %s (project=%s)",
                    dropped.event_type,
                    dropped.project_id,
                )
            except asyncio.QueueEmpty:
                pass
        try:
            queue.put_nowait(event)
        except asyncio.QueueFull:
            logger.warning(
                "Subscriber queue remained full; skipped event %s (project=%s)",
                event.event_type,
                event.project_id,
            )

    async def wait_for_queue_event(
        self,
        queue: asyncio.Queue[HubEvent],
        predicate: Callable[[HubEvent], bool] | None = None,
        timeout: float = 30.0,
    ) -> HubEvent | None:
        """Await the next matching event on an already-subscribed queue."""
        if timeout <= 0:
            return None

        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout

        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return None
            try:
                event = await asyncio.wait_for(queue.get(), timeout=remaining)
            except TimeoutError:
                return None

            if predicate is None or predicate(event):
                return event

    async def wait_for_project_event(
        self,
        project_id: str,
        predicate: Callable[[HubEvent], bool] | None = None,
        timeout: float = 30.0,
    ) -> HubEvent | None:
        """Subscribe to a project and wait until a matching event arrives or timeout expires."""
        if timeout <= 0:
            return None
        async with self.subscribe(project_id=project_id) as queue:
            return await self.wait_for_queue_event(
                queue=queue,
                predicate=predicate,
                timeout=timeout,
            )

    def subscriber_count(self, project_id: str | None = None) -> int:
        """Return active subscriber count globally or for a specific project."""
        if project_id is None:
            project_total = sum(len(queues) for queues in self._project_subscribers.values())
            return len(self._global_subscribers) + project_total
        return len(self._project_subscribers.get(project_id, ()))


class RedisEventBroker(EventBroker):
    """Cross-instance pub/sub broker backed by Redis PUBLISH/PSUBSCRIBE.

    Preserves the exact ``EventBroker`` interface so ``HubService`` and ``/ws``
    work identically across multiple cloud instances.
    """

    def __init__(self, redis_url: str, max_queue_size: int = 512) -> None:
        super().__init__(max_queue_size=max_queue_size)
        self._redis_url = redis_url
        self._redis: Any = None
        self._listener_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Connect to Redis and start background PSUBSCRIBE fan-out loop."""
        import redis.asyncio as aioredis

        self._redis = aioredis.from_url(self._redis_url, decode_responses=True)
        self._listener_task = asyncio.create_task(self._listen_loop())

    async def stop(self) -> None:
        """Stop background listener and close Redis connection."""
        if self._listener_task is not None:
            self._listener_task.cancel()
            try:
                await self._listener_task
            except asyncio.CancelledError:
                pass
            self._listener_task = None
        if self._redis is not None:
            await self._redis.aclose()
            self._redis = None

    async def _listen_loop(self) -> None:
        pubsub = self._redis.pubsub()
        await pubsub.psubscribe("hub:events:*")
        try:
            async for msg in pubsub.listen():
                if msg.get("type") != "pmessage":
                    continue
                try:
                    event = HubEvent.model_validate_json(msg["data"])
                    super().publish(event)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Failed to decode Redis HubEvent: %s", exc)
        finally:
            await pubsub.punsubscribe("hub:events:*")
            await pubsub.aclose()

    def publish(self, event: HubEvent) -> None:
        """Publish event to Redis (falling back to local fan-out if not started)."""
        if self._redis is None:
            super().publish(event)
            return
        channel = f"hub:events:{event.project_id}"
        payload = event.model_dump_json()
        asyncio.create_task(self._redis.publish(channel, payload))
