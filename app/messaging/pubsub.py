from __future__ import annotations

import asyncio
import time
import uuid
from abc import ABC, abstractmethod
from collections import defaultdict, deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from app.domain.models import RunEventRecord

# Atomic Redis Lua sliding-window rate limiter (returns 1 if allowed, 0 if rate-limited)
_SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, '-inf', now_ms - window_ms)
local current = redis.call('ZCARD', key)
if current >= limit then
  return 0
end
redis.call('ZADD', key, now_ms, member)
redis.call('PEXPIRE', key, window_ms + 1000)
return 1
"""


def event_channel(run_id: str) -> str:
    return f"tree:run:events:{run_id}"


def cancel_channel(run_id: str) -> str:
    return f"tree:run:cancel:{run_id}"


class ControlBus(ABC):
    """Real-time control plane: live SSE event fan-out, cross-node Cancel broadcasts, and rate limiting."""

    @abstractmethod
    async def start(self) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    async def publish_event(self, event: RunEventRecord) -> None: ...

    @abstractmethod
    @asynccontextmanager
    async def subscribe_events(self, run_id: str) -> AsyncIterator[asyncio.Queue[RunEventRecord]]:
        yield  # pragma: no cover

    @abstractmethod
    async def publish_cancel(self, run_id: str) -> None: ...

    @abstractmethod
    @asynccontextmanager
    async def subscribe_cancel(self, run_id: str) -> AsyncIterator[asyncio.Event]:
        yield  # pragma: no cover

    @abstractmethod
    async def check_rate_limit(self, tenant_id: str, limit_per_min: int) -> bool: ...


class InMemoryControlBus(ControlBus):
    """In-process Pub/Sub + sliding-window rate limiter for local dev and automated tests."""

    def __init__(self) -> None:
        self._event_subs: dict[str, set[asyncio.Queue[RunEventRecord]]] = defaultdict(set)
        self._cancel_subs: dict[str, set[asyncio.Event]] = defaultdict(set)
        self._rate_windows: dict[str, deque[float]] = defaultdict(deque)

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        self._event_subs.clear()
        self._cancel_subs.clear()

    async def publish_event(self, event: RunEventRecord) -> None:
        for queue in list(self._event_subs.get(event.run_id, ())):
            queue.put_nowait(event)

    @asynccontextmanager
    async def subscribe_events(self, run_id: str) -> AsyncIterator[asyncio.Queue[RunEventRecord]]:
        queue: asyncio.Queue[RunEventRecord] = asyncio.Queue()
        self._event_subs[run_id].add(queue)
        try:
            yield queue
        finally:
            self._event_subs[run_id].discard(queue)
            if not self._event_subs[run_id]:
                self._event_subs.pop(run_id, None)

    async def publish_cancel(self, run_id: str) -> None:
        for evt in list(self._cancel_subs.get(run_id, ())):
            evt.set()

    @asynccontextmanager
    async def subscribe_cancel(self, run_id: str) -> AsyncIterator[asyncio.Event]:
        cancel_event = asyncio.Event()
        self._cancel_subs[run_id].add(cancel_event)
        try:
            yield cancel_event
        finally:
            self._cancel_subs[run_id].discard(cancel_event)
            if not self._cancel_subs[run_id]:
                self._cancel_subs.pop(run_id, None)

    async def check_rate_limit(self, tenant_id: str, limit_per_min: int) -> bool:
        if limit_per_min <= 0:
            return True
        now = time.monotonic()
        window = self._rate_windows[tenant_id]
        cutoff = now - 60.0
        while window and window[0] < cutoff:
            window.popleft()
        if len(window) >= limit_per_min:
            return False
        window.append(now)
        return True


class RedisControlBus(ControlBus):
    """Production Redis Pub/Sub control plane + Lua atomic sliding-window rate limiter."""

    def __init__(self, redis_url: str) -> None:
        self.redis_url = redis_url
        self._client = None
        self._rate_script = None

    async def start(self) -> None:
        import redis.asyncio as aioredis

        self._client = aioredis.from_url(self.redis_url, decode_responses=True)
        self._rate_script = self._client.register_script(_SLIDING_WINDOW_LUA)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def publish_event(self, event: RunEventRecord) -> None:
        if self._client is None:
            raise RuntimeError("RedisControlBus has not been started")
        await self._client.publish(event_channel(event.run_id), event.model_dump_json())

    @asynccontextmanager
    async def subscribe_events(self, run_id: str) -> AsyncIterator[asyncio.Queue[RunEventRecord]]:
        if self._client is None:
            raise RuntimeError("RedisControlBus has not been started")
        pubsub = self._client.pubsub()
        channel = event_channel(run_id)
        await pubsub.subscribe(channel)
        queue: asyncio.Queue[RunEventRecord] = asyncio.Queue()

        async def _reader() -> None:
            async for message in pubsub.listen():
                if message.get("type") != "message":
                    continue
                data = message.get("data")
                if isinstance(data, str):
                    queue.put_nowait(RunEventRecord.model_validate_json(data))

        reader_task = asyncio.create_task(_reader())
        try:
            yield queue
        finally:
            reader_task.cancel()
            try:
                await reader_task
            except asyncio.CancelledError:
                pass
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    async def publish_cancel(self, run_id: str) -> None:
        if self._client is None:
            raise RuntimeError("RedisControlBus has not been started")
        await self._client.publish(cancel_channel(run_id), "cancel")

    @asynccontextmanager
    async def subscribe_cancel(self, run_id: str) -> AsyncIterator[asyncio.Event]:
        if self._client is None:
            raise RuntimeError("RedisControlBus has not been started")
        pubsub = self._client.pubsub()
        channel = cancel_channel(run_id)
        await pubsub.subscribe(channel)
        cancel_event = asyncio.Event()

        async def _reader() -> None:
            async for message in pubsub.listen():
                if message.get("type") == "message":
                    cancel_event.set()
                    return

        reader_task = asyncio.create_task(_reader())
        try:
            yield cancel_event
        finally:
            reader_task.cancel()
            try:
                await reader_task
            except asyncio.CancelledError:
                pass
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    async def check_rate_limit(self, tenant_id: str, limit_per_min: int) -> bool:
        if limit_per_min <= 0:
            return True
        if self._client is None or self._rate_script is None:
            raise RuntimeError("RedisControlBus has not been started")
        now_ms = int(time.time() * 1000)
        allowed = await self._rate_script(
            keys=[f"tree:ratelimit:{tenant_id}"],
            args=[now_ms, 60_000, limit_per_min, uuid.uuid4().hex],
        )
        return int(allowed) == 1
