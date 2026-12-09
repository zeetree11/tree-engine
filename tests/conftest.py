from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest

from app.config import Settings
from app.executor.engine import MockAgentExecutor
from app.gateway.app import RuntimeContainer, create_app
from app.messaging.broker import InMemoryTaskBroker
from app.messaging.pubsub import InMemoryControlBus
from app.storage.repository import AsyncRunRepository


@pytest.fixture
async def container(tmp_path: Path) -> AsyncIterator[RuntimeContainer]:
    db_path = tmp_path / "test_tree_engine.db"
    settings = Settings(
        tree_engine_mode="local",
        database_url=f"sqlite+aiosqlite:///{db_path.as_posix()}",
        kafka_partitions=6,
        lease_ttl_seconds=1.5,
        heartbeat_interval_seconds=0.3,
        reaper_interval_seconds=0.5,
        default_max_retries=2,
        tenant_rate_limit_per_min=50,
        sse_keepalive_seconds=1.0,
    )
    rt = RuntimeContainer(
        settings=settings,
        repo=AsyncRunRepository(settings.database_url),
        broker=InMemoryTaskBroker(num_partitions=settings.kafka_partitions),
        bus=InMemoryControlBus(),
        executor=MockAgentExecutor(),
    )
    await rt.start()
    try:
        yield rt
    finally:
        await rt.close()


@pytest.fixture
async def client(container: RuntimeContainer) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(container.settings, container=container, embed_worker=False)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c
