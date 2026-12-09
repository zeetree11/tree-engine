from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from fastapi import FastAPI, Request, Response

from app.config import Settings
from app.executor.engine import AgentExecutor, MockAgentExecutor
from app.executor.react_engine import OpenAICompatibleLLMClient, ReActAgentExecutor
from app.executor.worker import AsyncAgentWorker
from app.gateway.routes import router
from app.messaging.broker import InMemoryTaskBroker, KafkaTaskBroker, TaskBroker
from app.messaging.pubsub import ControlBus, InMemoryControlBus, RedisControlBus
from app.observability.metrics import MetricsRegistry
from app.storage.repository import AsyncRunRepository


@dataclass
class RuntimeContainer:
    settings: Settings
    repo: AsyncRunRepository
    broker: TaskBroker
    bus: ControlBus
    executor: AgentExecutor
    metrics: MetricsRegistry = field(default_factory=MetricsRegistry)

    async def start(self) -> None:
        await self.repo.init_schema()
        await self.broker.start()
        await self.bus.start()

    async def close(self) -> None:
        await self.bus.close()
        await self.broker.close()
        await self.repo.close()


def build_executor(settings: Settings) -> AgentExecutor:
    if settings.llm_base_url and settings.llm_api_key:
        return ReActAgentExecutor(
            llm_client=OpenAICompatibleLLMClient(
                base_url=settings.llm_base_url,
                api_key=settings.llm_api_key,
            ),
            model=settings.llm_model,
        )
    return MockAgentExecutor()


def build_container(settings: Settings) -> RuntimeContainer:
    repo = AsyncRunRepository(settings.database_url)
    if settings.tree_engine_mode == "prod":
        broker: TaskBroker = KafkaTaskBroker(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            runs_topic=settings.kafka_runs_topic,
            dlq_topic=settings.kafka_dlq_topic,
            consumer_group=settings.kafka_consumer_group,
            num_partitions=settings.kafka_partitions,
        )
        bus: ControlBus = RedisControlBus(settings.redis_url)
    else:
        broker = InMemoryTaskBroker(
            runs_topic=settings.kafka_runs_topic,
            dlq_topic=settings.kafka_dlq_topic,
            num_partitions=settings.kafka_partitions,
        )
        bus = InMemoryControlBus()

    return RuntimeContainer(
        settings=settings,
        repo=repo,
        broker=broker,
        bus=bus,
        executor=build_executor(settings),
    )


def create_app(
    settings: Settings | None = None,
    *,
    container: RuntimeContainer | None = None,
    embed_worker: bool = False,
) -> FastAPI:
    cfg = settings or Settings()
    runtime = container or build_container(cfg)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.container = runtime
        owns_lifecycle = container is None
        if owns_lifecycle:
            await runtime.start()

        worker: AsyncAgentWorker | None = None
        worker_task: asyncio.Task[None] | None = None
        if embed_worker:
            worker = AsyncAgentWorker(
                worker_id=cfg.worker_id,
                repo=runtime.repo,
                broker=runtime.broker,
                bus=runtime.bus,
                executor=runtime.executor,
                concurrency=cfg.worker_concurrency,
                lease_ttl_seconds=cfg.lease_ttl_seconds,
                heartbeat_interval_seconds=cfg.heartbeat_interval_seconds,
                reaper_interval_seconds=cfg.reaper_interval_seconds,
                metrics=runtime.metrics,
            )
            worker_task = asyncio.create_task(worker.run_forever())
            app.state.worker = worker

        try:
            yield
        finally:
            if worker is not None and worker_task is not None:
                worker.stop()
                worker_task.cancel()
                try:
                    await worker_task
                except asyncio.CancelledError:
                    pass
            if owns_lifecycle:
                await runtime.close()

    app = FastAPI(
        title="Tree-Engine",
        version="0.1.0",
        description="Distributed Async Agent Execution Runtime (FastAPI + Kafka + Redis + PostgreSQL)",
        lifespan=lifespan,
    )
    app.state.container = runtime

    @app.middleware("http")
    async def trace_and_metrics_middleware(request: Request, call_next) -> Response:
        trace_id = request.headers.get("X-Trace-Id") or uuid.uuid4().hex[:16]
        request.state.trace_id = trace_id
        started = time.perf_counter()
        response = await call_next(request)
        elapsed = time.perf_counter() - started
        response.headers["X-Trace-Id"] = trace_id
        # Collapse dynamic path segments (e.g. /v1/runs/<id>) to prevent metric cardinality explosion
        route = request.scope.get("route")
        path_label = getattr(route, "path", request.url.path)
        runtime.metrics.observe(
            "tree_engine_http_request_duration_seconds",
            elapsed,
            method=request.method,
            path=path_label,
            status=str(response.status_code),
        )
        return response

    app.include_router(router)
    return app
