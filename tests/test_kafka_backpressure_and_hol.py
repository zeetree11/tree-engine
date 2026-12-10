from __future__ import annotations

import asyncio
from pathlib import Path

from app.domain.models import EventType, RunCreateRequest, RunStatus, TaskEnvelope
from app.executor.engine import MockAgentExecutor
from app.executor.worker import AsyncAgentWorker
from app.messaging.broker import InMemoryTaskBroker
from app.messaging.pubsub import InMemoryControlBus
from app.storage.repository import AsyncRunRepository
from app.storage.tables import utcnow


async def test_no_head_of_line_blocking_for_different_sessions_on_same_partition(tmp_path: Path) -> None:
    """Two different sessions forced onto the SAME partition (num_partitions=1):
    a fast run for tenantB MUST finish before a slow run for tenantA (zero HOL blocking).
    """
    repo = AsyncRunRepository(f"sqlite+aiosqlite:///{(tmp_path / 'hol.db').as_posix()}")
    await repo.init_schema()
    broker = InMemoryTaskBroker(num_partitions=1)
    bus = InMemoryControlBus()
    worker = AsyncAgentWorker(
        worker_id="w-hol",
        repo=repo,
        broker=broker,
        bus=bus,
        executor=MockAgentExecutor(),
        concurrency=4,
    )
    worker_task = asyncio.create_task(worker.run_forever())

    try:
        slow_run, _, _ = await repo.create_run(
            RunCreateRequest(
                tenant_id="tenantA",
                session_id="slow-s1",
                prompt="slow task",
                metadata={"steps": 4, "step_delay_ms": 90},
            )
        )
        fast_run, _, _ = await repo.create_run(
            RunCreateRequest(
                tenant_id="tenantB",
                session_id="fast-s2",
                prompt="fast task",
                metadata={"steps": 1, "step_delay_ms": 5},
            )
        )

        # Both go to partition 0; slow_run arrives first
        p_slow = await broker.publish_run(
            TaskEnvelope(run_id=slow_run.id, tenant_id="tenantA", session_id="slow-s1", enqueued_at=utcnow())
        )
        await asyncio.sleep(0.03)
        p_fast = await broker.publish_run(
            TaskEnvelope(run_id=fast_run.id, tenant_id="tenantB", session_id="fast-s2", enqueued_at=utcnow())
        )
        assert p_slow == p_fast == 0

        # Wait for fast_run to complete while slow_run is STILL running
        for _ in range(60):
            f_state = await repo.get_run(fast_run.id)
            if f_state and f_state.status == RunStatus.COMPLETED:
                break
            await asyncio.sleep(0.01)

        f_state = await repo.get_run(fast_run.id)
        s_state = await repo.get_run(slow_run.id)
        assert f_state is not None and f_state.status == RunStatus.COMPLETED
        assert s_state is not None and s_state.status == RunStatus.RUNNING

        # Wait for slow_run to finish cleanly as well
        for _ in range(100):
            s_state = await repo.get_run(slow_run.id)
            if s_state and s_state.status == RunStatus.COMPLETED:
                break
            await asyncio.sleep(0.02)
        assert s_state is not None and s_state.status == RunStatus.COMPLETED
    finally:
        worker.stop()
        await worker_task
        await repo.close()


async def test_same_session_runs_execute_strictly_in_order(tmp_path: Path) -> None:
    """Two runs in the SAME tenant:session must serialize via per-session lock (FIFO ordering)."""
    repo = AsyncRunRepository(f"sqlite+aiosqlite:///{(tmp_path / 'fifo.db').as_posix()}")
    await repo.init_schema()
    broker = InMemoryTaskBroker(num_partitions=1)
    bus = InMemoryControlBus()
    worker = AsyncAgentWorker(
        worker_id="w-fifo",
        repo=repo,
        broker=broker,
        bus=bus,
        executor=MockAgentExecutor(),
        concurrency=4,
    )
    worker_task = asyncio.create_task(worker.run_forever())

    try:
        r1, _, _ = await repo.create_run(
            RunCreateRequest(
                tenant_id="acme",
                session_id="same-sess",
                prompt="first",
                metadata={"steps": 2, "step_delay_ms": 60},
            )
        )
        r2, _, _ = await repo.create_run(
            RunCreateRequest(
                tenant_id="acme",
                session_id="same-sess",
                prompt="second",
                metadata={"steps": 1, "step_delay_ms": 5},
            )
        )

        await broker.publish_run(
            TaskEnvelope(run_id=r1.id, tenant_id="acme", session_id="same-sess", enqueued_at=utcnow())
        )
        await asyncio.sleep(0.02)
        await broker.publish_run(
            TaskEnvelope(run_id=r2.id, tenant_id="acme", session_id="same-sess", enqueued_at=utcnow())
        )

        for _ in range(100):
            s1 = await repo.get_run(r1.id)
            s2 = await repo.get_run(r2.id)
            if s1 and s2 and s1.status == RunStatus.COMPLETED and s2.status == RunStatus.COMPLETED:
                break
            await asyncio.sleep(0.02)

        e1 = await repo.list_events_after(r1.id, after_seq=0)
        e2 = await repo.list_events_after(r2.id, after_seq=0)
        r1_last_cp = [e for e in e1 if e.event_type == EventType.CHECKPOINT_SAVED.value][-1]
        r2_first_step = [e for e in e2 if e.event_type == EventType.STEP_STARTED.value][0]
        # r2 only entered step 1 AFTER r1 finished its final checkpoint and released the session lock
        assert r2_first_step.created_at >= r1_last_cp.created_at
    finally:
        worker.stop()
        await worker_task
        await repo.close()


async def test_claim_before_commit_commits_offset_immediately_without_waiting_for_long_run(tmp_path: Path) -> None:
    """Offset commits immediately after fast DB CAS claim, preventing Kafka max.poll.interval.ms rebalance."""
    repo = AsyncRunRepository(f"sqlite+aiosqlite:///{(tmp_path / 'commit.db').as_posix()}")
    await repo.init_schema()
    broker = InMemoryTaskBroker(num_partitions=1)
    bus = InMemoryControlBus()
    worker = AsyncAgentWorker(
        worker_id="w-commit",
        repo=repo,
        broker=broker,
        bus=bus,
        executor=MockAgentExecutor(),
        concurrency=2,
    )
    worker_task = asyncio.create_task(worker.run_forever())

    try:
        slow, _, _ = await repo.create_run(
            RunCreateRequest(
                tenant_id="acme",
                session_id="long-1",
                prompt="long task",
                metadata={"steps": 4, "step_delay_ms": 80},
            )
        )
        await broker.publish_run(
            TaskEnvelope(run_id=slow.id, tenant_id="acme", session_id="long-1", enqueued_at=utcnow())
        )

        # Within 80ms, offset should ALREADY be committed while the 320ms run is still RUNNING
        for _ in range(20):
            if broker.committed_offset(0) >= 1:
                break
            await asyncio.sleep(0.01)

        assert broker.committed_offset(0) == 1
        cur = await repo.get_run(slow.id)
        assert cur is not None and cur.status == RunStatus.RUNNING
    finally:
        worker.stop()
        await worker_task
        await repo.close()


async def test_backpressure_pauses_broker_pull_when_worker_pool_saturated(tmp_path: Path) -> None:
    """When concurrency=1 is saturated, the broker pauses pulling the 2nd message until slot frees."""
    repo = AsyncRunRepository(f"sqlite+aiosqlite:///{(tmp_path / 'bp.db').as_posix()}")
    await repo.init_schema()
    broker = InMemoryTaskBroker(num_partitions=2)
    bus = InMemoryControlBus()
    worker = AsyncAgentWorker(
        worker_id="w-bp",
        repo=repo,
        broker=broker,
        bus=bus,
        executor=MockAgentExecutor(),
        concurrency=1,
    )
    worker_task = asyncio.create_task(worker.run_forever())

    try:
        r1, _, _ = await repo.create_run(
            RunCreateRequest(
                tenant_id="t1",
                session_id="s1",
                prompt="slow-1",
                metadata={"steps": 3, "step_delay_ms": 80},
            )
        )
        r2, _, _ = await repo.create_run(
            RunCreateRequest(
                tenant_id="t2",
                session_id="s2",
                prompt="slow-2",
                metadata={"steps": 3, "step_delay_ms": 80},
            )
        )
        await broker.publish_run(TaskEnvelope(run_id=r1.id, tenant_id="t1", session_id="s1", enqueued_at=utcnow()))
        await broker.publish_run(TaskEnvelope(run_id=r2.id, tenant_id="t2", session_id="s2", enqueued_at=utcnow()))

        # Whichever run is pulled first occupies the sole concurrency slot; the other stays paused in the broker
        await asyncio.sleep(0.06)
        assert worker.can_accept() is False
        assert broker.pending_count() == 1
        mid_statuses = {(await repo.get_run(r1.id)).status, (await repo.get_run(r2.id)).status}  # type: ignore[union-attr]
        assert mid_statuses == {RunStatus.RUNNING, RunStatus.QUEUED}

        # Once r1 finishes, broker resumes and r2 completes cleanly
        for _ in range(100):
            s1 = await repo.get_run(r1.id)
            s2 = await repo.get_run(r2.id)
            if s1 and s2 and s1.status == RunStatus.COMPLETED and s2.status == RunStatus.COMPLETED:
                break
            await asyncio.sleep(0.02)

        assert (await repo.get_run(r1.id)).status == RunStatus.COMPLETED  # type: ignore[union-attr]
        assert (await repo.get_run(r2.id)).status == RunStatus.COMPLETED  # type: ignore[union-attr]
        assert broker.pending_count() == 0
    finally:
        worker.stop()
        await worker_task
        await repo.close()
