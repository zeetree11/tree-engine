from __future__ import annotations

from datetime import timedelta

import pytest

from app.domain.models import EventType, RunCreateRequest, RunStatus, StaleEpochError, TaskEnvelope
from app.executor.worker import AsyncAgentWorker
from app.gateway.app import RuntimeContainer
from app.storage.tables import utcnow


async def test_fencing_token_blocks_zombie_worker_after_lease_takeover(container: RuntimeContainer) -> None:
    repo = container.repo
    run, _, _ = await repo.create_run(
        RunCreateRequest(
            tenant_id="t1",
            session_id="s1",
            prompt="长任务测试",
            metadata={"steps": 3, "step_delay_ms": 0},
        )
    )

    t0 = utcnow()
    # Worker A claims run -> attempt_epoch = 1
    claimed_a = await repo.claim_run(run.id, "worker-A", lease_ttl_seconds=5.0, now=t0)
    assert claimed_a is not None
    run_a, _ = claimed_a
    assert run_a.attempt_epoch == 1

    # Worker A completes step 1 and persists checkpoint
    await repo.save_checkpoint(
        run.id,
        epoch=1,
        step_index=1,
        state={"completed_steps": [1], "outputs": ["[step 1/3] processed: 长任务测试"]},
    )

    # Lease expires (worker-A stalled/crashed); reaper reclaims and re-queues run
    reaped = await repo.reap_expired_leases(now=t0 + timedelta(seconds=10))
    assert len(reaped) == 1
    assert reaped[0].status == RunStatus.QUEUED

    # Worker B claims run -> attempt_epoch = 2
    claimed_b = await repo.claim_run(run.id, "worker-B", lease_ttl_seconds=10.0, now=t0 + timedelta(seconds=11))
    assert claimed_b is not None
    run_b, _ = claimed_b
    assert run_b.attempt_epoch == 2

    # Zombie Worker A wakes up with stale Fencing Token (epoch=1) -> every mutation MUST be rejected
    assert await repo.renew_lease(run.id, epoch=1, worker_id="worker-A", lease_ttl_seconds=10.0) is False

    with pytest.raises(StaleEpochError):
        await repo.append_event(run.id, epoch=1, event_type=EventType.STEP_DELTA.value, payload={"delta": "stale"})

    with pytest.raises(StaleEpochError):
        await repo.save_checkpoint(run.id, epoch=1, step_index=2, state={"stale": True})

    with pytest.raises(StaleEpochError):
        await repo.complete_run(run.id, epoch=1, result={"answer": "zombie overwrite"})

    # Worker B still holds valid epoch=2 and succeeds
    assert await repo.renew_lease(run.id, epoch=2, worker_id="worker-B", lease_ttl_seconds=10.0) is True
    done_run, _ = await repo.complete_run(run.id, epoch=2, result={"answer": "worker-B authoritative result"})
    assert done_run.status == RunStatus.COMPLETED
    assert done_run.result == {"answer": "worker-B authoritative result"}


async def test_worker_resumes_from_latest_checkpoint_without_repeating_done_steps(
    container: RuntimeContainer,
) -> None:
    repo = container.repo
    run, _, _ = await repo.create_run(
        RunCreateRequest(
            tenant_id="t1",
            session_id="s-resume",
            prompt="断点续跑验证",
            metadata={"steps": 3, "step_delay_ms": 0},
        )
    )

    # Simulate Worker 1 running step 1, saving checkpoint, then dying before step 2
    t0 = utcnow()
    claimed_1 = await repo.claim_run(run.id, "worker-1", lease_ttl_seconds=1.0, now=t0)
    assert claimed_1 is not None
    await repo.save_checkpoint(
        run.id,
        epoch=1,
        step_index=1,
        state={"completed_steps": [1], "outputs": ["[step 1/3] from worker-1"]},
    )

    # Reaper reclaims expired lease
    reaped = await repo.reap_expired_leases(now=t0 + timedelta(seconds=5))
    assert len(reaped) == 1

    # Worker 2 picks up the run and resumes from step 2
    worker_2 = AsyncAgentWorker(
        worker_id="worker-2",
        repo=repo,
        broker=container.broker,
        bus=container.bus,
        executor=container.executor,
    )
    await worker_2.process_envelope(
        TaskEnvelope(run_id=run.id, tenant_id="t1", session_id="s-resume", enqueued_at=utcnow())
    )

    final_run = await repo.get_run(run.id)
    assert final_run is not None
    assert final_run.status == RunStatus.COMPLETED
    assert final_run.attempt_epoch == 2
    assert final_run.result is not None
    assert final_run.result["resumed_from_step"] == 1
    assert final_run.result["steps_executed"] == [1, 2, 3]
    assert "[step 1/3] from worker-1" in final_run.result["answer"]

    # Verify step 1 was NOT re-executed by worker-2
    events = await repo.list_events_after(run.id, after_seq=0)
    step_started_epoch2 = [
        e.payload["step"] for e in events if e.event_type == EventType.STEP_STARTED.value and e.attempt_epoch == 2
    ]
    assert step_started_epoch2 == [2, 3]
