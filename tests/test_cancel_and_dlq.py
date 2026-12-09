from __future__ import annotations

import asyncio

import httpx

from app.domain.models import EventType, RunStatus
from app.executor.worker import AsyncAgentWorker
from app.gateway.app import RuntimeContainer


async def test_cancel_queued_run_immediately(client: httpx.AsyncClient, container: RuntimeContainer) -> None:
    resp = await client.post("/v1/runs", json={"tenant_id": "t1", "session_id": "c1", "prompt": "待取消任务"})
    run_id = resp.json()["run"]["id"]

    cancel_resp = await client.post(f"/v1/runs/{run_id}/cancel")
    assert cancel_resp.status_code == 200
    assert cancel_resp.json()["status"] == RunStatus.CANCELLED.value

    run = await container.repo.get_run(run_id)
    assert run is not None and run.status == RunStatus.CANCELLED


async def test_cross_node_cancel_aborts_running_worker_promptly(
    client: httpx.AsyncClient,
    container: RuntimeContainer,
) -> None:
    worker = AsyncAgentWorker(
        worker_id="worker-cancel-node",
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=container.executor,
    )
    worker_task = asyncio.create_task(worker.run_forever())

    try:
        resp = await client.post(
            "/v1/runs",
            json={
                "tenant_id": "t1",
                "session_id": "c2",
                "prompt": "超长耗时任务",
                "metadata": {"steps": 20, "step_delay_ms": 80},
            },
        )
        run_id = resp.json()["run"]["id"]

        # Wait until worker starts executing step 1
        for _ in range(50):
            cur = await container.repo.get_run(run_id)
            if cur and cur.status == RunStatus.RUNNING:
                break
            await asyncio.sleep(0.02)

        # Gateway receives cancel request and broadcasts via ControlBus to remote Worker
        cancel_resp = await client.post(f"/v1/runs/{run_id}/cancel")
        assert cancel_resp.status_code == 200
        assert cancel_resp.json()["cancel_requested"] is True

        # Worker should stop promptly and transition run to CANCELLED
        for _ in range(50):
            cur = await container.repo.get_run(run_id)
            if cur and cur.status == RunStatus.CANCELLED:
                break
            await asyncio.sleep(0.02)

        final = await container.repo.get_run(run_id)
        assert final is not None
        assert final.status == RunStatus.CANCELLED

        events = await container.repo.list_events_after(run_id, after_seq=0)
        assert events[-1].event_type == EventType.RUN_CANCELLED.value
        # Aborted well before finishing all 20 steps
        completed_cps = [e for e in events if e.event_type == EventType.CHECKPOINT_SAVED.value]
        assert len(completed_cps) < 10
    finally:
        worker.stop()
        await worker_task


async def test_transient_retry_succeeds_and_exhausted_failure_moves_to_dlq_with_replay(
    client: httpx.AsyncClient,
    container: RuntimeContainer,
) -> None:
    worker = AsyncAgentWorker(
        worker_id="worker-dlq",
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=container.executor,
        retry_base_delay_seconds=0.01,
    )
    worker_task = asyncio.create_task(worker.run_forever())

    try:
        # 1) Transient failure: fails on epoch 1 & 2, succeeds on epoch 3
        r_retry = await client.post(
            "/v1/runs",
            json={
                "tenant_id": "t1",
                "session_id": "retry-ok",
                "prompt": "偶发故障自动重试",
                "max_retries": 3,
                "metadata": {"steps": 2, "step_delay_ms": 0, "fail_until_attempt": 2},
            },
        )
        retry_id = r_retry.json()["run"]["id"]

        for _ in range(80):
            cur = await container.repo.get_run(retry_id)
            if cur and cur.status == RunStatus.COMPLETED:
                break
            await asyncio.sleep(0.02)

        retry_final = await container.repo.get_run(retry_id)
        assert retry_final is not None
        assert retry_final.status == RunStatus.COMPLETED
        assert retry_final.attempt_epoch == 3
        assert retry_final.retry_count == 2

        # 2) Permanent failure -> exhausts max_retries=1 -> moves to DLQ
        r_dlq = await client.post(
            "/v1/runs",
            json={
                "tenant_id": "t1",
                "session_id": "poison",
                "prompt": "毒丸任务",
                "max_retries": 1,
                "metadata": {"steps": 2, "step_delay_ms": 0, "always_fail": True},
            },
        )
        dlq_id = r_dlq.json()["run"]["id"]

        for _ in range(80):
            cur = await container.repo.get_run(dlq_id)
            if cur and cur.status == RunStatus.DEAD_LETTER:
                break
            await asyncio.sleep(0.02)

        dlq_run = await container.repo.get_run(dlq_id)
        assert dlq_run is not None
        assert dlq_run.status == RunStatus.DEAD_LETTER
        assert len(container.broker.dlq_messages) == 1

        dlq_list = await client.get("/v1/dlq")
        assert dlq_list.status_code == 200
        assert any(item["run_id"] == dlq_id for item in dlq_list.json())

        # Replay via operator endpoint resets status to queued and re-enqueues
        worker.stop()
        await worker_task

        replay_resp = await client.post(f"/v1/dlq/{dlq_id}/replay")
        assert replay_resp.status_code == 200
        assert replay_resp.json()["status"] == RunStatus.QUEUED.value

        replayed_list = await client.get("/v1/dlq?status=replayed")
        assert replayed_list.json()[0]["replayed_count"] == 1
    finally:
        worker.stop()
        if not worker_task.done():
            await worker_task
