from __future__ import annotations

import asyncio
import json

import httpx

from app.domain.models import EventType
from app.executor.worker import AsyncAgentWorker
from app.gateway.app import RuntimeContainer
from app.gateway.sse import stream_run_events


def _parse_sse_frame(frame: str) -> dict[str, object]:
    event_id = None
    event_name = None
    data = None
    for line in frame.strip().splitlines():
        if line.startswith("id:"):
            event_id = int(line[3:].strip())
        elif line.startswith("event:"):
            event_name = line[6:].strip()
        elif line.startswith("data:"):
            data = json.loads(line[5:].strip())
    return {"id": event_id, "event": event_name, "data": data}


async def test_gapless_sse_live_stream_and_last_event_id_resume(
    client: httpx.AsyncClient,
    container: RuntimeContainer,
) -> None:
    worker = AsyncAgentWorker(
        worker_id="worker-sse",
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
                "session_id": "sse-1",
                "prompt": "流式断线续传测试",
                "metadata": {"steps": 3, "step_delay_ms": 30},
            },
        )
        assert resp.status_code == 202
        run_id = resp.json()["run"]["id"]

        # Part 1: read first 3 SSE events live, then simulate client disconnect
        first_batch: list[dict[str, object]] = []
        stream1 = stream_run_events(run_id=run_id, repo=container.repo, bus=container.bus, last_event_id=0)
        async for raw in stream1:
            if raw.startswith(":"):
                continue
            first_batch.append(_parse_sse_frame(raw))
            if len(first_batch) == 3:
                break
        await stream1.aclose()

        last_seen_seq = int(first_batch[-1]["id"])
        assert [int(e["id"]) for e in first_batch] == [1, 2, 3]

        # Simulate brief network outage while Worker keeps making progress
        await asyncio.sleep(0.05)

        # Part 2: reconnect with Last-Event-ID = 3 via HTTP SSE endpoint
        resumed_batch: list[dict[str, object]] = []
        async with client.stream(
            "GET",
            f"/v1/runs/{run_id}/events",
            headers={"Last-Event-ID": str(last_seen_seq)},
        ) as sse_resp:
            assert sse_resp.status_code == 200
            buf = ""
            async for chunk in sse_resp.aiter_text():
                buf += chunk
                while "\n\n" in buf:
                    frame, buf = buf.split("\n\n", 1)
                    if not frame.strip() or frame.strip().startswith(":"):
                        continue
                    resumed_batch.append(_parse_sse_frame(frame))

        combined = first_batch + resumed_batch
        seqs = [int(e["id"]) for e in combined]
        # Strictly contiguous 1..N with zero gaps and zero duplicates
        assert seqs == list(range(1, len(seqs) + 1))
        assert combined[-1]["event"] == EventType.RUN_COMPLETED.value

        # Verify against authoritative DB event history
        all_db_events = await container.repo.list_events_after(run_id, after_seq=0)
        assert seqs == [e.seq for e in all_db_events]
    finally:
        worker.stop()
        await worker_task
