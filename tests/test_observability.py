from __future__ import annotations

import httpx

from app.domain.models import TaskEnvelope
from app.executor.worker import AsyncAgentWorker
from app.gateway.app import RuntimeContainer
from app.storage.tables import utcnow


async def test_trace_id_propagation_and_prometheus_metrics_endpoint(
    client: httpx.AsyncClient,
    container: RuntimeContainer,
) -> None:
    # 1) Custom X-Trace-Id is preserved in response
    r1 = await client.post(
        "/v1/runs",
        json={
            "tenant_id": "obs",
            "session_id": "s1",
            "prompt": "可观测性测试",
            "metadata": {"steps": 1, "step_delay_ms": 0},
        },
        headers={"X-Trace-Id": "trace-abc-123"},
    )
    assert r1.status_code == 202
    assert r1.headers.get("X-Trace-Id") == "trace-abc-123"
    run_id = r1.json()["run"]["id"]

    # 2) Missing X-Trace-Id gets auto-generated
    r2 = await client.get(f"/v1/runs/{run_id}")
    assert r2.status_code == 200
    assert len(r2.headers.get("X-Trace-Id", "")) >= 8

    # 3) Run through Worker so terminal & duration metrics populate
    worker = AsyncAgentWorker(
        worker_id="worker-obs",
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=container.executor,
        metrics=container.metrics,
    )
    await worker.process_envelope(
        TaskEnvelope(run_id=run_id, tenant_id="obs", session_id="s1", enqueued_at=utcnow(), trace_id="trace-abc-123")
    )

    # 4) Prometheus exposition format includes counters, gauges, and latency histogram buckets
    prom = await client.get("/metrics/prometheus")
    assert prom.status_code == 200
    assert "text/plain" in prom.headers["content-type"]
    text = prom.text
    assert 'tree_engine_runs_submitted_total{deduplicated="false",tenant="obs"} 1' in text
    assert 'tree_engine_runs_terminal_total{status="completed"} 1' in text
    assert "tree_engine_http_request_duration_seconds_bucket" in text
    assert "tree_engine_run_duration_seconds_count" in text
    assert 'tree_engine_runs_by_status{status="completed"} 1' in text
