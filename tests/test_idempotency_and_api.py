from __future__ import annotations

import httpx

from app.gateway.app import RuntimeContainer


async def test_idempotency_key_deduplicates_and_detects_payload_conflict(
    client: httpx.AsyncClient,
    container: RuntimeContainer,
) -> None:
    payload = {"tenant_id": "acme", "session_id": "s1", "prompt": "分析季度财报"}
    headers = {"Idempotency-Key": "idem-001"}

    r1 = await client.post("/v1/runs", json=payload, headers=headers)
    assert r1.status_code == 202
    data1 = r1.json()
    assert data1["deduplicated"] is False
    assert data1["partition_key"] == "acme:s1"
    run_id = data1["run"]["id"]

    # Replay exact same request with same Idempotency-Key -> same run_id, deduplicated=True
    r2 = await client.post("/v1/runs", json=payload, headers=headers)
    assert r2.status_code == 202
    data2 = r2.json()
    assert data2["deduplicated"] is True
    assert data2["run"]["id"] == run_id

    # Same Idempotency-Key with a DIFFERENT payload -> 409 Conflict
    r3 = await client.post(
        "/v1/runs",
        json={"tenant_id": "acme", "session_id": "s1", "prompt": "完全不同的任务"},
        headers=headers,
    )
    assert r3.status_code == 409

    # Only 1 run was created in storage
    stats = await container.repo.stats()
    assert stats["total_runs"] == 1
    assert stats["queued"] == 1


async def test_tenant_sliding_window_rate_limit(
    client: httpx.AsyncClient,
    container: RuntimeContainer,
) -> None:
    container.settings.tenant_rate_limit_per_min = 2

    r1 = await client.post("/v1/runs", json={"tenant_id": "limited", "session_id": "a", "prompt": "p1"})
    r2 = await client.post("/v1/runs", json={"tenant_id": "limited", "session_id": "a", "prompt": "p2"})
    r3 = await client.post("/v1/runs", json={"tenant_id": "limited", "session_id": "a", "prompt": "p3"})
    r_other = await client.post("/v1/runs", json={"tenant_id": "other", "session_id": "a", "prompt": "p4"})

    assert r1.status_code == 202
    assert r2.status_code == 202
    assert r3.status_code == 429
    assert r_other.status_code == 202


async def test_healthz_and_metrics_endpoints(client: httpx.AsyncClient) -> None:
    await client.post("/v1/runs", json={"tenant_id": "t1", "session_id": "s1", "prompt": "hello"})

    health = await client.get("/healthz")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert health.json()["runs"]["queued"] == 1

    metrics = await client.get("/metrics")
    assert metrics.status_code == 200
    assert metrics.json()["runs_by_status"]["total_runs"] == 1
    assert metrics.json()["dlq_open_count"] == 0

    runs = await client.get("/v1/runs?limit=10")
    assert runs.status_code == 200
    assert len(runs.json()) == 1
    assert runs.json()[0]["prompt"] == "hello"

    console = await client.get("/")
    assert console.status_code == 200
    assert "Tree-Engine 控制台" in console.text
