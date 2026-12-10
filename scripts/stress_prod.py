"""Production-target HTTP load & concurrent SSE reconnect stress script for Tree-Engine.

Designed to target a live `docker compose up` cluster (PostgreSQL + Redis + Kafka + Gateway + Workers):
    python scripts/stress_prod.py --base-url http://127.0.0.1:8000 --runs 500 --concurrency 40 --sse-clients 40
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import time

import httpx


def _pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1))))
    return ordered[idx]


def _parse_seq(frame: str) -> tuple[int, str]:
    seq = 0
    ev = ""
    for line in frame.strip().splitlines():
        if line.startswith("id:"):
            seq = int(line[3:].strip())
        elif line.startswith("event:"):
            ev = line[6:].strip()
    return seq, ev


async def _verify_sse_reconnect(client: httpx.AsyncClient, base_url: str, run_id: str) -> bool:
    """Connect SSE, deliberately drop after 2 events, reconnect with Last-Event-ID, verify 0 gaps/dups."""
    part1: list[int] = []
    async with client.stream("GET", f"{base_url}/v1/runs/{run_id}/events") as resp:
        if resp.status_code != 200:
            return False
        buf = ""
        async for chunk in resp.aiter_text():
            buf += chunk
            while "\n\n" in buf:
                frame, buf = buf.split("\n\n", 1)
                if not frame.strip() or frame.strip().startswith(":"):
                    continue
                seq, ev = _parse_seq(frame)
                part1.append(seq)
                if len(part1) >= 2 or ev in {"run.completed", "run.failed", "run.cancelled", "run.dead_letter"}:
                    break
            if len(part1) >= 2:
                break

    if not part1:
        return False
    last_id = part1[-1]
    await asyncio.sleep(0.05)

    part2: list[int] = []
    async with client.stream(
        "GET",
        f"{base_url}/v1/runs/{run_id}/events",
        headers={"Last-Event-ID": str(last_id)},
    ) as resp:
        if resp.status_code != 200:
            return False
        buf = ""
        async for chunk in resp.aiter_text():
            buf += chunk
            while "\n\n" in buf:
                frame, buf = buf.split("\n\n", 1)
                if not frame.strip() or frame.strip().startswith(":"):
                    continue
                seq, _ = _parse_seq(frame)
                part2.append(seq)

    combined = part1 + part2
    return combined == list(range(1, len(combined) + 1))


async def run_stress(base_url: str, total_runs: int, concurrency: int, sse_clients: int, step_delay_ms: int) -> None:
    base = base_url.rstrip("/")
    latencies_ms: list[float] = []
    run_ids: list[str] = []
    status_counts: dict[int, int] = {}
    sem = asyncio.Semaphore(concurrency)

    limits = httpx.Limits(
        max_connections=max(100, concurrency * 2),
        max_keepalive_connections=concurrency,
        keepalive_expiry=2.0,
    )
    transport = httpx.AsyncHTTPTransport(retries=2, limits=limits)
    async with httpx.AsyncClient(timeout=30.0, transport=transport) as client:
        # 1) Burst submission test
        t0 = time.perf_counter()

        async def _submit(idx: int) -> None:
            async with sem:
                s = time.perf_counter()
                resp = await client.post(
                    f"{base}/v1/runs",
                    json={
                        "tenant_id": f"stress-t-{idx % 20}",
                        "session_id": f"stress-s-{idx % 60}",
                        "prompt": f"prod stress run #{idx}",
                        "metadata": {"steps": 3, "step_delay_ms": step_delay_ms},
                    },
                    headers={"Idempotency-Key": f"stress-{int(t0)}-{idx}"},
                )
                latencies_ms.append((time.perf_counter() - s) * 1000.0)
                status_counts[resp.status_code] = status_counts.get(resp.status_code, 0) + 1
                if resp.status_code == 202:
                    run_ids.append(resp.json()["run"]["id"])

        await asyncio.gather(*[_submit(i) for i in range(total_runs)])
        submit_sec = time.perf_counter() - t0

        # 2) Concurrent SSE disconnect & Last-Event-ID resume verification on a sample
        sample = run_ids[: min(sse_clients, len(run_ids))]
        sse_results = await asyncio.gather(*[_verify_sse_reconnect(client, base, rid) for rid in sample])
        sse_ok = sum(1 for ok in sse_results if ok)

        # 3) Poll until all submitted runs drain from Kafka & finish
        drain_start = time.perf_counter()
        completed = 0
        for _ in range(300):
            m = (await client.get(f"{base}/metrics")).json()
            completed = int(m["runs_by_status"].get("completed", 0))
            in_flight = int(m["runs_by_status"].get("queued", 0)) + int(m["runs_by_status"].get("running", 0))
            if in_flight == 0:
                break
            await asyncio.sleep(0.2)
        drain_sec = time.perf_counter() - drain_start

        prom_text = (await client.get(f"{base}/metrics/prometheus")).text

    print("=== Tree-Engine 生产集群压测报告 ===")
    print(f"  目标服务        : {base}")
    print(f"  提交总量        : {total_runs} runs | 并发={concurrency} | HTTP状态={json.dumps(status_counts)}")
    print(f"  网关提交 QPS    : {total_runs / submit_sec:.1f} req/s (总耗时 {submit_sec:.2f}s)")
    print(
        f"  网关提交延迟(ms): P50={_pct(latencies_ms, 50):.2f} | P95={_pct(latencies_ms, 95):.2f} | "
        f"P99={_pct(latencies_ms, 99):.2f} | mean={statistics.mean(latencies_ms):.2f}"
    )
    print(f"  并发 SSE 续传   : {sse_ok}/{len(sample)} 零丢失零重复")
    print(f"  队列排空耗时    : {drain_sec:.2f}s (累计 completed={completed})")
    print(f"  Prometheus 采样 : {len(prom_text.splitlines())} 行指标正常暴露")


def main() -> None:
    parser = argparse.ArgumentParser(description="Tree-Engine Production Stress & SSE Reconnect Test")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--runs", type=int, default=300)
    parser.add_argument("--concurrency", type=int, default=30)
    parser.add_argument("--sse-clients", type=int, default=30)
    parser.add_argument("--step-delay-ms", type=int, default=40)
    args = parser.parse_args()
    asyncio.run(run_stress(args.base_url, args.runs, args.concurrency, args.sse_clients, args.step_delay_ms))


if __name__ == "__main__":
    main()
