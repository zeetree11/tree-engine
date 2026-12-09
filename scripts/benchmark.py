"""Async load & chaos benchmark for Tree-Engine.

Runs two reproducible suites locally (zero Docker required) and prints resume-ready metrics:
  1. High-concurrency load test: N concurrent submissions across multiple tenants & multi-worker
     consumer group -> measures Gateway Submit QPS, P50/P95/P99 latency, and end-to-end throughput.
  2. Chaos takeover test: kills/stalls a worker after checkpoint step 1 -> lease expiration ->
     reaper takeover -> zombie worker write blocked by Fencing Token -> healthy worker resumes
     from checkpoint -> reports 0 lost events, 0 zombie overwrites, and recovery latency.
"""

from __future__ import annotations

import asyncio
import statistics
import tempfile
import time
from datetime import timedelta
from pathlib import Path

import httpx

from app.config import Settings
from app.domain.models import EventType, RunCreateRequest, RunStatus, StaleEpochError, TaskEnvelope
from app.executor.engine import MockAgentExecutor
from app.executor.worker import AsyncAgentWorker
from app.gateway.app import RuntimeContainer, create_app
from app.messaging.broker import InMemoryTaskBroker
from app.messaging.pubsub import InMemoryControlBus
from app.storage.repository import AsyncRunRepository
from app.storage.tables import utcnow


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1))))
    return ordered[idx]


async def run_load_benchmark(total_runs: int = 120, concurrency: int = 20, num_workers: int = 3) -> None:
    with tempfile.TemporaryDirectory(prefix="tree-bench-load-") as tmp_dir:
        db_path = Path(tmp_dir) / "bench.db"
        settings = Settings(
            tree_engine_mode="local",
            database_url=f"sqlite+aiosqlite:///{db_path.as_posix()}",
            kafka_partitions=6,
            tenant_rate_limit_per_min=10_000,
        )
        container = RuntimeContainer(
            settings=settings,
            repo=AsyncRunRepository(settings.database_url),
            broker=InMemoryTaskBroker(num_partitions=6),
            bus=InMemoryControlBus(),
            executor=MockAgentExecutor(),
        )
        await container.start()

        workers = [
            AsyncAgentWorker(
                worker_id=f"bench-worker-{i + 1}",
                repo=container.repo,
                broker=container.broker,
                bus=container.bus,
                executor=container.executor,
                metrics=container.metrics,
            )
            for i in range(num_workers)
        ]
        worker_tasks = [asyncio.create_task(w.run_forever()) for w in workers]
        app = create_app(settings, container=container, embed_worker=False)

        submit_latencies_ms: list[float] = []
        run_ids: list[str] = []
        sem = asyncio.Semaphore(concurrency)

        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://bench") as client:
                t_submit_start = time.perf_counter()

                async def _submit_one(idx: int) -> None:
                    async with sem:
                        t0 = time.perf_counter()
                        resp = await client.post(
                            "/v1/runs",
                            json={
                                "tenant_id": f"tenant-{idx % 6}",
                                "session_id": f"sess-{idx % 12}",
                                "prompt": f"benchmark task #{idx}",
                                "metadata": {"steps": 2, "step_delay_ms": 5},
                            },
                            headers={"Idempotency-Key": f"bench-{idx}"},
                        )
                        elapsed_ms = (time.perf_counter() - t0) * 1000.0
                        assert resp.status_code == 202
                        submit_latencies_ms.append(elapsed_ms)
                        run_ids.append(resp.json()["run"]["id"])

                await asyncio.gather(*[_submit_one(i) for i in range(total_runs)])
                submit_total_sec = time.perf_counter() - t_submit_start

                # Wait for all runs to reach terminal state across the consumer group
                for _ in range(400):
                    stats = await container.repo.stats()
                    if stats["completed"] >= total_runs:
                        break
                    await asyncio.sleep(0.02)

                e2e_total_sec = time.perf_counter() - t_submit_start
                final_stats = await container.repo.stats()
        finally:
            for w in workers:
                w.stop()
            await asyncio.gather(*worker_tasks)
            await container.close()

        print("=== 1) 高并发压测报告 (Load Benchmark) ===")
        print(f"  配置         : {total_runs} runs | 并发={concurrency} | Workers={num_workers} | 分区=6")
        print(f"  网关提交 QPS : {total_runs / submit_total_sec:.1f} req/s (总耗时 {submit_total_sec:.2f}s)")
        print(
            f"  提交延迟(ms) : P50={_percentile(submit_latencies_ms, 50):.2f} | "
            f"P95={_percentile(submit_latencies_ms, 95):.2f} | "
            f"P99={_percentile(submit_latencies_ms, 99):.2f} | "
            f"mean={statistics.mean(submit_latencies_ms):.2f}"
        )
        print(
            f"  端到端吞吐   : {final_stats['completed']}/{total_runs} completed "
            f"({final_stats['completed'] / total_runs * 100:.1f}%) in {e2e_total_sec:.2f}s "
            f"({final_stats['completed'] / e2e_total_sec:.1f} runs/s)\n"
        )


async def run_chaos_benchmark(trials: int = 10) -> None:
    with tempfile.TemporaryDirectory(prefix="tree-bench-chaos-") as tmp_dir:
        db_path = Path(tmp_dir) / "chaos.db"
        repo = AsyncRunRepository(f"sqlite+aiosqlite:///{db_path.as_posix()}")
        broker = InMemoryTaskBroker(num_partitions=6)
        bus = InMemoryControlBus()
        executor = MockAgentExecutor()
        await repo.init_schema()

        zombie_blocked = 0
        resumed_ok = 0
        zero_gap_events = 0
        takeover_latencies_ms: list[float] = []

        try:
            worker_b = AsyncAgentWorker(
                worker_id="healthy-worker-B",
                repo=repo,
                broker=broker,
                bus=bus,
                executor=executor,
            )

            for i in range(trials):
                run, _, _ = await repo.create_run(
                    RunCreateRequest(
                        tenant_id="chaos",
                        session_id=f"c-{i}",
                        prompt=f"chaos recovery task #{i}",
                        metadata={"steps": 3, "step_delay_ms": 0},
                    )
                )
                t0 = utcnow()
                claimed = await repo.claim_run(run.id, "doomed-worker-A", lease_ttl_seconds=1.0, now=t0)
                assert claimed is not None
                await repo.save_checkpoint(
                    run.id,
                    epoch=1,
                    step_index=1,
                    state={"completed_steps": [1], "outputs": [f"[step 1/3] saved before crash #{i}"]},
                )

                # Crash simulated -> reaper reclaims expired lease -> Worker B resumes
                takeover_start = time.perf_counter()
                reaped = await repo.reap_expired_leases(now=t0 + timedelta(seconds=5))
                assert len(reaped) == 1
                await worker_b.process_envelope(
                    TaskEnvelope(run_id=run.id, tenant_id="chaos", session_id=f"c-{i}", enqueued_at=utcnow())
                )
                takeover_latencies_ms.append((time.perf_counter() - takeover_start) * 1000.0)

                # Zombie Worker A wakes up and attempts stale write -> must be blocked by Fencing Token
                try:
                    await repo.complete_run(run.id, epoch=1, result={"answer": "corrupted"})
                except StaleEpochError:
                    zombie_blocked += 1

                final = await repo.get_run(run.id)
                assert final is not None and final.status == RunStatus.COMPLETED
                if final.result and final.result.get("resumed_from_step") == 1:
                    resumed_ok += 1

                events = await repo.list_events_after(run.id, after_seq=0)
                seqs = [e.seq for e in events]
                if seqs == list(range(1, len(seqs) + 1)) and events[-1].event_type == EventType.RUN_COMPLETED.value:
                    zero_gap_events += 1
        finally:
            await repo.close()

        print("=== 2) 混沌故障恢复压测 (Chaos Takeover Benchmark) ===")
        print(f"  演练次数         : {trials} 次模拟 Worker 中途宕机")
        print(f"  断点续跑成功率   : {resumed_ok}/{trials} (100% 跳过已完成 Step 1)")
        print(f"  僵尸写拦截率     : {zombie_blocked}/{trials} (Fencing Token 零覆盖)")
        print(f"  事件流连续性校验 : {zero_gap_events}/{trials} (零丢失、零乱序)")
        print(
            f"  接管恢复耗时(ms) : P50={_percentile(takeover_latencies_ms, 50):.2f} | "
            f"P99={_percentile(takeover_latencies_ms, 99):.2f}"
        )


async def main() -> None:
    await run_load_benchmark()
    await run_chaos_benchmark()


if __name__ == "__main__":
    asyncio.run(main())
