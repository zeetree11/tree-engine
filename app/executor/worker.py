from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from app.domain.models import EventType, StaleEpochError, TaskEnvelope
from app.executor.engine import AgentExecutor, ExecutionContext, NonRetryableExecutionError
from app.messaging.broker import BrokerMessage, TaskBroker
from app.messaging.pubsub import ControlBus
from app.observability.metrics import MetricsRegistry
from app.storage.repository import AsyncRunRepository
from app.storage.tables import utcnow

logger = logging.getLogger("tree_engine.worker")


class AsyncAgentWorker:
    """Distributed async Worker pool consuming from Kafka/Memory Broker with full fault tolerance.

    Guarantees:
      - Atomic CAS claim with monotonically increasing Fencing Token (`attempt_epoch`)
      - Background lease heartbeat renewal (auto-aborts execution if leadership is lost)
      - Cross-node real-time Cancel via Redis/Memory ControlBus
      - Step-level Checkpoint persistence and resume after crash/retry
      - Exponential backoff retries + Dead-Letter Queue (DLQ) on exhaustion
      - Periodic lease reaper reclaiming runs from dead workers
    """

    def __init__(
        self,
        *,
        worker_id: str,
        repo: AsyncRunRepository,
        broker: TaskBroker,
        bus: ControlBus,
        executor: AgentExecutor,
        concurrency: int = 4,
        lease_ttl_seconds: float = 15.0,
        heartbeat_interval_seconds: float = 4.0,
        reaper_interval_seconds: float = 5.0,
        retry_base_delay_seconds: float = 0.05,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        self.worker_id = worker_id
        self.repo = repo
        self.broker = broker
        self.bus = bus
        self.executor = executor
        self.metrics = metrics or MetricsRegistry()
        self.lease_ttl_seconds = lease_ttl_seconds
        self.heartbeat_interval_seconds = heartbeat_interval_seconds
        self.reaper_interval_seconds = reaper_interval_seconds
        self.retry_base_delay_seconds = retry_base_delay_seconds
        self._sem = asyncio.Semaphore(max(1, concurrency))
        self._stop_event = asyncio.Event()
        self._active_tasks: set[asyncio.Task[Any]] = set()
        self._retry_tasks: set[asyncio.Task[Any]] = set()

    async def process_envelope(self, envelope: TaskEnvelope) -> None:
        """Process a single run envelope end-to-end (callable directly in tests or via Broker consumer)."""
        claimed = await self.repo.claim_run(envelope.run_id, self.worker_id, self.lease_ttl_seconds)
        if claimed is None:
            # Already completed, cancelled, or actively held by another healthy worker
            return

        run, start_event = claimed
        epoch = run.attempt_epoch
        started_at = time.perf_counter()
        self.metrics.inc_gauge("tree_engine_active_worker_runs", 1.0, worker=self.worker_id)
        await self.bus.publish_event(start_event)

        checkpoint = await self.repo.get_latest_checkpoint(run.id)
        lost_lease = asyncio.Event()

        async def _emit(event_type: str, payload: dict[str, Any]) -> None:
            evt = await self.repo.append_event(run.id, epoch, event_type, payload)
            await self.bus.publish_event(evt)

        async def _save_checkpoint(step_index: int, state: dict[str, Any]) -> None:
            cp = await self.repo.save_checkpoint(run.id, epoch, step_index, state)
            evt = await self.repo.append_event(
                run.id,
                epoch,
                EventType.CHECKPOINT_SAVED.value,
                {"step_index": cp.step_index, "attempt_epoch": epoch},
            )
            await self.bus.publish_event(evt)

        ctx = ExecutionContext(
            run=run,
            epoch=epoch,
            checkpoint=checkpoint,
            emit=_emit,
            save_checkpoint=_save_checkpoint,
        )

        async with self.bus.subscribe_cancel(run.id) as cancel_event:
            exec_task = asyncio.create_task(self.executor.execute(ctx))

            async def _heartbeat_loop() -> None:
                while not exec_task.done():
                    await asyncio.sleep(self.heartbeat_interval_seconds)
                    if exec_task.done():
                        break
                    ok = await self.repo.renew_lease(run.id, epoch, self.worker_id, self.lease_ttl_seconds)
                    if not ok:
                        lost_lease.set()
                        exec_task.cancel()
                        return
                    # Also poll DB cancel_requested flag in case a Pub/Sub signal raced before subscribe
                    fresh = await self.repo.get_run(run.id)
                    if fresh is not None and fresh.cancel_requested:
                        cancel_event.set()
                        exec_task.cancel()
                        return

            async def _cancel_watcher() -> None:
                await cancel_event.wait()
                if not exec_task.done():
                    exec_task.cancel()

            hb_task = asyncio.create_task(_heartbeat_loop())
            cancel_task = asyncio.create_task(_cancel_watcher())

            try:
                # Re-check cancel_requested right after subscribing to eliminate subscribe race
                latest = await self.repo.get_run(run.id)
                if latest is not None and latest.cancel_requested:
                    cancel_event.set()
                    exec_task.cancel()

                result = await exec_task
            except asyncio.CancelledError:
                if lost_lease.is_set():
                    self.metrics.inc("tree_engine_fencing_rejections_total")
                    logger.warning("Worker %s lost lease for run %s (epoch=%d)", self.worker_id, run.id, epoch)
                    return
                if cancel_event.is_set():
                    cancelled = await self.repo.mark_cancelled_by_worker(run.id, epoch)
                    if cancelled is not None:
                        _, cancel_evt = cancelled
                        await self.bus.publish_event(cancel_evt)
                        self.metrics.inc("tree_engine_runs_terminal_total", status="cancelled")
                        self.metrics.observe(
                            "tree_engine_run_duration_seconds",
                            time.perf_counter() - started_at,
                            status="cancelled",
                        )
                    return
                # Graceful worker shutdown: do not mark failed; let lease expire or re-queue
                raise
            except StaleEpochError:
                self.metrics.inc("tree_engine_fencing_rejections_total")
                logger.warning("Worker %s fenced out of run %s (stale epoch=%d)", self.worker_id, run.id, epoch)
                return
            except Exception as exc:
                retryable = not isinstance(exc, NonRetryableExecutionError)
                try:
                    updated, evt, moved_to_dlq = await self.repo.fail_or_retry_run(
                        run.id, epoch, str(exc), retryable=retryable
                    )
                except StaleEpochError:
                    self.metrics.inc("tree_engine_fencing_rejections_total")
                    return
                await self.bus.publish_event(evt)
                if moved_to_dlq:
                    self.metrics.inc("tree_engine_runs_terminal_total", status="dead_letter")
                    self.metrics.observe(
                        "tree_engine_run_duration_seconds",
                        time.perf_counter() - started_at,
                        status="dead_letter",
                    )
                    await self.broker.publish_dlq(envelope, str(exc))
                else:
                    self.metrics.inc("tree_engine_retries_total")
                    delay = self.retry_base_delay_seconds * (2 ** max(0, updated.retry_count - 1))
                    retry_env = TaskEnvelope(
                        run_id=updated.id,
                        tenant_id=updated.tenant_id,
                        session_id=updated.session_id,
                        enqueued_at=utcnow(),
                        reason=f"retry:{updated.retry_count}",
                        trace_id=envelope.trace_id,
                    )
                    self._schedule_retry(retry_env, delay)
                return
            else:
                try:
                    _, done_evt = await self.repo.complete_run(run.id, epoch, result)
                except StaleEpochError:
                    self.metrics.inc("tree_engine_fencing_rejections_total")
                    return
                await self.bus.publish_event(done_evt)
                self.metrics.inc("tree_engine_runs_terminal_total", status="completed")
                self.metrics.observe(
                    "tree_engine_run_duration_seconds",
                    time.perf_counter() - started_at,
                    status="completed",
                )
            finally:
                self.metrics.inc_gauge("tree_engine_active_worker_runs", -1.0, worker=self.worker_id)
                hb_task.cancel()
                cancel_task.cancel()
                for guard in (hb_task, cancel_task):
                    try:
                        await guard
                    except asyncio.CancelledError:
                        pass

    def _schedule_retry(self, envelope: TaskEnvelope, delay_seconds: float) -> None:
        async def _delayed_publish() -> None:
            if delay_seconds > 0:
                await asyncio.sleep(delay_seconds)
            if not self._stop_event.is_set():
                await self.broker.publish_run(envelope)

        task = asyncio.create_task(_delayed_publish())
        self._retry_tasks.add(task)
        task.add_done_callback(self._retry_tasks.discard)

    async def _handle_broker_message(self, msg: BrokerMessage) -> None:
        async with self._sem:
            await self.process_envelope(msg.envelope)

    async def reap_once(self) -> int:
        """Scan for expired leases and re-publish reclaimed runs onto the broker."""
        requeued = await self.repo.reap_expired_leases()
        for run in requeued:
            await self.broker.publish_run(
                TaskEnvelope(
                    run_id=run.id,
                    tenant_id=run.tenant_id,
                    session_id=run.session_id,
                    enqueued_at=utcnow(),
                    reason="lease_reaped",
                )
            )
        return len(requeued)

    async def _reaper_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.reaper_interval_seconds)
                break
            except TimeoutError:
                pass
            try:
                await self.reap_once()
            except Exception:
                logger.exception("Lease reaper sweep failed")

    async def run_forever(self) -> None:
        """Start consumer + lease reaper loops until `stop()` is called."""
        self._stop_event.clear()
        reaper_task = asyncio.create_task(self._reaper_loop())
        try:
            await self.broker.consume_runs(self.worker_id, self._handle_broker_message, self._stop_event)
        finally:
            self._stop_event.set()
            reaper_task.cancel()
            try:
                await reaper_task
            except asyncio.CancelledError:
                pass
            if self._retry_tasks:
                await asyncio.gather(*list(self._retry_tasks), return_exceptions=True)

    def stop(self) -> None:
        self._stop_event.set()
