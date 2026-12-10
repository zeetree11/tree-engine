from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import and_, event, func, inspect, or_, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.domain.models import (
    TERMINAL_STATUSES,
    CheckpointNotFoundError,
    CheckpointRecord,
    DeadLetterRecord,
    EventType,
    IdempotencyConflictError,
    RunCreateRequest,
    RunEventRecord,
    RunForkRequest,
    RunNotFoundError,
    RunRecord,
    RunStatus,
    StaleEpochError,
)
from app.domain.state_machine import assert_valid_transition
from app.storage.tables import (
    Base,
    DeadLetterRow,
    IdempotencyKeyRow,
    RunCheckpointRow,
    RunEventRow,
    RunRow,
    utcnow,
)


def _as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _canonical_request_hash(req: RunCreateRequest) -> str:
    payload = {
        "tenant_id": req.tenant_id,
        "session_id": req.session_id,
        "prompt": req.prompt,
        "max_retries": req.max_retries,
        "metadata": req.metadata,
    }
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _to_run_record(row: RunRow) -> RunRecord:
    return RunRecord(
        id=row.id,
        tenant_id=row.tenant_id,
        session_id=row.session_id,
        prompt=row.prompt,
        status=RunStatus(row.status),
        attempt_epoch=row.attempt_epoch,
        retry_count=row.retry_count,
        max_retries=row.max_retries,
        worker_id=row.worker_id,
        lease_expires_at=_as_utc(row.lease_expires_at),
        cancel_requested=bool(row.cancel_requested),
        parent_run_id=row.parent_run_id,
        forked_from_step=row.forked_from_step,
        metadata=json.loads(row.metadata_json or "{}"),
        result=json.loads(row.result_json) if row.result_json is not None else None,
        error_message=row.error_message,
        created_at=_as_utc(row.created_at) or utcnow(),
        updated_at=_as_utc(row.updated_at) or utcnow(),
    )


def _to_event_record(row: RunEventRow) -> RunEventRecord:
    return RunEventRecord(
        id=row.id,
        run_id=row.run_id,
        seq=row.seq,
        attempt_epoch=row.attempt_epoch,
        event_type=row.event_type,
        payload=json.loads(row.payload_json or "{}"),
        created_at=_as_utc(row.created_at) or utcnow(),
    )


def _to_checkpoint_record(row: RunCheckpointRow) -> CheckpointRecord:
    return CheckpointRecord(
        id=row.id,
        run_id=row.run_id,
        step_index=row.step_index,
        attempt_epoch=row.attempt_epoch,
        state=json.loads(row.state_json or "{}"),
        created_at=_as_utc(row.created_at) or utcnow(),
    )


def _to_dlq_record(row: DeadLetterRow) -> DeadLetterRecord:
    return DeadLetterRecord(
        id=row.id,
        run_id=row.run_id,
        tenant_id=row.tenant_id,
        session_id=row.session_id,
        reason=row.reason,
        last_error=row.last_error,
        retry_count=row.retry_count,
        replayed_count=row.replayed_count,
        status=row.status,
        created_at=_as_utc(row.created_at) or utcnow(),
        updated_at=_as_utc(row.updated_at) or utcnow(),
    )


class AsyncRunRepository:
    """Authoritative async state store with idempotency, Fencing Token CAS, checkpoints, and DLQ."""

    def __init__(self, database_url: str) -> None:
        self.database_url = database_url
        if database_url.startswith("sqlite"):
            self.engine: AsyncEngine = create_async_engine(database_url, future=True, connect_args={"timeout": 15})

            @event.listens_for(self.engine.sync_engine, "connect")
            def _configure_sqlite(dbapi_conn: Any, _connection_record: Any) -> None:
                cursor = dbapi_conn.cursor()
                cursor.execute("PRAGMA journal_mode=WAL;")
                cursor.execute("PRAGMA synchronous=NORMAL;")
                cursor.execute("PRAGMA busy_timeout=5000;")
                cursor.close()
        else:
            self.engine = create_async_engine(
                database_url,
                future=True,
                pool_size=20,
                max_overflow=30,
                pool_pre_ping=True,
            )

        self.session_factory = async_sessionmaker(self.engine, expire_on_commit=False)

    async def init_schema(self) -> None:
        async with self.engine.begin() as conn:
            if not self.database_url.startswith("sqlite"):
                # Serialize concurrent cold-start DDL across Gateway + Worker containers
                await conn.execute(text("SELECT pg_advisory_xact_lock(7373001)"))
            await conn.run_sync(Base.metadata.create_all)

            def _migrate_runs_lineage(sync_conn: Any) -> None:
                cols = {col["name"] for col in inspect(sync_conn).get_columns("runs")}
                if "parent_run_id" not in cols:
                    sync_conn.execute(text("ALTER TABLE runs ADD COLUMN parent_run_id VARCHAR(36)"))
                if "forked_from_step" not in cols:
                    sync_conn.execute(text("ALTER TABLE runs ADD COLUMN forked_from_step INTEGER"))

            await conn.run_sync(_migrate_runs_lineage)

    async def close(self) -> None:
        await self.engine.dispose()

    async def _insert_event_in_tx(
        self,
        session: AsyncSession,
        run_id: str,
        epoch: int,
        event_type: str,
        payload: dict[str, Any],
    ) -> RunEventRecord:
        max_seq = await session.scalar(select(func.max(RunEventRow.seq)).where(RunEventRow.run_id == run_id))
        next_seq = int(max_seq or 0) + 1
        row = RunEventRow(
            run_id=run_id,
            seq=next_seq,
            attempt_epoch=epoch,
            event_type=event_type,
            payload_json=json.dumps(payload, ensure_ascii=False),
            created_at=utcnow(),
        )
        session.add(row)
        await session.flush()
        return _to_event_record(row)

    async def create_run(
        self,
        req: RunCreateRequest,
        *,
        default_max_retries: int = 3,
        idempotency_key: str | None = None,
    ) -> tuple[RunRecord, RunEventRecord | None, bool]:
        """Create a queued run with optional Idempotency-Key deduplication.

        Returns `(run, queued_event_or_none, deduplicated)`.
        """
        req_hash = _canonical_request_hash(req)
        max_retries = default_max_retries if req.max_retries is None else req.max_retries

        try:
            async with self.session_factory() as session:
                async with session.begin():
                    if idempotency_key:
                        existing_key = await session.scalar(
                            select(IdempotencyKeyRow).where(
                                and_(
                                    IdempotencyKeyRow.tenant_id == req.tenant_id,
                                    IdempotencyKeyRow.idempotency_key == idempotency_key,
                                )
                            )
                        )
                        if existing_key is not None:
                            if existing_key.request_hash != req_hash:
                                raise IdempotencyConflictError(
                                    f"Idempotency-Key '{idempotency_key}' was already used with a different payload"
                                )
                            existing_run = await session.get(RunRow, existing_key.run_id)
                            if existing_run is None:
                                raise RunNotFoundError(existing_key.run_id)
                            return _to_run_record(existing_run), None, True

                    now = utcnow()
                    run_id = uuid.uuid4().hex
                    run_row = RunRow(
                        id=run_id,
                        tenant_id=req.tenant_id,
                        session_id=req.session_id,
                        prompt=req.prompt,
                        status=RunStatus.QUEUED.value,
                        attempt_epoch=0,
                        retry_count=0,
                        max_retries=max_retries,
                        cancel_requested=False,
                        metadata_json=json.dumps(req.metadata, ensure_ascii=False),
                        created_at=now,
                        updated_at=now,
                    )
                    session.add(run_row)
                    await session.flush()

                    if idempotency_key:
                        session.add(
                            IdempotencyKeyRow(
                                tenant_id=req.tenant_id,
                                idempotency_key=idempotency_key,
                                request_hash=req_hash,
                                run_id=run_id,
                                created_at=now,
                            )
                        )

                    event = await self._insert_event_in_tx(
                        session,
                        run_id=run_id,
                        epoch=0,
                        event_type=EventType.RUN_QUEUED.value,
                        payload={"tenant_id": req.tenant_id, "session_id": req.session_id},
                    )
                    return _to_run_record(run_row), event, False
        except IntegrityError as exc:
            # Concurrent duplicate request raced on UNIQUE(tenant_id, idempotency_key): re-read cleanly
            if not idempotency_key:
                raise
            async with self.session_factory() as session:
                existing_key = await session.scalar(
                    select(IdempotencyKeyRow).where(
                        and_(
                            IdempotencyKeyRow.tenant_id == req.tenant_id,
                            IdempotencyKeyRow.idempotency_key == idempotency_key,
                        )
                    )
                )
                if existing_key is None:
                    raise
                if existing_key.request_hash != req_hash:
                    raise IdempotencyConflictError(
                        f"Idempotency-Key '{idempotency_key}' was already used with a different payload"
                    ) from exc
                existing_run = await session.get(RunRow, existing_key.run_id)
                if existing_run is None:
                    raise RunNotFoundError(existing_key.run_id) from exc
                return _to_run_record(existing_run), None, True

    async def get_run(self, run_id: str) -> RunRecord | None:
        async with self.session_factory() as session:
            row = await session.get(RunRow, run_id)
            return _to_run_record(row) if row is not None else None

    async def list_runs(self, limit: int = 30) -> list[RunRecord]:
        async with self.session_factory() as session:
            rows = list(
                (
                    await session.scalars(
                        select(RunRow).order_by(RunRow.created_at.desc()).limit(max(1, min(limit, 100)))
                    )
                ).all()
            )
            return [_to_run_record(r) for r in rows]

    async def claim_run(
        self,
        run_id: str,
        worker_id: str,
        lease_ttl_seconds: float,
        *,
        now: datetime | None = None,
    ) -> tuple[RunRecord, RunEventRecord] | None:
        """Atomically claim a queued (or expired-lease running) run and bump its Fencing Token (`attempt_epoch`)."""
        ts = now or utcnow()
        lease_until = ts + timedelta(seconds=lease_ttl_seconds)

        async with self.session_factory() as session:
            async with session.begin():
                stmt = (
                    update(RunRow)
                    .where(
                        and_(
                            RunRow.id == run_id,
                            RunRow.cancel_requested.is_(False),
                            or_(
                                RunRow.status == RunStatus.QUEUED.value,
                                and_(
                                    RunRow.status == RunStatus.RUNNING.value,
                                    RunRow.lease_expires_at.is_not(None),
                                    RunRow.lease_expires_at < ts,
                                ),
                            ),
                        )
                    )
                    .values(
                        status=RunStatus.RUNNING.value,
                        attempt_epoch=RunRow.attempt_epoch + 1,
                        worker_id=worker_id,
                        lease_expires_at=lease_until,
                        updated_at=ts,
                    )
                )
                result = await session.execute(stmt)
                if result.rowcount != 1:
                    return None

                row = await session.get(RunRow, run_id)
                assert row is not None
                event = await self._insert_event_in_tx(
                    session,
                    run_id=run_id,
                    epoch=row.attempt_epoch,
                    event_type=EventType.RUN_STARTED.value,
                    payload={"worker_id": worker_id, "attempt_epoch": row.attempt_epoch},
                )
                return _to_run_record(row), event

    async def renew_lease(
        self,
        run_id: str,
        epoch: int,
        worker_id: str,
        lease_ttl_seconds: float,
        *,
        now: datetime | None = None,
    ) -> bool:
        """Extend the lease only if the worker still holds the active Fencing Token (`attempt_epoch`)."""
        ts = now or utcnow()
        lease_until = ts + timedelta(seconds=lease_ttl_seconds)
        async with self.session_factory() as session:
            async with session.begin():
                res = await session.execute(
                    update(RunRow)
                    .where(
                        and_(
                            RunRow.id == run_id,
                            RunRow.attempt_epoch == epoch,
                            RunRow.worker_id == worker_id,
                            RunRow.status == RunStatus.RUNNING.value,
                        )
                    )
                    .values(lease_expires_at=lease_until, updated_at=ts)
                )
                return res.rowcount == 1

    async def append_event(
        self,
        run_id: str,
        epoch: int,
        event_type: str,
        payload: dict[str, Any],
    ) -> RunEventRecord:
        """Append a run event guarded by Fencing Token (`attempt_epoch`)."""
        async with self.session_factory() as session:
            async with session.begin():
                row = await session.get(RunRow, run_id)
                if row is None:
                    raise RunNotFoundError(run_id)
                if row.status != RunStatus.RUNNING.value or row.attempt_epoch != epoch:
                    raise StaleEpochError(
                        f"Stale Fencing Token for run {run_id}: expected epoch={row.attempt_epoch} "
                        f"(status={row.status}), got epoch={epoch}"
                    )
                return await self._insert_event_in_tx(session, run_id, epoch, event_type, payload)

    async def save_checkpoint(
        self,
        run_id: str,
        epoch: int,
        step_index: int,
        state: dict[str, Any],
    ) -> CheckpointRecord:
        """Persist a step checkpoint guarded by Fencing Token (`attempt_epoch`)."""
        async with self.session_factory() as session:
            async with session.begin():
                row = await session.get(RunRow, run_id)
                if row is None:
                    raise RunNotFoundError(run_id)
                if row.status != RunStatus.RUNNING.value or row.attempt_epoch != epoch:
                    raise StaleEpochError(
                        f"Stale Fencing Token on checkpoint for run {run_id}: active={row.attempt_epoch}, got={epoch}"
                    )

                existing = await session.scalar(
                    select(RunCheckpointRow).where(
                        and_(RunCheckpointRow.run_id == run_id, RunCheckpointRow.step_index == step_index)
                    )
                )
                serialized = json.dumps(state, ensure_ascii=False)
                now = utcnow()
                if existing is not None:
                    existing.attempt_epoch = epoch
                    existing.state_json = serialized
                    existing.created_at = now
                    await session.flush()
                    return _to_checkpoint_record(existing)

                cp = RunCheckpointRow(
                    run_id=run_id,
                    step_index=step_index,
                    attempt_epoch=epoch,
                    state_json=serialized,
                    created_at=now,
                )
                session.add(cp)
                await session.flush()
                return _to_checkpoint_record(cp)

    async def get_latest_checkpoint(self, run_id: str) -> CheckpointRecord | None:
        async with self.session_factory() as session:
            row = await session.scalar(
                select(RunCheckpointRow)
                .where(RunCheckpointRow.run_id == run_id)
                .order_by(RunCheckpointRow.step_index.desc())
                .limit(1)
            )
            return _to_checkpoint_record(row) if row is not None else None

    async def list_checkpoints(self, run_id: str) -> list[CheckpointRecord]:
        async with self.session_factory() as session:
            rows = list(
                (
                    await session.scalars(
                        select(RunCheckpointRow)
                        .where(RunCheckpointRow.run_id == run_id)
                        .order_by(RunCheckpointRow.step_index.asc())
                    )
                ).all()
            )
            return [_to_checkpoint_record(r) for r in rows]

    async def fork_run(
        self,
        parent_run_id: str,
        req: RunForkRequest,
    ) -> tuple[RunRecord, RunEventRecord, int]:
        """Deterministically fork a new run from a historical Checkpoint (Time-Travel).

        The parent run's rows, events, and checkpoints remain completely immutable.
        Returns `(new_run, forked_event, forked_from_step)`.
        """
        now = utcnow()
        async with self.session_factory() as session:
            async with session.begin():
                parent = await session.get(RunRow, parent_run_id)
                if parent is None:
                    raise RunNotFoundError(parent_run_id)

                if req.from_step is not None:
                    cp_row = await session.scalar(
                        select(RunCheckpointRow).where(
                            and_(
                                RunCheckpointRow.run_id == parent_run_id,
                                RunCheckpointRow.step_index == req.from_step,
                            )
                        )
                    )
                else:
                    cp_row = await session.scalar(
                        select(RunCheckpointRow)
                        .where(RunCheckpointRow.run_id == parent_run_id)
                        .order_by(RunCheckpointRow.step_index.desc())
                        .limit(1)
                    )

                if cp_row is None:
                    step_hint = f"step {req.from_step}" if req.from_step is not None else "latest step"
                    raise CheckpointNotFoundError(f"Run '{parent_run_id}' has no checkpoint at {step_hint}")

                parent_meta = json.loads(parent.metadata_json or "{}")
                merged_meta = {**parent_meta, **req.metadata_override}
                new_prompt = req.prompt if req.prompt is not None else parent.prompt
                new_session_id = req.session_id if req.session_id is not None else parent.session_id
                new_max_retries = parent.max_retries if req.max_retries is None else req.max_retries

                # Deep-copy checkpoint state; if ReAct messages exist and prompt was overridden, steer the branch
                copied_state: dict[str, Any] = json.loads(cp_row.state_json or "{}")
                if req.prompt is not None and isinstance(copied_state.get("messages"), list):
                    copied_state["messages"] = [
                        *copied_state["messages"],
                        {"role": "user", "content": req.prompt},
                    ]
                    copied_state.pop("recent_fingerprints", None)

                new_run_id = uuid.uuid4().hex
                new_run = RunRow(
                    id=new_run_id,
                    tenant_id=parent.tenant_id,
                    session_id=new_session_id,
                    prompt=new_prompt,
                    status=RunStatus.QUEUED.value,
                    attempt_epoch=0,
                    retry_count=0,
                    max_retries=new_max_retries,
                    cancel_requested=False,
                    parent_run_id=parent.id,
                    forked_from_step=cp_row.step_index,
                    metadata_json=json.dumps(merged_meta, ensure_ascii=False),
                    created_at=now,
                    updated_at=now,
                )
                session.add(new_run)
                await session.flush()

                session.add(
                    RunCheckpointRow(
                        run_id=new_run_id,
                        step_index=cp_row.step_index,
                        attempt_epoch=0,
                        state_json=json.dumps(copied_state, ensure_ascii=False),
                        created_at=now,
                    )
                )

                event = await self._insert_event_in_tx(
                    session,
                    run_id=new_run_id,
                    epoch=0,
                    event_type=EventType.RUN_FORKED.value,
                    payload={
                        "parent_run_id": parent.id,
                        "forked_from_step": cp_row.step_index,
                        "prompt_overridden": req.prompt is not None,
                        "metadata_override_keys": sorted(req.metadata_override.keys()),
                    },
                )
                return _to_run_record(new_run), event, cp_row.step_index

    async def complete_run(
        self,
        run_id: str,
        epoch: int,
        result: dict[str, Any],
    ) -> tuple[RunRecord, RunEventRecord]:
        """Atomically complete a run, rejecting stale workers via Fencing Token CAS."""
        now = utcnow()
        async with self.session_factory() as session:
            async with session.begin():
                res = await session.execute(
                    update(RunRow)
                    .where(
                        and_(
                            RunRow.id == run_id,
                            RunRow.attempt_epoch == epoch,
                            RunRow.status == RunStatus.RUNNING.value,
                        )
                    )
                    .values(
                        status=RunStatus.COMPLETED.value,
                        result_json=json.dumps(result, ensure_ascii=False),
                        lease_expires_at=None,
                        updated_at=now,
                    )
                )
                if res.rowcount != 1:
                    raise StaleEpochError(f"Cannot complete run {run_id} with stale epoch={epoch}")
                row = await session.get(RunRow, run_id)
                assert row is not None
                event = await self._insert_event_in_tx(
                    session,
                    run_id=run_id,
                    epoch=epoch,
                    event_type=EventType.RUN_COMPLETED.value,
                    payload={"result": result},
                )
                return _to_run_record(row), event

    async def request_cancel(self, run_id: str) -> tuple[RunRecord, RunEventRecord | None, bool]:
        """Request cancellation from Gateway.

        - If `queued`: transitions directly to `cancelled` and writes terminal event.
        - If `running`: marks `cancel_requested = True` so Gateway broadcasts cancel to Workers.
        - If already terminal: returns `(run, None, True)`.
        """
        now = utcnow()
        async with self.session_factory() as session:
            async with session.begin():
                row = await session.get(RunRow, run_id)
                if row is None:
                    raise RunNotFoundError(run_id)

                current = RunStatus(row.status)
                if current in TERMINAL_STATUSES:
                    return _to_run_record(row), None, True

                if current == RunStatus.QUEUED:
                    assert_valid_transition(current, RunStatus.CANCELLED)
                    row.status = RunStatus.CANCELLED.value
                    row.cancel_requested = True
                    row.updated_at = now
                    await session.flush()
                    event = await self._insert_event_in_tx(
                        session,
                        run_id=run_id,
                        epoch=row.attempt_epoch,
                        event_type=EventType.RUN_CANCELLED.value,
                        payload={"reason": "cancelled_before_start"},
                    )
                    return _to_run_record(row), event, False

                row.cancel_requested = True
                row.updated_at = now
                await session.flush()
                return _to_run_record(row), None, False

    async def mark_cancelled_by_worker(
        self,
        run_id: str,
        epoch: int,
        reason: str = "cancelled_by_user",
    ) -> tuple[RunRecord, RunEventRecord] | None:
        """Finalize cancellation from the active Worker holding `epoch`."""
        now = utcnow()
        async with self.session_factory() as session:
            async with session.begin():
                res = await session.execute(
                    update(RunRow)
                    .where(
                        and_(
                            RunRow.id == run_id,
                            RunRow.attempt_epoch == epoch,
                            RunRow.status == RunStatus.RUNNING.value,
                        )
                    )
                    .values(
                        status=RunStatus.CANCELLED.value,
                        cancel_requested=True,
                        lease_expires_at=None,
                        updated_at=now,
                    )
                )
                if res.rowcount != 1:
                    return None
                row = await session.get(RunRow, run_id)
                assert row is not None
                event = await self._insert_event_in_tx(
                    session,
                    run_id=run_id,
                    epoch=epoch,
                    event_type=EventType.RUN_CANCELLED.value,
                    payload={"reason": reason},
                )
                return _to_run_record(row), event

    async def fail_or_retry_run(
        self,
        run_id: str,
        epoch: int,
        error_message: str,
        *,
        retryable: bool = True,
    ) -> tuple[RunRecord, RunEventRecord, bool]:
        """Handle worker failure under Fencing Token guard.

        Returns `(run, event, moved_to_dlq)`.
        """
        now = utcnow()
        async with self.session_factory() as session:
            async with session.begin():
                row = await session.get(RunRow, run_id)
                if row is None:
                    raise RunNotFoundError(run_id)
                if row.status != RunStatus.RUNNING.value or row.attempt_epoch != epoch:
                    raise StaleEpochError(f"Cannot fail/retry run {run_id} with stale epoch={epoch}")

                next_retry = row.retry_count + 1
                should_retry = retryable and next_retry <= row.max_retries

                if should_retry:
                    row.status = RunStatus.QUEUED.value
                    row.retry_count = next_retry
                    row.worker_id = None
                    row.lease_expires_at = None
                    row.error_message = error_message
                    row.updated_at = now
                    await session.flush()
                    event = await self._insert_event_in_tx(
                        session,
                        run_id=run_id,
                        epoch=epoch,
                        event_type=EventType.RUN_RETRY_SCHEDULED.value,
                        payload={"retry_count": next_retry, "max_retries": row.max_retries, "error": error_message},
                    )
                    return _to_run_record(row), event, False

                # Exhausted retries or non-retryable failure -> move to Dead-Letter Queue
                reason = "max_retries_exceeded" if retryable else "non_retryable_error"
                row.status = RunStatus.DEAD_LETTER.value
                row.retry_count = next_retry
                row.worker_id = None
                row.lease_expires_at = None
                row.error_message = error_message
                row.updated_at = now

                existing_dlq = await session.scalar(select(DeadLetterRow).where(DeadLetterRow.run_id == run_id))
                if existing_dlq is not None:
                    existing_dlq.reason = reason
                    existing_dlq.last_error = error_message
                    existing_dlq.retry_count = next_retry
                    existing_dlq.status = "open"
                    existing_dlq.updated_at = now
                else:
                    session.add(
                        DeadLetterRow(
                            run_id=run_id,
                            tenant_id=row.tenant_id,
                            session_id=row.session_id,
                            reason=reason,
                            last_error=error_message,
                            retry_count=next_retry,
                            replayed_count=0,
                            status="open",
                            created_at=now,
                            updated_at=now,
                        )
                    )
                await session.flush()
                event = await self._insert_event_in_tx(
                    session,
                    run_id=run_id,
                    epoch=epoch,
                    event_type=EventType.RUN_DEAD_LETTER.value,
                    payload={"reason": reason, "retry_count": next_retry, "error": error_message},
                )
                return _to_run_record(row), event, True

    async def reap_expired_leases(self, *, now: datetime | None = None) -> list[RunRecord]:
        """Reclaim runs whose workers died (lease expired), returning runs ready for re-dispatch."""
        ts = now or utcnow()
        requeued: list[RunRecord] = []
        async with self.session_factory() as session:
            async with session.begin():
                expired_rows = list(
                    (
                        await session.scalars(
                            select(RunRow).where(
                                and_(
                                    RunRow.status == RunStatus.RUNNING.value,
                                    RunRow.lease_expires_at.is_not(None),
                                    RunRow.lease_expires_at < ts,
                                )
                            )
                        )
                    ).all()
                )
                for row in expired_rows:
                    if row.cancel_requested:
                        row.status = RunStatus.CANCELLED.value
                        row.worker_id = None
                        row.lease_expires_at = None
                        row.updated_at = ts
                        await self._insert_event_in_tx(
                            session,
                            run_id=row.id,
                            epoch=row.attempt_epoch,
                            event_type=EventType.RUN_CANCELLED.value,
                            payload={"reason": "reaped_after_cancel_request"},
                        )
                        continue

                    next_retry = row.retry_count + 1
                    if next_retry <= row.max_retries:
                        row.status = RunStatus.QUEUED.value
                        row.retry_count = next_retry
                        row.worker_id = None
                        row.lease_expires_at = None
                        row.error_message = "worker lease expired"
                        row.updated_at = ts
                        await self._insert_event_in_tx(
                            session,
                            run_id=row.id,
                            epoch=row.attempt_epoch,
                            event_type=EventType.RUN_RETRY_SCHEDULED.value,
                            payload={"reason": "lease_expired", "retry_count": next_retry},
                        )
                        requeued.append(_to_run_record(row))
                    else:
                        row.status = RunStatus.DEAD_LETTER.value
                        row.retry_count = next_retry
                        row.worker_id = None
                        row.lease_expires_at = None
                        row.error_message = "worker lease expired (max retries exceeded)"
                        row.updated_at = ts
                        existing_dlq = await session.scalar(
                            select(DeadLetterRow).where(DeadLetterRow.run_id == row.id)
                        )
                        if existing_dlq is not None:
                            existing_dlq.reason = "lease_expired_max_retries"
                            existing_dlq.last_error = row.error_message
                            existing_dlq.retry_count = next_retry
                            existing_dlq.status = "open"
                            existing_dlq.updated_at = ts
                        else:
                            session.add(
                                DeadLetterRow(
                                    run_id=row.id,
                                    tenant_id=row.tenant_id,
                                    session_id=row.session_id,
                                    reason="lease_expired_max_retries",
                                    last_error=row.error_message,
                                    retry_count=next_retry,
                                    replayed_count=0,
                                    status="open",
                                    created_at=ts,
                                    updated_at=ts,
                                )
                            )
                        await self._insert_event_in_tx(
                            session,
                            run_id=row.id,
                            epoch=row.attempt_epoch,
                            event_type=EventType.RUN_DEAD_LETTER.value,
                            payload={"reason": "lease_expired_max_retries", "retry_count": next_retry},
                        )
        return requeued

    async def list_events_after(self, run_id: str, after_seq: int = 0, limit: int = 500) -> list[RunEventRecord]:
        async with self.session_factory() as session:
            rows = list(
                (
                    await session.scalars(
                        select(RunEventRow)
                        .where(and_(RunEventRow.run_id == run_id, RunEventRow.seq > after_seq))
                        .order_by(RunEventRow.seq.asc())
                        .limit(limit)
                    )
                ).all()
            )
            return [_to_event_record(r) for r in rows]

    async def list_dlq(self, status: str | None = "open") -> list[DeadLetterRecord]:
        async with self.session_factory() as session:
            stmt = select(DeadLetterRow).order_by(DeadLetterRow.updated_at.desc())
            if status:
                stmt = stmt.where(DeadLetterRow.status == status)
            rows = list((await session.scalars(stmt)).all())
            return [_to_dlq_record(r) for r in rows]

    async def replay_dlq_run(self, run_id: str) -> tuple[RunRecord, RunEventRecord]:
        """Reset a dead-lettered run back to `queued` for manual/operator replay."""
        now = utcnow()
        async with self.session_factory() as session:
            async with session.begin():
                row = await session.get(RunRow, run_id)
                if row is None:
                    raise RunNotFoundError(run_id)
                assert_valid_transition(RunStatus(row.status), RunStatus.QUEUED)

                row.status = RunStatus.QUEUED.value
                row.retry_count = 0
                row.cancel_requested = False
                row.worker_id = None
                row.lease_expires_at = None
                row.error_message = None
                row.updated_at = now

                dlq = await session.scalar(select(DeadLetterRow).where(DeadLetterRow.run_id == run_id))
                if dlq is not None:
                    dlq.status = "replayed"
                    dlq.replayed_count += 1
                    dlq.updated_at = now

                await session.flush()
                event = await self._insert_event_in_tx(
                    session,
                    run_id=run_id,
                    epoch=row.attempt_epoch,
                    event_type=EventType.RUN_QUEUED.value,
                    payload={"reason": "dlq_replay"},
                )
                return _to_run_record(row), event

    async def stats(self) -> dict[str, int]:
        async with self.session_factory() as session:
            rows = (
                await session.execute(select(RunRow.status, func.count(RunRow.id)).group_by(RunRow.status))
            ).all()
            counts = {status.value: 0 for status in RunStatus}
            for status_val, cnt in rows:
                counts[str(status_val)] = int(cnt)
            counts["total_runs"] = sum(counts.values())
            return counts
