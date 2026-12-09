from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter, Header, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse, PlainTextResponse, StreamingResponse

from app.domain.models import (
    CheckpointNotFoundError,
    CheckpointRecord,
    DeadLetterRecord,
    IdempotencyConflictError,
    RunCreateRequest,
    RunCreateResponse,
    RunEventRecord,
    RunForkRequest,
    RunForkResponse,
    RunNotFoundError,
    RunRecord,
    TaskEnvelope,
)
from app.gateway.sse import stream_run_events
from app.storage.tables import utcnow

router = APIRouter()
_CONSOLE_HTML = Path(__file__).resolve().parent / "static" / "index.html"


@router.get("/", response_class=HTMLResponse, include_in_schema=False)
async def console_ui() -> HTMLResponse:
    return HTMLResponse(_CONSOLE_HTML.read_text(encoding="utf-8"))


@router.get("/healthz")
async def healthz(request: Request) -> dict[str, object]:
    container = request.app.state.container
    counts = await container.repo.stats()
    return {
        "status": "ok",
        "mode": container.settings.tree_engine_mode,
        "runs": counts,
    }


@router.get("/metrics")
async def metrics(request: Request) -> dict[str, object]:
    container = request.app.state.container
    counts = await container.repo.stats()
    dlq_open = await container.repo.list_dlq(status="open")
    return {
        "mode": container.settings.tree_engine_mode,
        "runs_by_status": counts,
        "dlq_open_count": len(dlq_open),
    }


@router.get("/metrics/prometheus", response_class=PlainTextResponse)
async def metrics_prometheus(request: Request) -> PlainTextResponse:
    container = request.app.state.container
    counts = await container.repo.stats()
    dlq_open = await container.repo.list_dlq(status="open")
    extra_gauges = {
        "tree_engine_runs_by_status": {
            (("status", k),): float(v) for k, v in counts.items() if k != "total_runs"
        },
        "tree_engine_dlq_open_runs": {(): float(len(dlq_open))},
    }
    body = container.metrics.render_prometheus(extra_gauges=extra_gauges)
    return PlainTextResponse(body, media_type="text/plain; version=0.0.4; charset=utf-8")


@router.post("/v1/runs", response_model=RunCreateResponse, status_code=status.HTTP_202_ACCEPTED)
async def create_run(
    body: RunCreateRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> RunCreateResponse:
    container = request.app.state.container
    trace_id = getattr(request.state, "trace_id", None)

    allowed = await container.bus.check_rate_limit(body.tenant_id, container.settings.tenant_rate_limit_per_min)
    if not allowed:
        container.metrics.inc("tree_engine_rate_limited_total", tenant=body.tenant_id)
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=f"Tenant '{body.tenant_id}' exceeded rate limit",
        )

    try:
        run, queued_event, deduplicated = await container.repo.create_run(
            body,
            default_max_retries=container.settings.default_max_retries,
            idempotency_key=idempotency_key,
        )
    except IdempotencyConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    container.metrics.inc(
        "tree_engine_runs_submitted_total",
        tenant=body.tenant_id,
        deduplicated=str(deduplicated).lower(),
    )

    envelope = TaskEnvelope(
        run_id=run.id,
        tenant_id=run.tenant_id,
        session_id=run.session_id,
        enqueued_at=utcnow(),
        reason="initial",
        trace_id=trace_id,
    )

    if not deduplicated:
        if queued_event is not None:
            await container.bus.publish_event(queued_event)
        await container.broker.publish_run(envelope)

    return RunCreateResponse(run=run, deduplicated=deduplicated, partition_key=envelope.partition_key)


@router.get("/v1/runs", response_model=list[RunRecord])
async def list_runs(
    request: Request,
    limit: int = Query(default=30, ge=1, le=100),
) -> list[RunRecord]:
    container = request.app.state.container
    return await container.repo.list_runs(limit=limit)


@router.get("/v1/runs/{run_id}", response_model=RunRecord)
async def get_run(run_id: str, request: Request) -> RunRecord:
    container = request.app.state.container
    run = await container.repo.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Run '{run_id}' not found")
    return run


@router.get("/v1/runs/{run_id}/history", response_model=list[RunEventRecord])
async def get_run_history(
    run_id: str,
    request: Request,
    after_seq: int = Query(default=0, ge=0),
) -> list[RunEventRecord]:
    container = request.app.state.container
    run = await container.repo.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Run '{run_id}' not found")
    return await container.repo.list_events_after(run_id, after_seq=after_seq)


@router.get("/v1/runs/{run_id}/checkpoints", response_model=list[CheckpointRecord])
async def get_run_checkpoints(run_id: str, request: Request) -> list[CheckpointRecord]:
    container = request.app.state.container
    run = await container.repo.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Run '{run_id}' not found")
    return await container.repo.list_checkpoints(run_id)


@router.post("/v1/runs/{run_id}/fork", response_model=RunForkResponse, status_code=status.HTTP_202_ACCEPTED)
async def fork_run(
    run_id: str,
    request: Request,
    body: RunForkRequest | None = None,
) -> RunForkResponse:
    container = request.app.state.container
    req = body or RunForkRequest()

    try:
        new_run, forked_event, forked_step = await container.repo.fork_run(run_id, req)
    except RunNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Run '{run_id}' not found") from exc
    except CheckpointNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    container.metrics.inc("tree_engine_runs_forked_total", tenant=new_run.tenant_id)
    await container.bus.publish_event(forked_event)

    envelope = TaskEnvelope(
        run_id=new_run.id,
        tenant_id=new_run.tenant_id,
        session_id=new_run.session_id,
        enqueued_at=utcnow(),
        reason=f"fork:{run_id}@step{forked_step}",
        trace_id=getattr(request.state, "trace_id", None),
    )
    await container.broker.publish_run(envelope)

    return RunForkResponse(
        run=new_run,
        parent_run_id=run_id,
        forked_from_step=forked_step,
        partition_key=envelope.partition_key,
    )


@router.get("/v1/runs/{run_id}/events")
async def sse_run_events(
    run_id: str,
    request: Request,
    last_event_id_header: str | None = Header(default=None, alias="Last-Event-ID"),
    after_seq: int | None = Query(default=None, ge=0),
) -> StreamingResponse:
    container = request.app.state.container
    run = await container.repo.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Run '{run_id}' not found")

    resume_seq = 0
    if after_seq is not None:
        resume_seq = after_seq
    elif last_event_id_header:
        try:
            resume_seq = max(0, int(last_event_id_header.strip()))
        except ValueError:
            resume_seq = 0

    async def _tracked_stream():
        container.metrics.inc_gauge("tree_engine_active_sse_streams", 1.0)
        try:
            async for frame in stream_run_events(
                run_id=run_id,
                repo=container.repo,
                bus=container.bus,
                last_event_id=resume_seq,
                keepalive_seconds=container.settings.sse_keepalive_seconds,
            ):
                yield frame
        finally:
            container.metrics.inc_gauge("tree_engine_active_sse_streams", -1.0)

    return StreamingResponse(
        _tracked_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.post("/v1/runs/{run_id}/cancel")
async def cancel_run(run_id: str, request: Request) -> dict[str, object]:
    container = request.app.state.container
    try:
        run, cancelled_event, already_terminal = await container.repo.request_cancel(run_id)
    except RunNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Run '{run_id}' not found") from exc

    if cancelled_event is not None:
        await container.bus.publish_event(cancelled_event)
    if not already_terminal:
        await container.bus.publish_cancel(run_id)

    return {
        "run_id": run.id,
        "status": run.status.value,
        "cancel_requested": run.cancel_requested,
        "already_terminal": already_terminal,
    }


@router.get("/v1/dlq", response_model=list[DeadLetterRecord])
async def list_dlq(
    request: Request,
    status_filter: str | None = Query(default="open", alias="status"),
) -> list[DeadLetterRecord]:
    container = request.app.state.container
    return await container.repo.list_dlq(status=status_filter)


@router.post("/v1/dlq/{run_id}/replay")
async def replay_dlq(run_id: str, request: Request) -> dict[str, object]:
    container = request.app.state.container
    try:
        run, queued_event = await container.repo.replay_dlq_run(run_id)
    except RunNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Run '{run_id}' not found") from exc
    except Exception as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    await container.bus.publish_event(queued_event)
    container.metrics.inc("tree_engine_dlq_replays_total")
    envelope = TaskEnvelope(
        run_id=run.id,
        tenant_id=run.tenant_id,
        session_id=run.session_id,
        enqueued_at=utcnow(),
        reason="dlq_replay",
        trace_id=getattr(request.state, "trace_id", None),
    )
    partition = await container.broker.publish_run(envelope)
    return {"run_id": run.id, "status": run.status.value, "replayed_to_partition": partition}
