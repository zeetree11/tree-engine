from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator

from app.domain.models import TERMINAL_EVENT_TYPES, TERMINAL_STATUSES, RunEventRecord
from app.messaging.pubsub import ControlBus
from app.storage.repository import AsyncRunRepository


def format_sse_event(event: RunEventRecord) -> str:
    """Format a RunEventRecord as an SSE frame carrying `id: <seq>` for Last-Event-ID resume."""
    data = json.dumps(
        {
            "run_id": event.run_id,
            "seq": event.seq,
            "attempt_epoch": event.attempt_epoch,
            "event_type": event.event_type,
            "payload": event.payload,
            "created_at": event.created_at.isoformat(),
        },
        ensure_ascii=False,
    )
    return f"id: {event.seq}\nevent: {event.event_type}\ndata: {data}\n\n"


async def stream_run_events(
    *,
    run_id: str,
    repo: AsyncRunRepository,
    bus: ControlBus,
    last_event_id: int = 0,
    keepalive_seconds: float = 15.0,
) -> AsyncIterator[str]:
    """Gapless SSE stream supporting arbitrary client reconnect via `Last-Event-ID`.

    Algorithm eliminating the catch-up/live race window:
      1. Subscribe to live ControlBus events FIRST so newly published events buffer in memory.
      2. Query authoritative event log (`seq > last_event_id`) and yield them in order.
      3. Drain live buffer, discarding any `seq <= cursor` (exact deduplication) and streaming
         only `seq > cursor` until a terminal event arrives or the run reaches a terminal status.
    """
    cursor = max(0, last_event_id)

    async with bus.subscribe_events(run_id) as live_queue:
        # Phase 1: DB catch-up (authoritative persisted events after client's Last-Event-ID)
        backlog = await repo.list_events_after(run_id, after_seq=cursor)
        for event in backlog:
            if event.seq <= cursor:
                continue
            cursor = event.seq
            yield format_sse_event(event)
            if event.event_type in TERMINAL_EVENT_TYPES:
                return

        # If the run is already terminal (e.g., client reconnected with Last-Event-ID >= terminal seq), finish cleanly
        current_run = await repo.get_run(run_id)
        if current_run is None or current_run.status in TERMINAL_STATUSES:
            # Drain any final event that committed between backlog query and status read
            tail = await repo.list_events_after(run_id, after_seq=cursor)
            for event in tail:
                if event.seq > cursor:
                    cursor = event.seq
                    yield format_sse_event(event)
            return

        # Phase 2: Seamless switch to live Pub/Sub stream with strict seq deduplication
        while True:
            try:
                event = await asyncio.wait_for(live_queue.get(), timeout=keepalive_seconds)
            except TimeoutError:
                # Re-check DB in case a terminal transition happened without a delivered Pub/Sub frame
                fresh = await repo.get_run(run_id)
                if fresh is None or fresh.status in TERMINAL_STATUSES:
                    tail = await repo.list_events_after(run_id, after_seq=cursor)
                    for tail_evt in tail:
                        if tail_evt.seq > cursor:
                            cursor = tail_evt.seq
                            yield format_sse_event(tail_evt)
                    return
                yield ": keepalive\n\n"
                continue

            if event.seq <= cursor:
                continue
            # If a gap ever occurs in Pub/Sub delivery, backfill missing seqs from DB immediately
            if event.seq > cursor + 1:
                missing = await repo.list_events_after(run_id, after_seq=cursor)
                for m_evt in missing:
                    if m_evt.seq > cursor:
                        cursor = m_evt.seq
                        yield format_sse_event(m_evt)
                        if m_evt.event_type in TERMINAL_EVENT_TYPES:
                            return
                continue

            cursor = event.seq
            yield format_sse_event(event)
            if event.event_type in TERMINAL_EVENT_TYPES:
                return
