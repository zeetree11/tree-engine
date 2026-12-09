from __future__ import annotations

import asyncio

from app.domain.models import TaskEnvelope
from app.messaging.broker import BrokerMessage, InMemoryTaskBroker, partition_for_key
from app.storage.tables import utcnow


async def test_partition_routing_is_deterministic_per_session() -> None:
    broker = InMemoryTaskBroker(num_partitions=6)

    p1 = await broker.publish_run(
        TaskEnvelope(run_id="r1", tenant_id="acme", session_id="chat-42", enqueued_at=utcnow())
    )
    p2 = await broker.publish_run(
        TaskEnvelope(run_id="r2", tenant_id="acme", session_id="chat-42", enqueued_at=utcnow())
    )
    p3 = await broker.publish_run(
        TaskEnvelope(run_id="r3", tenant_id="acme", session_id="chat-42", enqueued_at=utcnow())
    )

    assert p1 == p2 == p3 == partition_for_key("acme:chat-42", 6)


async def test_consumer_group_shares_partitions_and_commits_offsets_after_handling() -> None:
    broker = InMemoryTaskBroker(num_partitions=6)
    handled: list[tuple[str, str, int]] = []
    done = asyncio.Event()
    total = 12

    for i in range(total):
        await broker.publish_run(
            TaskEnvelope(run_id=f"run-{i}", tenant_id="acme", session_id=f"sess-{i}", enqueued_at=utcnow())
        )

    async def make_handler(worker_name: str):
        async def _handle(msg: BrokerMessage) -> None:
            await asyncio.sleep(0.005)
            handled.append((worker_name, msg.envelope.run_id, msg.partition))
            if len(handled) == total:
                done.set()

        return _handle

    stop = asyncio.Event()
    c1 = asyncio.create_task(broker.consume_runs("worker-1", await make_handler("worker-1"), stop))
    c2 = asyncio.create_task(broker.consume_runs("worker-2", await make_handler("worker-2"), stop))

    await asyncio.wait_for(done.wait(), timeout=3.0)
    stop.set()
    await asyncio.gather(c1, c2)

    # Every run processed exactly once across the consumer group
    processed_ids = [item[1] for item in handled]
    assert len(processed_ids) == total
    assert len(set(processed_ids)) == total
    # Offsets committed cleanly
    assert sum(broker.committed_offset(p) for p in range(6)) == total
