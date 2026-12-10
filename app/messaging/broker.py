from __future__ import annotations

import asyncio
import hashlib
import json
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from app.domain.models import TaskEnvelope


def partition_for_key(key: str, num_partitions: int) -> int:
    """Deterministic partition routing so the same tenant:session always hits the same partition."""
    if num_partitions <= 1:
        return 0
    digest = hashlib.sha256(key.encode("utf-8")).digest()
    return int.from_bytes(digest[:4], "big") % num_partitions


@dataclass(slots=True)
class BrokerMessage:
    topic: str
    partition: int
    offset: int
    envelope: TaskEnvelope


MessageHandler = Callable[[BrokerMessage], Awaitable[None]]
CanAcceptFn = Callable[[], bool]


class TaskBroker(ABC):
    """Abstract Topic/Partition/Consumer-Group broker interface with backpressure support."""

    @abstractmethod
    async def start(self) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    async def publish_run(self, envelope: TaskEnvelope) -> int:
        """Publish a run envelope to the runs topic, returning its assigned partition."""

    @abstractmethod
    async def publish_dlq(self, envelope: TaskEnvelope, error: str) -> None:
        """Publish an exhausted/poison run envelope to the dead-letter topic."""

    @abstractmethod
    async def consume_runs(
        self,
        consumer_id: str,
        handler: MessageHandler,
        stop_event: asyncio.Event,
        *,
        can_accept: CanAcceptFn | None = None,
    ) -> None:
        """Consume messages in a consumer group with manual offset commit and pause/resume backpressure.

        When `can_accept` returns False (worker concurrency pool saturated), the broker pauses
        fetching new records while keeping consumer group heartbeats alive to prevent
        `max.poll.interval.ms` rebalance storms.
        """


class InMemoryTaskBroker(TaskBroker):
    """Multi-partition in-memory broker mirroring Kafka Topic/Partition/Consumer-Group semantics.

    Used in `TREE_ENGINE_MODE=local` and automated tests without requiring a running Kafka cluster.
    """

    def __init__(
        self,
        runs_topic: str = "agent.runs",
        dlq_topic: str = "agent.runs.dlq",
        num_partitions: int = 6,
    ) -> None:
        self.runs_topic = runs_topic
        self.dlq_topic = dlq_topic
        self.num_partitions = max(1, num_partitions)
        self._partitions: list[asyncio.Queue[BrokerMessage]] = [asyncio.Queue() for _ in range(self.num_partitions)]
        self._offsets: list[int] = [0 for _ in range(self.num_partitions)]
        self._committed_offsets: list[int] = [0 for _ in range(self.num_partitions)]
        self.dlq_messages: list[dict[str, object]] = []
        self._notify = asyncio.Event()
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        self._notify.set()

    async def publish_run(self, envelope: TaskEnvelope) -> int:
        part = partition_for_key(envelope.partition_key, self.num_partitions)
        async with self._lock:
            offset = self._offsets[part]
            self._offsets[part] += 1
            msg = BrokerMessage(topic=self.runs_topic, partition=part, offset=offset, envelope=envelope)
            await self._partitions[part].put(msg)
            self._notify.set()
        return part

    async def publish_dlq(self, envelope: TaskEnvelope, error: str) -> None:
        self.dlq_messages.append(
            {
                "topic": self.dlq_topic,
                "partition": partition_for_key(envelope.run_id, max(1, self.num_partitions // 2)),
                "envelope": envelope.model_dump(mode="json"),
                "error": error,
            }
        )

    def committed_offset(self, partition: int) -> int:
        return self._committed_offsets[partition]

    def pending_count(self) -> int:
        return sum(q.qsize() for q in self._partitions)

    async def _pop_next_message(self, preferred_start: int) -> BrokerMessage | None:
        async with self._lock:
            for i in range(self.num_partitions):
                part = (preferred_start + i) % self.num_partitions
                if not self._partitions[part].empty():
                    return self._partitions[part].get_nowait()
            self._notify.clear()
            return None

    async def consume_runs(
        self,
        consumer_id: str,
        handler: MessageHandler,
        stop_event: asyncio.Event,
        *,
        can_accept: CanAcceptFn | None = None,
    ) -> None:
        cursor = partition_for_key(consumer_id, self.num_partitions)
        while not stop_event.is_set():
            if can_accept is not None and not can_accept():
                # Backpressure: pause pulling until a concurrency slot frees up
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=0.01)
                except TimeoutError:
                    pass
                continue

            msg = await self._pop_next_message(cursor)
            if msg is None:
                notify_task = asyncio.create_task(self._notify.wait())
                stop_task = asyncio.create_task(stop_event.wait())
                done, pending = await asyncio.wait({notify_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
                for task in pending:
                    task.cancel()
                for task in done:
                    _ = task.exception() if not task.cancelled() else None
                continue

            cursor = (msg.partition + 1) % self.num_partitions
            await handler(msg)
            # Manual offset commit immediately after handler completes (Claim-Before-Commit)
            self._committed_offsets[msg.partition] = max(self._committed_offsets[msg.partition], msg.offset + 1)


class KafkaTaskBroker(TaskBroker):
    """Production Kafka broker powered by `aiokafka` with Claim-Before-Commit & pause/resume backpressure.

    Design for long-running Agent tasks (30s..10m):
      - `handler(msg)` performs a fast DB CAS claim (`claim_run`) and dispatches long execution to
        the worker's bounded asyncio pool, returning in milliseconds so `getmany()` keeps polling
        well within `max_poll_interval_ms` (no rebalance storms).
      - When the worker's concurrency pool is full (`can_accept() == False`), all assigned
        partitions are paused via `consumer.pause(...)` while lightweight polls keep the group
        heartbeat alive; partitions resume as soon as capacity frees up.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        runs_topic: str = "agent.runs",
        dlq_topic: str = "agent.runs.dlq",
        consumer_group: str = "tree-engine-workers",
        num_partitions: int = 6,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.runs_topic = runs_topic
        self.dlq_topic = dlq_topic
        self.consumer_group = consumer_group
        self.num_partitions = num_partitions
        self._producer = None

    async def start(self) -> None:
        from aiokafka import AIOKafkaProducer

        last_err: Exception | None = None
        for attempt in range(1, 21):
            producer = AIOKafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                acks="all",
                enable_idempotence=True,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
            )
            try:
                await producer.start()
                self._producer = producer
                return
            except Exception as exc:
                last_err = exc
                try:
                    await producer.stop()
                except Exception:
                    pass
                if attempt < 20:
                    await asyncio.sleep(1.5)
        raise RuntimeError(f"KafkaTaskBroker producer failed to connect after retries: {last_err}") from last_err

    async def close(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None

    async def publish_run(self, envelope: TaskEnvelope) -> int:
        if self._producer is None:
            raise RuntimeError("KafkaTaskBroker producer has not been started")
        record_meta = await self._producer.send_and_wait(
            self.runs_topic,
            key=envelope.partition_key,
            value=envelope.model_dump(mode="json"),
        )
        return int(record_meta.partition)

    async def publish_dlq(self, envelope: TaskEnvelope, error: str) -> None:
        if self._producer is None:
            raise RuntimeError("KafkaTaskBroker producer has not been started")
        payload = {"envelope": envelope.model_dump(mode="json"), "error": error}
        await self._producer.send_and_wait(self.dlq_topic, key=envelope.run_id, value=payload)

    async def consume_runs(
        self,
        consumer_id: str,
        handler: MessageHandler,
        stop_event: asyncio.Event,
        *,
        can_accept: CanAcceptFn | None = None,
    ) -> None:
        from aiokafka import AIOKafkaConsumer, TopicPartition

        consumer = None
        last_err: Exception | None = None
        for attempt in range(1, 21):
            if stop_event.is_set():
                return
            candidate = AIOKafkaConsumer(
                self.runs_topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.consumer_group,
                client_id=consumer_id,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                max_poll_records=4,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            )
            try:
                await candidate.start()
                consumer = candidate
                break
            except Exception as exc:
                last_err = exc
                try:
                    await candidate.stop()
                except Exception:
                    pass
                if attempt < 20:
                    await asyncio.sleep(1.5)
        if consumer is None:
            raise RuntimeError(f"KafkaTaskBroker consumer failed to connect after retries: {last_err}") from last_err
        paused = False
        try:
            while not stop_event.is_set():
                assigned = consumer.assignment()
                if can_accept is not None and not can_accept():
                    if assigned and not paused:
                        consumer.pause(*assigned)
                        paused = True
                    # Poll while paused to keep Kafka consumer group heartbeats alive;
                    # aiokafka requires max_records >= 1 even when all partitions are paused.
                    await consumer.getmany(timeout_ms=200, max_records=1)
                    continue

                if paused and assigned:
                    consumer.resume(*assigned)
                    paused = False

                batches = await consumer.getmany(timeout_ms=500, max_records=4)
                for _tp, records in batches.items():
                    for record in records:
                        if stop_event.is_set():
                            break
                        envelope = TaskEnvelope.model_validate(record.value)
                        msg = BrokerMessage(
                            topic=record.topic,
                            partition=record.partition,
                            offset=record.offset,
                            envelope=envelope,
                        )
                        await handler(msg)
                        await consumer.commit({TopicPartition(record.topic, record.partition): record.offset + 1})
        finally:
            await consumer.stop()
