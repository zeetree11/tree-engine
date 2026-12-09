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


class TaskBroker(ABC):
    """Abstract Topic/Partition/Consumer-Group broker interface."""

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
    ) -> None:
        """Consume messages in a consumer group with manual offset commit after handler succeeds."""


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
    ) -> None:
        cursor = partition_for_key(consumer_id, self.num_partitions)
        while not stop_event.is_set():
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
            # Manual offset commit only after handler completes
            self._committed_offsets[msg.partition] = max(self._committed_offsets[msg.partition], msg.offset + 1)


class KafkaTaskBroker(TaskBroker):
    """Production Kafka broker powered by `aiokafka` with manual offset commits and keyed partitioning."""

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

        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            acks="all",
            enable_idempotence=True,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        )
        await self._producer.start()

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
    ) -> None:
        from aiokafka import AIOKafkaConsumer, TopicPartition

        consumer = AIOKafkaConsumer(
            self.runs_topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.consumer_group,
            client_id=consumer_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        )
        await consumer.start()
        try:
            while not stop_event.is_set():
                batches = await consumer.getmany(timeout_ms=500, max_records=16)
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
