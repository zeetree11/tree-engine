from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class RunStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    DEAD_LETTER = "dead_letter"


TERMINAL_STATUSES: frozenset[RunStatus] = frozenset(
    {
        RunStatus.COMPLETED,
        RunStatus.FAILED,
        RunStatus.CANCELLED,
        RunStatus.DEAD_LETTER,
    }
)


class EventType(StrEnum):
    RUN_QUEUED = "run.queued"
    RUN_FORKED = "run.forked"
    RUN_STARTED = "run.started"
    STEP_STARTED = "step.started"
    STEP_DELTA = "step.delta"
    TOOL_CALLED = "tool.called"
    CHECKPOINT_SAVED = "checkpoint.saved"
    RUN_RETRY_SCHEDULED = "run.retry_scheduled"
    RUN_COMPLETED = "run.completed"
    RUN_FAILED = "run.failed"
    RUN_CANCELLED = "run.cancelled"
    RUN_DEAD_LETTER = "run.dead_letter"


TERMINAL_EVENT_TYPES: frozenset[str] = frozenset(
    {
        EventType.RUN_COMPLETED.value,
        EventType.RUN_FAILED.value,
        EventType.RUN_CANCELLED.value,
        EventType.RUN_DEAD_LETTER.value,
    }
)


class DomainError(Exception):
    """Base domain error."""


class RunNotFoundError(DomainError):
    """Raised when a run ID does not exist."""


class CheckpointNotFoundError(DomainError):
    """Raised when attempting to fork a run with no matching checkpoint."""


class IdempotencyConflictError(DomainError):
    """Raised when the same Idempotency-Key is reused with a different request payload."""


class StaleEpochError(DomainError):
    """Raised when a worker attempts to mutate state with an outdated Fencing Token (attempt_epoch)."""


class InvalidStateTransitionError(DomainError):
    """Raised on an illegal RunStatus transition."""


class RateLimitExceededError(DomainError):
    """Raised when a tenant exceeds its submission rate limit."""


class RunCreateRequest(BaseModel):
    tenant_id: str = Field(default="default", min_length=1, max_length=64)
    session_id: str = Field(default="default", min_length=1, max_length=128)
    prompt: str = Field(..., min_length=1, max_length=32_000)
    max_retries: int | None = Field(default=None, ge=0, le=10)
    metadata: dict[str, Any] = Field(default_factory=dict)


class RunRecord(BaseModel):
    id: str
    tenant_id: str
    session_id: str
    prompt: str
    status: RunStatus
    attempt_epoch: int
    retry_count: int
    max_retries: int
    worker_id: str | None = None
    lease_expires_at: datetime | None = None
    cancel_requested: bool = False
    parent_run_id: str | None = None
    forked_from_step: int | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    result: dict[str, Any] | None = None
    error_message: str | None = None
    created_at: datetime
    updated_at: datetime


class RunCreateResponse(BaseModel):
    run: RunRecord
    deduplicated: bool = False
    partition_key: str


class RunForkRequest(BaseModel):
    from_step: int | None = Field(default=None, ge=1)
    prompt: str | None = Field(default=None, min_length=1, max_length=32_000)
    session_id: str | None = Field(default=None, min_length=1, max_length=128)
    max_retries: int | None = Field(default=None, ge=0, le=10)
    metadata_override: dict[str, Any] = Field(default_factory=dict)


class RunForkResponse(BaseModel):
    run: RunRecord
    parent_run_id: str
    forked_from_step: int
    partition_key: str


class RunEventRecord(BaseModel):
    id: int
    run_id: str
    seq: int
    attempt_epoch: int
    event_type: str
    payload: dict[str, Any]
    created_at: datetime


class CheckpointRecord(BaseModel):
    id: int
    run_id: str
    step_index: int
    attempt_epoch: int
    state: dict[str, Any]
    created_at: datetime


class DeadLetterRecord(BaseModel):
    id: int
    run_id: str
    tenant_id: str
    session_id: str
    reason: str
    last_error: str
    retry_count: int
    replayed_count: int
    status: str
    created_at: datetime
    updated_at: datetime


class TaskEnvelope(BaseModel):
    """Message payload sent over Kafka Topic (`agent.runs`) or DLQ Topic (`agent.runs.dlq`)."""

    run_id: str
    tenant_id: str
    session_id: str
    enqueued_at: datetime
    reason: str = "initial"
    trace_id: str | None = None

    @property
    def partition_key(self) -> str:
        """Consistent key ensuring runs in the same tenant/session hit the same Kafka partition."""
        return f"{self.tenant_id}:{self.session_id}"
