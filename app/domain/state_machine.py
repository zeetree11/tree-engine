from __future__ import annotations

from app.domain.models import InvalidStateTransitionError, RunStatus

ALLOWED_TRANSITIONS: dict[RunStatus, frozenset[RunStatus]] = {
    RunStatus.QUEUED: frozenset({RunStatus.RUNNING, RunStatus.CANCELLED, RunStatus.DEAD_LETTER}),
    RunStatus.RUNNING: frozenset(
        {
            RunStatus.RUNNING,  # lease takeover by a new worker with attempt_epoch + 1
            RunStatus.QUEUED,  # retry scheduled or lease reaped
            RunStatus.COMPLETED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
            RunStatus.DEAD_LETTER,
        }
    ),
    RunStatus.DEAD_LETTER: frozenset({RunStatus.QUEUED}),  # explicit DLQ replay
    RunStatus.COMPLETED: frozenset(),
    RunStatus.FAILED: frozenset(),
    RunStatus.CANCELLED: frozenset(),
}


def assert_valid_transition(current: RunStatus, target: RunStatus) -> None:
    if target not in ALLOWED_TRANSITIONS[current]:
        raise InvalidStateTransitionError(f"Illegal run transition: {current.value} -> {target.value}")
