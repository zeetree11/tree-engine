from __future__ import annotations

import asyncio
import json
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import httpx

from app.domain.models import CheckpointRecord, EventType, RunRecord

EmitFn = Callable[[str, dict[str, Any]], Awaitable[None]]
SaveCheckpointFn = Callable[[int, dict[str, Any]], Awaitable[None]]


class NonRetryableExecutionError(RuntimeError):
    """Error indicating the run should go directly to DLQ without wasting retries."""


@dataclass
class ExecutionContext:
    run: RunRecord
    epoch: int
    checkpoint: CheckpointRecord | None
    emit: EmitFn
    save_checkpoint: SaveCheckpointFn


class AgentExecutor(ABC):
    """Pluggable Agent step loop executed inside a leased Worker."""

    @abstractmethod
    async def execute(self, ctx: ExecutionContext) -> dict[str, Any]: ...


class MockAgentExecutor(AgentExecutor):
    """Deterministic multi-step Agent executor supporting checkpoint resume and fault injection.

    Optional `run.metadata` controls:
      - `steps`: total steps to execute (default 3)
      - `step_delay_ms`: sleep per step in milliseconds (default 20)
      - `fail_until_attempt`: raise a retryable error whenever `ctx.epoch <= fail_until_attempt`
      - `fail_on_step`: raise an error right before completing the specified 1-based step
      - `always_fail`: always fail (for testing DLQ exhaustion; cleared on replay if `fail_once_dlq` used)
      - `non_retryable`: if True, raise `NonRetryableExecutionError` immediately
    """

    async def execute(self, ctx: ExecutionContext) -> dict[str, Any]:
        meta = ctx.run.metadata
        total_steps = max(1, int(meta.get("steps", 3)))
        delay_sec = max(0.0, float(meta.get("step_delay_ms", 20)) / 1000.0)
        fail_until_attempt = int(meta.get("fail_until_attempt", 0))
        fail_on_step = meta.get("fail_on_step")
        always_fail = bool(meta.get("always_fail", False))
        non_retryable = bool(meta.get("non_retryable", False))

        # Resume from latest checkpoint if a previous worker crashed mid-run
        start_step = 1
        completed_steps: list[int] = []
        outputs: list[str] = []
        if ctx.checkpoint is not None:
            start_step = ctx.checkpoint.step_index + 1
            completed_steps = list(ctx.checkpoint.state.get("completed_steps", []))
            outputs = list(ctx.checkpoint.state.get("outputs", []))

        for step in range(start_step, total_steps + 1):
            await ctx.emit(
                EventType.STEP_STARTED.value,
                {"step": step, "total_steps": total_steps, "resumed": ctx.checkpoint is not None},
            )
            if delay_sec > 0:
                await asyncio.sleep(delay_sec)

            if non_retryable:
                raise NonRetryableExecutionError("invalid tool schema (non-retryable)")
            if always_fail:
                raise RuntimeError(f"injected permanent failure at step {step}")
            if fail_until_attempt and ctx.epoch <= fail_until_attempt:
                if fail_on_step is None or int(fail_on_step) == step:
                    raise RuntimeError(f"transient upstream failure at attempt={ctx.epoch} step={step}")

            if step == 2 and total_steps >= 2:
                await ctx.emit(
                    EventType.TOOL_CALLED.value,
                    {"step": step, "tool": "knowledge_search", "query": ctx.run.prompt[:80]},
                )

            piece = f"[step {step}/{total_steps}] processed: {ctx.run.prompt[:40]}"
            await ctx.emit(EventType.STEP_DELTA.value, {"step": step, "delta": piece})

            completed_steps.append(step)
            outputs.append(piece)
            await ctx.save_checkpoint(
                step,
                {"completed_steps": completed_steps, "outputs": outputs, "last_epoch": ctx.epoch},
            )

        return {
            "answer": "\n".join(outputs),
            "steps_executed": completed_steps,
            "final_epoch": ctx.epoch,
            "resumed_from_step": ctx.checkpoint.step_index if ctx.checkpoint else 0,
        }


class OpenAIAgentExecutor(AgentExecutor):
    """Streaming OpenAI-compatible LLM executor (used when LLM_BASE_URL & LLM_API_KEY are set)."""

    def __init__(self, base_url: str, api_key: str, model: str, timeout_seconds: float = 120.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.model = model
        self.timeout_seconds = timeout_seconds

    async def execute(self, ctx: ExecutionContext) -> dict[str, Any]:
        await ctx.emit(EventType.STEP_STARTED.value, {"step": 1, "total_steps": 1, "model": self.model})
        chunks: list[str] = []
        headers = {"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}
        body = {
            "model": self.model,
            "stream": True,
            "messages": [{"role": "user", "content": ctx.run.prompt}],
        }

        async with httpx.AsyncClient(timeout=self.timeout_seconds) as client:
            async with client.stream("POST", f"{self.base_url}/chat/completions", headers=headers, json=body) as resp:
                resp.raise_for_status()
                async for line in resp.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        break
                    try:
                        parsed = json.loads(data)
                        delta = parsed["choices"][0]["delta"].get("content") or ""
                    except (KeyError, IndexError, ValueError):
                        continue
                    if delta:
                        chunks.append(delta)
                        await ctx.emit(EventType.STEP_DELTA.value, {"step": 1, "delta": delta})

        answer = "".join(chunks)
        await ctx.save_checkpoint(1, {"answer": answer, "model": self.model})
        return {"answer": answer, "model": self.model, "final_epoch": ctx.epoch}
