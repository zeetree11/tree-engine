from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from app.domain.models import EventType, RunCreateRequest, RunStatus, TaskEnvelope
from app.executor.react_engine import (
    LLMClient,
    LLMResponse,
    ReActAgentExecutor,
    ToolCall,
    ToolRegistry,
    safe_calculate,
)
from app.executor.worker import AsyncAgentWorker
from app.gateway.app import RuntimeContainer
from app.storage.tables import utcnow


class ScriptedLLMClient(LLMClient):
    """Deterministic test double returning scripted LLM responses or raising errors on demand."""

    def __init__(self, script: list[LLMResponse | Exception]) -> None:
        self._script = list(script)
        self.calls: list[list[dict[str, Any]]] = []

    async def chat_completion(
        self,
        *,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        model: str,
    ) -> LLMResponse:
        self.calls.append([dict(m) for m in messages])
        if not self._script:
            raise AssertionError("ScriptedLLMClient ran out of responses")
        item = self._script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_safe_calculator_evaluates_math_and_blocks_code_injection() -> None:
    assert safe_calculate("12 * (3 + 4) - 5") == "79"
    assert safe_calculate("10 / 4") == "2.5"
    with pytest.raises(ValueError):
        safe_calculate("__import__('os').system('echo hacked')")
    with pytest.raises(ValueError):
        safe_calculate("2 ** 1000")


async def test_react_multi_step_tool_loop_and_token_accounting(container: RuntimeContainer) -> None:
    llm = ScriptedLLMClient(
        [
            LLMResponse(
                content="先算一下并发配额",
                tool_calls=[ToolCall(id="c1", name="calculator", arguments={"expression": "6 * 4"})],
                input_tokens=100,
                output_tokens=20,
            ),
            LLMResponse(
                content="再查一下 SLA 参数",
                tool_calls=[ToolCall(id="c2", name="kv_lookup", arguments={"key": "sla"})],
                input_tokens=160,
                output_tokens=25,
            ),
            LLMResponse(
                content="总并发能力 24，P99 延迟目标 < 50ms。",
                tool_calls=[],
                input_tokens=220,
                output_tokens=30,
            ),
        ]
    )
    executor = ReActAgentExecutor(llm_client=llm, tools=ToolRegistry.with_builtins())
    worker = AsyncAgentWorker(
        worker_id="react-w1",
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=executor,
        metrics=container.metrics,
    )

    run, _, _ = await container.repo.create_run(
        RunCreateRequest(tenant_id="acme", session_id="react-1", prompt="计算 6*4 并查 SLA")
    )
    await worker.process_envelope(
        TaskEnvelope(run_id=run.id, tenant_id="acme", session_id="react-1", enqueued_at=utcnow())
    )

    done = await container.repo.get_run(run.id)
    assert done is not None
    assert done.status == RunStatus.COMPLETED
    assert done.result is not None
    assert done.result["tool_calls"] == 2
    assert done.result["steps"] == 3
    assert done.result["usage"] == {"input_tokens": 480, "output_tokens": 75, "total_tokens": 555}
    assert "24" in done.result["answer"]

    events = await container.repo.list_events_after(run.id, after_seq=0)
    tool_events = [e for e in events if e.event_type == EventType.TOOL_CALLED.value]
    assert [e.payload["tool"] for e in tool_events] == ["calculator", "kv_lookup"]
    assert tool_events[0].payload["output_preview"] == "24"


async def test_react_resumes_from_checkpoint_without_re_executing_step1_tool(
    container: RuntimeContainer,
) -> None:
    # Step 1 succeeds and saves checkpoint; Step 2 suffers transient network failure;
    # After retry/takeover, Worker 2 resumes straight at Step 2 without calling calculator again!
    llm = ScriptedLLMClient(
        [
            LLMResponse(
                content="调用计算器",
                tool_calls=[ToolCall(id="c1", name="calculator", arguments={"expression": "7 * 8"})],
                input_tokens=50,
                output_tokens=10,
            ),
            RuntimeError("upstream 502 bad gateway"),
            LLMResponse(
                content="根据上一步结果，答案是 56。",
                tool_calls=[],
                input_tokens=90,
                output_tokens=15,
            ),
        ]
    )
    executor = ReActAgentExecutor(llm_client=llm, tools=ToolRegistry.with_builtins())
    worker1 = AsyncAgentWorker(
        worker_id="react-crash-w1",
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=executor,
        retry_base_delay_seconds=0.0,
    )

    run, _, _ = await container.repo.create_run(
        RunCreateRequest(tenant_id="acme", session_id="react-resume", prompt="7 乘以 8 等于多少", max_retries=2)
    )
    env = TaskEnvelope(run_id=run.id, tenant_id="acme", session_id="react-resume", enqueued_at=utcnow())

    # Attempt 1: completes step 1 (checkpoint saved), fails on step 2 -> re-queued
    await worker1.process_envelope(env)
    mid = await container.repo.get_run(run.id)
    assert mid is not None
    assert mid.status == RunStatus.QUEUED
    assert mid.retry_count == 1
    cp = await container.repo.get_latest_checkpoint(run.id)
    assert cp is not None and cp.step_index == 1

    # Attempt 2: Worker 2 resumes from checkpoint step 1
    worker2 = AsyncAgentWorker(
        worker_id="react-resume-w2",
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=executor,
    )
    await worker2.process_envelope(env)

    final = await container.repo.get_run(run.id)
    assert final is not None
    assert final.status == RunStatus.COMPLETED
    assert final.result is not None
    assert final.result["resumed_from_step"] == 1
    assert final.result["tool_calls"] == 1  # calculator was NOT called a second time
    assert final.result["usage"]["total_tokens"] == 165  # 60 from step 1 + 105 from step 2


async def test_react_loop_guard_aborts_repeated_tool_calls_directly_to_dlq(container: RuntimeContainer) -> None:
    repeated = LLMResponse(
        content="再查一次",
        tool_calls=[ToolCall(id="dup", name="kv_lookup", arguments={"key": "sla"})],
        input_tokens=40,
        output_tokens=10,
    )
    llm = ScriptedLLMClient([repeated, repeated, repeated])
    executor = ReActAgentExecutor(llm_client=llm, loop_abort_threshold=3)
    worker = AsyncAgentWorker(
        worker_id="react-loop",
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=executor,
    )

    run, _, _ = await container.repo.create_run(
        RunCreateRequest(tenant_id="acme", session_id="loop-1", prompt="死循环测试", max_retries=3)
    )
    await worker.process_envelope(
        TaskEnvelope(run_id=run.id, tenant_id="acme", session_id="loop-1", enqueued_at=utcnow())
    )

    final = await container.repo.get_run(run.id)
    assert final is not None
    assert final.status == RunStatus.DEAD_LETTER
    assert final.retry_count == 1  # non-retryable -> went directly to DLQ without wasting retries
    assert final.error_message is not None and "LoopGuard" in final.error_message


async def test_react_token_budget_guard_aborts_over_limit(container: RuntimeContainer) -> None:
    llm = ScriptedLLMClient([LLMResponse(content="huge", input_tokens=800, output_tokens=300)])
    executor = ReActAgentExecutor(llm_client=llm, max_tokens=500)
    worker = AsyncAgentWorker(
        worker_id="react-budget",
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=executor,
    )
    run, _, _ = await container.repo.create_run(
        RunCreateRequest(tenant_id="acme", session_id="budget-1", prompt="超预算测试", max_retries=2)
    )
    await worker.process_envelope(
        TaskEnvelope(
            run_id=run.id,
            tenant_id="acme",
            session_id="budget-1",
            enqueued_at=utcnow() - timedelta(seconds=1),
        )
    )

    final = await container.repo.get_run(run.id)
    assert final is not None
    assert final.status == RunStatus.DEAD_LETTER
    assert final.error_message is not None and "Token budget exceeded" in final.error_message
