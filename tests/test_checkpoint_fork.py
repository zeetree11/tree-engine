from __future__ import annotations

import asyncio
from typing import Any

import httpx

from app.domain.models import EventType, RunCreateRequest, RunForkRequest, RunStatus, TaskEnvelope
from app.executor.react_engine import LLMClient, LLMResponse, ReActAgentExecutor, ToolCall, ToolRegistry
from app.executor.worker import AsyncAgentWorker
from app.gateway.app import RuntimeContainer
from app.storage.tables import utcnow


class BranchingLLMClient(LLMClient):
    """Test double capturing messages sent on each turn so we can verify ReAct branch steering."""

    def __init__(self, responses: list[LLMResponse]) -> None:
        self._responses = list(responses)
        self.received_messages: list[list[dict[str, Any]]] = []

    async def chat_completion(
        self,
        *,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        model: str,
    ) -> LLMResponse:
        self.received_messages.append([dict(m) for m in messages])
        return self._responses.pop(0)


async def test_fork_from_historical_checkpoint_keeps_parent_immutable_and_skips_completed_steps(
    client: httpx.AsyncClient,
    container: RuntimeContainer,
) -> None:
    worker = AsyncAgentWorker(
        worker_id="worker-fork",
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=container.executor,
        metrics=container.metrics,
    )
    worker_task = asyncio.create_task(worker.run_forever())

    try:
        # 1) Run original 3-step task to completion
        r = await client.post(
            "/v1/runs",
            json={
                "tenant_id": "acme",
                "session_id": "tree-s1",
                "prompt": "原始分支任务",
                "metadata": {"steps": 3, "step_delay_ms": 5},
            },
        )
        parent_id = r.json()["run"]["id"]

        for _ in range(80):
            cur = await container.repo.get_run(parent_id)
            if cur and cur.status == RunStatus.COMPLETED:
                break
            await asyncio.sleep(0.02)

        # Verify checkpoints API returns steps [1, 2, 3]
        cp_resp = await client.get(f"/v1/runs/{parent_id}/checkpoints")
        assert cp_resp.status_code == 200
        assert [cp["step_index"] for cp in cp_resp.json()] == [1, 2, 3]
        parent_events_before = await container.repo.list_events_after(parent_id, after_seq=0)

        # 2) Time-Travel Fork from Step 1 with a new prompt & metadata override
        fork_resp = await client.post(
            f"/v1/runs/{parent_id}/fork",
            json={
                "from_step": 1,
                "prompt": "改道后的新分支任务",
                "metadata_override": {"steps": 4, "step_delay_ms": 5},
            },
        )
        assert fork_resp.status_code == 202
        fork_data = fork_resp.json()
        child_id = fork_data["run"]["id"]
        assert child_id != parent_id
        assert fork_data["parent_run_id"] == parent_id
        assert fork_data["forked_from_step"] == 1
        assert fork_data["run"]["parent_run_id"] == parent_id
        assert fork_data["run"]["forked_from_step"] == 1

        # Wait for forked run to finish steps 2, 3, 4
        for _ in range(80):
            cur = await container.repo.get_run(child_id)
            if cur and cur.status == RunStatus.COMPLETED:
                break
            await asyncio.sleep(0.02)

        child = await container.repo.get_run(child_id)
        assert child is not None
        assert child.status == RunStatus.COMPLETED
        assert child.result is not None
        assert child.result["resumed_from_step"] == 1
        assert child.result["steps_executed"] == [1, 2, 3, 4]
        assert "原始分支任务" in child.result["answer"]  # inherited Step 1 output
        assert "改道后的新分支任务" in child.result["answer"]  # Steps 2..4 ran new prompt

        # Verify forked run did NOT re-execute Step 1 and emitted run.forked as seq=1
        child_events = await container.repo.list_events_after(child_id, after_seq=0)
        assert child_events[0].event_type == EventType.RUN_FORKED.value
        started_steps = [e.payload["step"] for e in child_events if e.event_type == EventType.STEP_STARTED.value]
        assert started_steps == [2, 3, 4]

        # Parent run history remained 100% immutable
        parent_events_after = await container.repo.list_events_after(parent_id, after_seq=0)
        assert len(parent_events_after) == len(parent_events_before)

        # Prometheus counter tracked the fork
        prom = await client.get("/metrics/prometheus")
        assert 'tree_engine_runs_forked_total{tenant="acme"} 1' in prom.text
    finally:
        worker.stop()
        await worker_task


async def test_fork_react_checkpoint_steers_branch_without_repeating_tool_call(container: RuntimeContainer) -> None:
    llm = BranchingLLMClient(
        [
            # Parent Turn 1: calls calculator
            LLMResponse(
                content="计算中",
                tool_calls=[ToolCall(id="t1", name="calculator", arguments={"expression": "10 * 5"})],
                input_tokens=40,
                output_tokens=10,
            ),
            # Parent Turn 2: finishes original branch
            LLMResponse(content="原分支结论：50", tool_calls=[], input_tokens=60, output_tokens=10),
            # Forked Child Turn 2: receives original tool result + new steering prompt
            LLMResponse(content="新分支结论：50 换算为百分比 50%", tool_calls=[], input_tokens=70, output_tokens=15),
        ]
    )
    executor = ReActAgentExecutor(llm_client=llm, tools=ToolRegistry.with_builtins())
    worker = AsyncAgentWorker(
        worker_id="react-fork-w1",
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=executor,
    )

    parent, _, _ = await container.repo.create_run(
        RunCreateRequest(tenant_id="acme", session_id="rf1", prompt="计算 10*5")
    )
    await worker.process_envelope(
        TaskEnvelope(run_id=parent.id, tenant_id="acme", session_id="rf1", enqueued_at=utcnow())
    )

    # Fork from Step 1 (right after calculator tool result was saved) with a new branch instruction
    forked, _, step = await container.repo.fork_run(
        parent.id,
        RunForkRequest(from_step=1, prompt="请把上面的结果用百分比格式输出"),
    )
    assert step == 1

    await worker.process_envelope(
        TaskEnvelope(run_id=forked.id, tenant_id="acme", session_id="rf1", enqueued_at=utcnow())
    )

    done = await container.repo.get_run(forked.id)
    assert done is not None and done.status == RunStatus.COMPLETED
    assert done.result is not None
    assert done.result["resumed_from_step"] == 1
    assert done.result["tool_calls"] == 1  # inherited from Step 1; calculator NOT re-executed
    assert "50%" in done.result["answer"]

    # Confirm the LLM on the forked turn saw both the prior tool result ("50") and the new user steering prompt
    forked_turn_msgs = llm.received_messages[2]
    assert any(m.get("role") == "tool" and m.get("content") == "50" for m in forked_turn_msgs)
    assert forked_turn_msgs[-1] == {"role": "user", "content": "请把上面的结果用百分比格式输出"}


async def test_fork_without_checkpoint_returns_409_conflict(client: httpx.AsyncClient) -> None:
    r = await client.post("/v1/runs", json={"tenant_id": "acme", "session_id": "no-cp", "prompt": "刚排队无断点"})
    run_id = r.json()["run"]["id"]

    fork_resp = await client.post(f"/v1/runs/{run_id}/fork", json={"from_step": 1})
    assert fork_resp.status_code == 409

    missing_resp = await client.post("/v1/runs/does-not-exist/fork", json={})
    assert missing_resp.status_code == 404
