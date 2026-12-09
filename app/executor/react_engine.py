from __future__ import annotations

import ast
import hashlib
import json
import operator
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx

from app.domain.models import EventType
from app.executor.engine import AgentExecutor, ExecutionContext, NonRetryableExecutionError

_SAFE_BIN_OPS: dict[type[ast.operator], Callable[[float, float], float]] = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.Mod: operator.mod,
    ast.Pow: operator.pow,
}
_SAFE_UNARY_OPS: dict[type[ast.unaryop], Callable[[float], float]] = {
    ast.UAdd: operator.pos,
    ast.USub: operator.neg,
}


def safe_calculate(expression: str) -> str:
    """Safely evaluate basic arithmetic expressions via AST (no eval/exec)."""
    expr = expression.strip()
    if not expr or len(expr) > 200:
        raise ValueError("Expression must be 1..200 chars")

    def _eval(node: ast.AST) -> float:
        if isinstance(node, ast.Expression):
            return _eval(node.body)
        if isinstance(node, ast.Constant) and isinstance(node.value, int | float) and not isinstance(node.value, bool):
            return float(node.value)
        if isinstance(node, ast.UnaryOp) and type(node.op) in _SAFE_UNARY_OPS:
            return _SAFE_UNARY_OPS[type(node.op)](_eval(node.operand))
        if isinstance(node, ast.BinOp) and type(node.op) in _SAFE_BIN_OPS:
            left = _eval(node.left)
            right = _eval(node.right)
            if isinstance(node.op, ast.Pow) and abs(right) > 100:
                raise ValueError("Exponent too large")
            return _SAFE_BIN_OPS[type(node.op)](left, right)
        raise ValueError(f"Unsupported expression node: {type(node).__name__}")

    tree = ast.parse(expr, mode="eval")
    val = _eval(tree)
    return str(int(val)) if val.is_integer() else f"{val:.6g}"


@dataclass(slots=True)
class ToolCall:
    id: str
    name: str
    arguments: dict[str, Any]


@dataclass(slots=True)
class LLMResponse:
    content: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    input_tokens: int = 0
    output_tokens: int = 0


ToolHandler = Callable[[dict[str, Any]], Awaitable[str]]


@dataclass(slots=True)
class ToolSpec:
    name: str
    description: str
    parameters: dict[str, Any]
    handler: ToolHandler

    def to_openai_schema(self) -> dict[str, Any]:
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.parameters,
            },
        }


class ToolRegistry:
    """Pluggable async tool registry with safe built-in defaults."""

    def __init__(self) -> None:
        self._tools: dict[str, ToolSpec] = {}

    def register(self, spec: ToolSpec) -> None:
        self._tools[spec.name] = spec

    def schemas(self) -> list[dict[str, Any]]:
        return [spec.to_openai_schema() for spec in self._tools.values()]

    async def invoke(self, name: str, arguments: dict[str, Any]) -> str:
        spec = self._tools.get(name)
        if spec is None:
            return f"Error: unknown tool '{name}'"
        try:
            return await spec.handler(arguments)
        except Exception as exc:
            return f"Error executing tool '{name}': {exc}"

    @classmethod
    def with_builtins(cls, knowledge_map: dict[str, str] | None = None) -> ToolRegistry:
        reg = cls()
        facts = {
            "sla": "P99 gateway latency target < 50ms; worker lease TTL = 15s; max retries = 3.",
            "kafka": "Runs topic partitioned by tenant_id:session_id with manual offset commit.",
            **(knowledge_map or {}),
        }

        async def _calc(args: dict[str, Any]) -> str:
            return safe_calculate(str(args.get("expression", "")))

        async def _utc_now(_args: dict[str, Any]) -> str:
            return datetime.now(UTC).isoformat()

        async def _kv_lookup(args: dict[str, Any]) -> str:
            key = str(args.get("key", "")).strip().lower()
            return facts.get(key, f"No entry found for key '{key}'")

        reg.register(
            ToolSpec(
                name="calculator",
                description="Evaluate a safe arithmetic expression (e.g. '12 * 34 + 5').",
                parameters={
                    "type": "object",
                    "properties": {"expression": {"type": "string"}},
                    "required": ["expression"],
                },
                handler=_calc,
            )
        )
        reg.register(
            ToolSpec(
                name="utc_now",
                description="Return the current UTC timestamp in ISO-8601 format.",
                parameters={"type": "object", "properties": {}},
                handler=_utc_now,
            )
        )
        reg.register(
            ToolSpec(
                name="kv_lookup",
                description="Look up runtime knowledge or SLA config by key (e.g. 'sla', 'kafka').",
                parameters={
                    "type": "object",
                    "properties": {"key": {"type": "string"}},
                    "required": ["key"],
                },
                handler=_kv_lookup,
            )
        )
        return reg


class LLMClient(ABC):
    @abstractmethod
    async def chat_completion(
        self,
        *,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        model: str,
    ) -> LLMResponse: ...


class OpenAICompatibleLLMClient(LLMClient):
    """Async HTTP client for OpenAI / DeepSeek compatible `/chat/completions` endpoints."""

    def __init__(self, base_url: str, api_key: str, timeout_seconds: float = 90.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.timeout_seconds = timeout_seconds

    async def chat_completion(
        self,
        *,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        model: str,
    ) -> LLMResponse:
        headers = {"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}
        payload: dict[str, Any] = {"model": model, "messages": messages}
        if tools:
            payload["tools"] = tools

        async with httpx.AsyncClient(timeout=self.timeout_seconds) as client:
            resp = await client.post(f"{self.base_url}/chat/completions", headers=headers, json=payload)
            resp.raise_for_status()
            data = resp.json()

        choice = data["choices"][0]["message"]
        usage = data.get("usage") or {}
        parsed_calls: list[ToolCall] = []
        for raw_call in choice.get("tool_calls") or []:
            fn = raw_call.get("function") or {}
            raw_args = fn.get("arguments", "{}")
            try:
                args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args)
            except ValueError:
                args = {}
            parsed_calls.append(
                ToolCall(
                    id=str(raw_call.get("id", f"call_{len(parsed_calls)}")),
                    name=str(fn.get("name", "")),
                    arguments=args,
                )
            )
        return LLMResponse(
            content=str(choice.get("content") or ""),
            tool_calls=parsed_calls,
            input_tokens=int(usage.get("prompt_tokens", 0)),
            output_tokens=int(usage.get("completion_tokens", 0)),
        )


def _tool_fingerprint(call: ToolCall) -> str:
    canonical = json.dumps(call.arguments, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:12]
    return f"{call.name}#{digest}"


class ReActAgentExecutor(AgentExecutor):
    """Multi-step ReAct tool-calling Agent executor with per-step Checkpoints, LoopGuard, and token budget."""

    def __init__(
        self,
        *,
        llm_client: LLMClient,
        model: str = "deepseek-chat",
        tools: ToolRegistry | None = None,
        system_prompt: str = "You are a reliable engineering assistant. Use tools when needed and answer concisely.",
        max_steps: int = 8,
        max_tokens: int = 32_000,
        loop_abort_threshold: int = 3,
    ) -> None:
        self.llm_client = llm_client
        self.model = model
        self.tools = tools or ToolRegistry.with_builtins()
        self.system_prompt = system_prompt
        self.max_steps = max(1, max_steps)
        self.max_tokens = max(100, max_tokens)
        self.loop_abort_threshold = max(2, loop_abort_threshold)

    async def execute(self, ctx: ExecutionContext) -> dict[str, Any]:
        meta = ctx.run.metadata
        step_limit = int(meta.get("max_steps", self.max_steps))
        token_limit = int(meta.get("max_tokens", self.max_tokens))

        # Restore state from latest checkpoint if resuming after crash/retry
        if ctx.checkpoint is not None:
            start_step = ctx.checkpoint.step_index + 1
            messages: list[dict[str, Any]] = list(ctx.checkpoint.state.get("messages", []))
            input_tokens = int(ctx.checkpoint.state.get("input_tokens", 0))
            output_tokens = int(ctx.checkpoint.state.get("output_tokens", 0))
            tool_calls_count = int(ctx.checkpoint.state.get("tool_calls_count", 0))
            recent_fps: list[str] = list(ctx.checkpoint.state.get("recent_fingerprints", []))
        else:
            start_step = 1
            messages = [
                {"role": "system", "content": self.system_prompt},
                {"role": "user", "content": ctx.run.prompt},
            ]
            input_tokens = 0
            output_tokens = 0
            tool_calls_count = 0
            recent_fps = []

        tool_schemas = self.tools.schemas()

        for step in range(start_step, step_limit + 1):
            await ctx.emit(
                EventType.STEP_STARTED.value,
                {"step": step, "max_steps": step_limit, "model": self.model, "resumed": ctx.checkpoint is not None},
            )

            llm_resp = await self.llm_client.chat_completion(
                messages=messages,
                tools=tool_schemas,
                model=self.model,
            )
            input_tokens += llm_resp.input_tokens
            output_tokens += llm_resp.output_tokens

            if input_tokens + output_tokens > token_limit:
                raise NonRetryableExecutionError(
                    f"Token budget exceeded: used={input_tokens + output_tokens}, limit={token_limit}"
                )

            if llm_resp.content:
                await ctx.emit(EventType.STEP_DELTA.value, {"step": step, "delta": llm_resp.content})

            if not llm_resp.tool_calls:
                messages.append({"role": "assistant", "content": llm_resp.content})
                await ctx.save_checkpoint(
                    step,
                    {
                        "messages": messages,
                        "input_tokens": input_tokens,
                        "output_tokens": output_tokens,
                        "tool_calls_count": tool_calls_count,
                        "recent_fingerprints": recent_fps,
                    },
                )
                return {
                    "answer": llm_resp.content,
                    "steps": step,
                    "tool_calls": tool_calls_count,
                    "usage": {
                        "input_tokens": input_tokens,
                        "output_tokens": output_tokens,
                        "total_tokens": input_tokens + output_tokens,
                    },
                    "resumed_from_step": ctx.checkpoint.step_index if ctx.checkpoint else 0,
                    "final_epoch": ctx.epoch,
                }

            # Record assistant tool_calls message
            messages.append(
                {
                    "role": "assistant",
                    "content": llm_resp.content,
                    "tool_calls": [
                        {
                            "id": call.id,
                            "type": "function",
                            "function": {
                                "name": call.name,
                                "arguments": json.dumps(call.arguments, ensure_ascii=False),
                            },
                        }
                        for call in llm_resp.tool_calls
                    ],
                }
            )

            for call in llm_resp.tool_calls:
                fp = _tool_fingerprint(call)
                recent_fps.append(fp)
                if (
                    len(recent_fps) >= self.loop_abort_threshold
                    and len(set(recent_fps[-self.loop_abort_threshold :])) == 1
                ):
                    raise NonRetryableExecutionError(
                        f"LoopGuard aborted repeated tool call '{call.name}' ({self.loop_abort_threshold} consecutive)"
                    )

                tool_output = await self.tools.invoke(call.name, call.arguments)
                tool_calls_count += 1
                await ctx.emit(
                    EventType.TOOL_CALLED.value,
                    {"step": step, "tool": call.name, "arguments": call.arguments, "output_preview": tool_output[:200]},
                )
                messages.append({"role": "tool", "tool_call_id": call.id, "name": call.name, "content": tool_output})

            # Persist checkpoint after every completed ReAct turn so crashes never repeat tool calls
            await ctx.save_checkpoint(
                step,
                {
                    "messages": messages,
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens,
                    "tool_calls_count": tool_calls_count,
                    "recent_fingerprints": recent_fps[-10:],
                },
            )

        raise NonRetryableExecutionError(f"ReAct step limit exceeded ({step_limit} steps)")
