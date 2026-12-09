"""Interactive end-to-end local walkthrough against a live `tree-engine all-in-one` server.

Demonstrates:
  1. Idempotent submission (`Idempotency-Key` reuse -> deduplicated=True; payload mismatch -> 409)
  2. Live SSE streaming + simulated disconnect + `Last-Event-ID` gapless resume
  3. Mid-flight live cancellation (`POST /v1/runs/{id}/cancel`)
  4. Exhausted retries -> Dead-Letter Queue (`GET /v1/dlq`) -> operator replay (`POST /v1/dlq/{id}/replay`)
  5. Live `/healthz` and `/metrics` snapshot
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import httpx

HOST = "127.0.0.1"
PORT = 8011
BASE_URL = f"http://{HOST}:{PORT}"


def _parse_sse(frame: str) -> tuple[int, str, dict[str, object]]:
    seq = 0
    ev = ""
    data: dict[str, object] = {}
    for line in frame.strip().splitlines():
        if line.startswith("id:"):
            seq = int(line[3:].strip())
        elif line.startswith("event:"):
            ev = line[6:].strip()
        elif line.startswith("data:"):
            data = json.loads(line[5:].strip())
    return seq, ev, data


async def wait_ready(client: httpx.AsyncClient) -> None:
    for _ in range(40):
        try:
            resp = await client.get(f"{BASE_URL}/healthz")
            if resp.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.15)
    raise RuntimeError("tree-engine server failed to start in time")


async def run_demo() -> None:
    with tempfile.TemporaryDirectory(prefix="tree-engine-demo-") as tmp_dir:
        db_file = Path(tmp_dir) / "demo.db"
        env = os.environ.copy()
        env["TREE_ENGINE_MODE"] = "local"
        env["DATABASE_URL"] = f"sqlite+aiosqlite:///{db_file.as_posix()}"
        env["DEFAULT_MAX_RETRIES"] = "1"

        proc = subprocess.Popen(
            [sys.executable, "-m", "app.cli", "all-in-one", "--host", HOST, "--port", str(PORT)],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                await wait_ready(client)
                print(f"[READY] Live Gateway + Worker listening at {BASE_URL}\n")

                # --- Scenario 1: Idempotent submission ---
                print("=== 1) Idempotency-Key 幂等提交与冲突检测 ===")
                payload = {
                    "tenant_id": "acme",
                    "session_id": "demo-s1",
                    "prompt": "梳理 Tree-Engine 架构核心亮点",
                    "metadata": {"steps": 3, "step_delay_ms": 120},
                }
                r1 = await client.post(f"{BASE_URL}/v1/runs", json=payload, headers={"Idempotency-Key": "demo-key-1"})
                r2 = await client.post(f"{BASE_URL}/v1/runs", json=payload, headers={"Idempotency-Key": "demo-key-1"})
                r3 = await client.post(
                    f"{BASE_URL}/v1/runs",
                    json={**payload, "prompt": "被篡改的不同 Prompt"},
                    headers={"Idempotency-Key": "demo-key-1"},
                )
                d1, d2 = r1.json(), r2.json()
                run_id = d1["run"]["id"]
                print(
                    f"  首次提交  -> HTTP {r1.status_code} | run_id={run_id} | "
                    f"deduplicated={d1['deduplicated']} | partition_key={d1['partition_key']}"
                )
                print(
                    f"  同key重试 -> HTTP {r2.status_code} | run_id={d2['run']['id']} | "
                    f"deduplicated={d2['deduplicated']}"
                )
                print(f"  同key异参 -> HTTP {r3.status_code} | detail={r3.json()['detail']}\n")

                # --- Scenario 2: Live SSE + Mid-stream disconnect + Last-Event-ID resume ---
                print("=== 2) SSE 实时流 + 模拟断网 + Last-Event-ID 零丢失续传 ===")
                part1: list[tuple[int, str]] = []
                async with client.stream("GET", f"{BASE_URL}/v1/runs/{run_id}/events") as resp:
                    buf = ""
                    async for chunk in resp.aiter_text():
                        buf += chunk
                        while "\n\n" in buf:
                            frame, buf = buf.split("\n\n", 1)
                            if not frame.strip() or frame.strip().startswith(":"):
                                continue
                            seq, ev, _ = _parse_sse(frame)
                            part1.append((seq, ev))
                            print(f"  [首次连接] id={seq:02d} event={ev}")
                            if len(part1) >= 3:
                                break
                        if len(part1) >= 3:
                            break

                last_id = part1[-1][0]
                print(f"  --- 模拟客户端在 id={last_id} 处断网 0.25s ---")
                await asyncio.sleep(0.25)

                part2: list[tuple[int, str]] = []
                async with client.stream(
                    "GET",
                    f"{BASE_URL}/v1/runs/{run_id}/events",
                    headers={"Last-Event-ID": str(last_id)},
                ) as resp:
                    buf = ""
                    async for chunk in resp.aiter_text():
                        buf += chunk
                        while "\n\n" in buf:
                            frame, buf = buf.split("\n\n", 1)
                            if not frame.strip() or frame.strip().startswith(":"):
                                continue
                            seq, ev, _ = _parse_sse(frame)
                            part2.append((seq, ev))
                            print(f"  [续传连接] id={seq:02d} event={ev}")

                all_seqs = [s for s, _ in part1 + part2]
                assert all_seqs == list(range(1, len(all_seqs) + 1)), f"Seq gap/dup detected: {all_seqs}"
                print(f"  校验通过：连续序列 {all_seqs[0]}..{all_seqs[-1]}，零丢失、零重复！\n")

                # --- Scenario 3: Cross-node live Cancel ---
                print("=== 3) 运行中实时取消 (Cancel) ===")
                slow = await client.post(
                    f"{BASE_URL}/v1/runs",
                    json={
                        "tenant_id": "acme",
                        "session_id": "demo-cancel",
                        "prompt": "执行 20 步超长分析任务",
                        "metadata": {"steps": 20, "step_delay_ms": 150},
                    },
                )
                slow_id = slow.json()["run"]["id"]
                await asyncio.sleep(0.25)
                cancel_res = await client.post(f"{BASE_URL}/v1/runs/{slow_id}/cancel")
                print(f"  发送取消 -> HTTP {cancel_res.status_code} | {cancel_res.json()}")
                for _ in range(30):
                    st = (await client.get(f"{BASE_URL}/v1/runs/{slow_id}")).json()
                    if st["status"] == "cancelled":
                        print(f"  最终状态 -> status={st['status']} | attempt_epoch={st['attempt_epoch']}\n")
                        break
                    await asyncio.sleep(0.05)

                # --- Scenario 4: DLQ + Operator Replay ---
                print("=== 4) 失败重试耗尽 -> 死信队列 (DLQ) -> 一键重放 ===")
                poison = await client.post(
                    f"{BASE_URL}/v1/runs",
                    json={
                        "tenant_id": "acme",
                        "session_id": "demo-dlq",
                        "prompt": "模拟下游不可恢复异常",
                        "max_retries": 1,
                        "metadata": {"steps": 2, "step_delay_ms": 20, "always_fail": True},
                    },
                )
                poison_id = poison.json()["run"]["id"]
                for _ in range(50):
                    st = (await client.get(f"{BASE_URL}/v1/runs/{poison_id}")).json()
                    if st["status"] == "dead_letter":
                        break
                    await asyncio.sleep(0.05)

                dlq_items = (await client.get(f"{BASE_URL}/v1/dlq")).json()
                first_dlq = dlq_items[0]
                print(
                    f"  DLQ open 列表 -> {len(dlq_items)} 条: "
                    f"run_id={first_dlq['run_id']} reason={first_dlq['reason']}"
                )
                replay_res = await client.post(f"{BASE_URL}/v1/dlq/{poison_id}/replay")
                print(f"  执行重放 -> HTTP {replay_res.status_code} | {replay_res.json()}\n")

                # --- Scenario 5: Metrics snapshot ---
                print("=== 5) 运行时指标快照 (/metrics) ===")
                metrics = (await client.get(f"{BASE_URL}/metrics")).json()
                print(f"  {json.dumps(metrics, ensure_ascii=False)}")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    asyncio.run(run_demo())
