# Tree-Engine 架构与详细设计文档

> **定位**：面向多租户、长耗时、多步骤 Agent 任务的 **Python 分布式异步执行引擎**（FastAPI + Kafka + Redis + PostgreSQL），作为单机个人运行时 `Tree-Agent` 面向高并发生产环境的水平扩展底座。

---

## 1. 系统全局架构

```text
                       Client (Web / IM / SDK)
         ┌────────────────────┼────────────────────┐
         │ POST /v1/runs      │ GET /runs/{id}/    │ POST /runs/{id}/cancel
         │ (Idempotency-Key)  │ events (SSE +      │
         │                    │  Last-Event-ID)    │
         ▼                    ▼                    ▼
┌────────────────────────────────────────────────────────────────────┐
│                无状态 FastAPI Gateway 集群 (× N)                    │
│  · 租户限流 (Redis 滑动窗口)    · 幂等防重 (Idempotency-Key + Hash)  │
│  · 零漏事件 SSE 断线续传        · 跨节点 Cancel 广播                 │
└───────────┬──────────────────────────┬─────────────────────────────┘
            │ Produce (key=tenant:sess)│ Read / Write / Checkpoint
            ▼                          ▼
┌─────────────────────────┐  ┌───────────────────────────────────────┐
│  Kafka (KRaft 无 ZK)    │  │           PostgreSQL (权威状态)         │
│  · Topic: agent.runs    │  │  · runs (含 attempt_epoch + lease)    │
│    (多分区按会话保序)     │  │  · run_events (单调 seq 事件溯源)     │
│  · Topic: agent.runs.dlq│  │  · run_checkpoints (断点快照)          │
│    (死信队列)            │  │  · idempotency_keys (幂等键)           │
└───────────┬─────────────┘  │  · dead_letter_runs (死信台账)         │
            │ Consumer Group └───────────────────▲───────────────────┘
            ▼                                    │ CAS 写 + Epoch 校验
┌────────────────────────────────────────────────┴───────────────────┐
│                 异步 Agent Worker 池 (× M, asyncio)                 │
│  · 手动提交 Offset   · 后台心跳续租 (Lease)   · Checkpoint 断点续跑  │
│  · Fencing Token 写校验防脑裂   · 指数退避重试 + DLQ   · 优雅停机    │
└───────────────────────────────▲────────────────────────────────────┘
                                │ 实时事件推送 & 跨节点 Cancel 信号
                                ▼
                  ┌───────────────────────────┐
                  │   Redis Control Plane     │
                  │  · Pub/Sub: events:{id}   │
                  │  · Pub/Sub: cancel:{id}   │
                  │  · 租户滑动窗口限流        │
                  └───────────────────────────┘
```

---

## 2. 核心分布式工程不变量（Invariants）

### 2.1 入站幂等（Idempotency-Key + Payload 指纹）
- 客户端提交 `POST /v1/runs` 时可携带 `Idempotency-Key` 请求头。
- 表 `idempotency_keys` 以 `(tenant_id, idempotency_key)` 作为唯一键，保存 `request_hash = sha256(canonical_json(payload))` 与 `run_id`：
  - **同 key + 同 payload**：直接返回原 `run_id`（不重复入队、不重复执行）；
  - **同 key + 不同 payload**：返回 `409 Conflict`（防客户端复用错误 key 造成静默数据污染）。

### 2.2 Kafka Topic、分区路由与消费者组策略
| Topic | 分区数（生产建议） | Partition Key | 消费者组 | 语义保证 |
|---|---|---|---|---|
| `agent.runs` | 12 | `{tenant_id}:{session_id}` | `tree-engine-workers` | 同一会话的任务路由至同一分区保证入队顺序；同组多 Worker 分担不同分区并行消费 |
| `agent.runs.dlq` | 3 | `{run_id}` | 人工/后台重放服务 | 超过 `max_retries` 或不可恢复错误进入死信队列，支持按 `run_id` 一键重放 |

- **Claim-Before-Commit + `pause/resume` 背压（专治长耗时 Agent 任务触发 Rebalance）**：
  - 长耗时 Agent 任务可能运行 30s~10min，若在 Kafka 消费循环里同步阻塞到执行完成才 Commit Offset，极易超过 `max.poll.interval.ms` 触发消费组 Rebalance 风暴，且会造成同分区跨租户队头阻塞（Head-of-Line Blocking）；
  - 因此 Worker 消费循环仅同步完成快速 DB CAS 抢单（`claim_run` 写入 `running` 与 `lease_expires_at`），**抢单落盘即 Commit Offset**，随后把长执行交给有界异步池并发运行——执行期可靠性由 PostgreSQL Lease + Checkpoint + Reaper 接管；
  - 并发池满载时（`len(inflight) >= worker_concurrency`）调用 `consumer.pause()` 停止拉取并保持心跳，有空闲槽位即 `consumer.resume()`；
  - 同一分区内不同 `tenant:session` 并发执行消除队头阻塞，同一 `tenant:session` 通过引用计数会话锁严格 FIFO 串行。

### 2.3 Fencing Token（单调递增 `attempt_epoch`）防脑裂
- **经典脑裂场景**：Worker A 正在跑任务，因 GC/网络抖动停止续租；扫表器回收任务并交给 Worker B（新任持有者）；此时 Worker A 恢复网络并尝试写事件或标记 `completed`，若不校验就会覆盖 Worker B 的结果。
- **Tree-Engine 解决方案**：
  - 每次 `claim_run()` 成功抢占任务时，数据库原子执行 `attempt_epoch = attempt_epoch + 1`，把新的 `epoch` 作为 **Fencing Token** 返回给当前 Worker；
  - 此后该 Worker 的**每一次续租、写事件、写 Checkpoint、更新终态**都必须在 SQL `WHERE` 条件中强校验 `WHERE id = :run_id AND attempt_epoch = :epoch AND status = 'running'`；
  - 若 `rowcount == 0`，说明租约已被抢占或任务已取消，当前 Worker 立刻感知失权并自我中止（`StaleEpochError`）。

### 2.4 零漏事件 SSE 断线续传（Gapless Resume）
普通做法“先查 DB 再订阅 Pub/Sub”会在查询到订阅的时间窗口内丢失事件。本系统采用**先订阅缓冲 → 再补库 → 按 `seq` 去重切换**：
1. 收到 `GET /v1/runs/{id}/events`（可选 `Last-Event-ID: N`）；
2. **先订阅** Redis Pub/Sub 通道 `run:events:{id}`，新到达的事件先暂存进本地 `asyncio.Queue`；
3. **再查库** `SELECT * FROM run_events WHERE run_id = :id AND seq > :N ORDER BY seq ASC`，逐条输出并推进 `cursor = event.seq`；
4. 若此时任务已终态且无后续事件，直接结束流；
5. 否则持续消费本地队列，丢弃所有 `event.seq <= cursor` 的重复事件，输出 `event.seq > cursor` 直至收到终态事件，期间每 15s 发送 `: keepalive\n\n` 心跳防代理断连。

### 2.5 Checkpoint 断点续跑与跨节点中断
- **Checkpoint**：Agent 每完成一个语义步骤（`step_index`），在持有有效 `attempt_epoch` 的前提下向 `run_checkpoints` 持久化当前步骤号与状态快照（`state_json`）。Worker 崩溃被接管后，新 Worker 读取最新 Checkpoint，直接从 `step_index + 1` 续跑，避免重复执行已完成的昂贵工具调用。
- **跨节点 Cancel**：`POST /v1/runs/{id}/cancel` 原子标记数据库 `cancel_requested = true`（若任务仍在 `queued` 则直接置 `cancelled`），并向 Redis Pub/Sub 通道 `run:cancel:{id}` 广播信号；持有该任务的 Worker 实时监听该通道并立刻触发 `asyncio.Task.cancel()`，进入优雅收尾。

---

## 3. PostgreSQL 数据表设计

| 表名 | 主键 / 唯一约束 | 核心字段 | 用途 |
|---|---|---|---|
| `runs` | `id (PK)` | `tenant_id`, `session_id`, `prompt`, `status`, `attempt_epoch`, `retry_count`, `max_retries`, `worker_id`, `lease_expires_at`, `cancel_requested`, `result_json`, `error_message`, `created_at`, `updated_at` | 任务权威状态机、Fencing Token 与租约管理 |
| `run_events` | `id (PK)`, `UNIQUE(run_id, seq)` | `run_id`, `seq`, `attempt_epoch`, `event_type`, `payload_json`, `created_at` | 严格递增事件流，支撑 SSE 断线续传与全链路审计 |
| `run_checkpoints` | `id (PK)`, `UNIQUE(run_id, step_index)` | `run_id`, `step_index`, `attempt_epoch`, `state_json`, `created_at` | 步骤级断点快照，支撑崩溃后断点续跑 |
| `idempotency_keys` | `UNIQUE(tenant_id, idempotency_key)` | `tenant_id`, `idempotency_key`, `request_hash`, `run_id`, `created_at` | 入站幂等防重与参数冲突检测 |
| `dead_letter_runs` | `id (PK)` | `run_id`, `tenant_id`, `session_id`, `reason`, `last_error`, `retry_count`, `replayed_count`, `status`, `created_at`, `updated_at` | 死信队列台账与重放审计 |

---

## 4. 三阶段演进路线

- **Phase 1（MVP 核心闭环 — 本次落地）**：
  - 完整领域状态机、SQLAlchemy Async 双模存储（PostgreSQL / 本地 SQLite）、Kafka (`aiokafka`) + 本地多分区 Broker 抽象、Redis (`redis.asyncio`) + 本地 ControlBus 抽象；
  - 幂等提交、Fencing Token CAS 抢占与租约续期、Checkpoint 断点续跑、零漏事件 SSE 断线续传、跨节点 Cancel、DLQ 与重放；
  - `docker-compose.yml`（PG + Redis + Kafka KRaft + Gateway + Worker）与全套自动化 `pytest` 测试套件。
- **Phase 2（真实 Agent 接入与生产观测）**：
  - 接入真实 OpenAI/DeepSeek 工具循环执行器（`OpenAIAgentExecutor`）与 MCP 工具调用；
  - 集成 OpenTelemetry Trace 跨 Gateway→Kafka→Worker 透传、Prometheus 指标与 Grafana 看板。
- **Phase 3（高并发压测与混沌演练）**：
  - Locust 压测网关提交 QPS、SSE 并发长连接数与 P99 延迟；
  - 混沌测试脚本：随机 `kill -9` Worker、注入 Redis/Kafka 短暂抖动，量化 MTTR 与零事件丢失率。
