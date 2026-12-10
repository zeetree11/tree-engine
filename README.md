# Tree-Engine

[![CI](https://github.com/zeetree11/tree-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/zeetree11/tree-engine/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12+-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async-009688?logo=fastapi&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Pub%2FSub%20%2B%20Lua-DC382D?logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)

> 面向多租户、长耗时、多步骤 Agent 任务的 **Python 分布式异步执行引擎（Distributed Async Agent Execution Runtime）**。

---

## 为什么做 Tree-Engine？

普通同步 FastAPI 接口难以承载耗时 **30 秒至 10 分钟** 的多步 Agent 任务（检索 → 工具调用 → 推理 → 汇总）：客户端断网会丢进度、多机部署下无法跨节点取消、Worker 发版或崩溃会导致在途任务蒸发、并发洪峰会直接拖垮 API 网关。

**Tree-Engine** 将 **无状态接入网关（FastAPI）** 与 **异步执行器池（Worker Pool）** 彻底解耦，基于 **Kafka + Redis + PostgreSQL** 解决分布式 Agent 后端的五大核心工程难题：

1. **高并发削峰、防 Rebalance 与消队头阻塞**：网关毫秒级幂等接单，按 `tenant_id:session_id` 一致性路由至 Kafka 多分区；Worker 采用 **Claim-Before-Commit（先完成 DB 租约抢单再提交 Kafka Offset）+ 满载 `consumer.pause/resume` 背压**，彻底避免长耗时任务触发 `max.poll.interval.ms` Rebalance，并通过 **Per-Session 串行锁**实现“同会话有序、跨租户同分区并发不阻塞”。
2. **Fencing Token（`attempt_epoch`）防脑裂**：每次抢单原子递增 `attempt_epoch`，续租、追加事件、落盘 Checkpoint 与写终态全链路 SQL CAS 校验，僵尸 Worker 复活自动失权、零覆盖。
3. **步骤级 Checkpoint 断点续跑**：ReAct 工具循环每完成一步自动保存消息与状态快照；Worker 宕机被租约扫表器接管后，新节点直接从 `step_index + 1` 续跑，不重复执行已完成工具调用。
4. **零漏事件 SSE 断线续传（Gapless Resume）**：采用 **先订阅 Redis Pub/Sub 缓冲 → 再按 `Last-Event-ID` 查库补发 → 按 `seq` 精确去重无缝切实时流** 算法，彻底消除补拉窗口丢事件竞态。
5. **跨节点实时中断 + 死信队列（DLQ）重放 + 内置可观测性**：Redis Pub/Sub 毫秒级广播 Cancel；超重试次数或 LoopGuard/Token 预算熔断任务自动入 DLQ 并支持一键重放；原生暴露 `X-Trace-Id` 与 `/metrics/prometheus`。

---

## 系统架构

```mermaid
flowchart LR
    C["Client / Web Console / IM Bot"]
    GW["Stateless FastAPI Gateway (x N)<br/>Idempotency-Key · Redis Lua Rate Limit<br/>Gapless SSE · X-Trace-Id"]
    K["Kafka (KRaft)<br/>Topic: agent.runs (partition=tenant:session)<br/>Topic: agent.runs.dlq"]
    W["Async Agent Worker Pool (x M)<br/>CAS Claim (attempt_epoch) · Lease Heartbeat<br/>ReAct Tools · Checkpoint · LoopGuard"]
    PG[("PostgreSQL (Authoritative)<br/>runs · run_events · run_checkpoints<br/>idempotency_keys · dead_letter_runs")]
    R[("Redis Control Plane<br/>Pub/Sub: events:{id} & cancel:{id}<br/>Lua Sliding-Window Rate Limiter")]

    C -->|"POST /v1/runs · GET /events · POST /cancel"| GW
    GW -->|"Produce (At-Least-Once)"| K
    K -->|"Consumer Group + Manual Commit"| W
    GW <--> PG
    W <-->|"CAS + Fencing Token"| PG
    W -->|"Live Events"| R
    GW <-->|"SSE Fan-out / Cancel Broadcast"| R
```

完整数据表 Schema、状态机转换表与协议不变量见 [docs/architecture.md](docs/architecture.md)。

---

## 核心特性一览

| 维度 | 实现机制 | 核心代码 |
|---|---|---|
| **入站幂等 & 限流** | `(tenant_id, Idempotency-Key)` + 请求体 SHA-256 指纹（同参复用 / 异参 `409`）；Redis Lua 原子滑动窗口限流（`429`） | `app/storage/repository.py`, `app/messaging/pubsub.py` |
| **消息队列解耦** | `KafkaTaskBroker`（`aiokafka` Claim-Before-Commit + `pause/resume` 背压防 Rebalance + 同会话串行/跨会话并发消队头阻塞 + DLQ Topic）与零依赖本地多分区 `InMemoryTaskBroker` | `app/messaging/broker.py`, `app/executor/worker.py` |
| **防脑裂 & 故障恢复** | 原子 CAS 抢占递增 `attempt_epoch`；后台租约心跳续期；过期租约扫表回收 + Checkpoint 断点续跑 | `app/storage/repository.py`, `app/executor/worker.py` |
| **零漏事件 SSE** | 先订阅实时通道缓冲 → 查库补拉 `seq > Last-Event-ID` → 按 `seq` 去重切换实时流 + 15s keepalive | `app/gateway/sse.py` |
| **多步 ReAct 执行器** | 支持 DeepSeek / OpenAI 兼容 Tool-Calling、AST 安全计算器、每步 Checkpoint、LoopGuard 死循环熔断、Token 预算闸 | `app/executor/react_engine.py` |
| **可观测性 & GUI** | `/metrics/prometheus`（Counter / Gauge / Latency Histogram）、`X-Trace-Id` 全链路透传、内置零构建 Web 控制台 | `app/observability/metrics.py`, `app/gateway/static/index.html` |

---

## 真实集群压测与混沌演练结果

### 1. 生产拓扑实测（2 核 4 GB 云主机 · Docker Compose 6 容器）
真实部署 **PostgreSQL 16 + Redis 7 + Kafka 3.8 (KRaft, 6 分区) + FastAPI Gateway + Worker × 2**（整套 6 容器常驻内存仅 **~698 MiB**），运行 `scripts/stress_prod.py` 与真实容器强杀演练：

| 实测项（Prod 模式 · 6 容器集群） | 真实结果 |
|---|---|
| **1,000 并发任务压测（并发=50）** | **`1,000/1,000` HTTP 202**（0 错误）、Gateway 45.6 req/s；双 Worker 消费 Kafka 6 分区 **`1,000/1,000` 全部完成**（21.36s 排空） |
| **50 路并发 SSE 断线续传** | 中途强制断开再带 `Last-Event-ID` 重连，**`50/50` 零事件丢失、零重复** |
| **真实 `docker kill -s KILL` 故障接管** | `worker-2` 落盘 Step 1 Checkpoint 后执行 `SIGKILL` 强杀 → 15s 租约过期后存活 `worker-1` 自动扫表重投、`attempt_epoch` 递增至 `2` 并从 Step 2 续跑完成（**跳过已完成 Step 1，25 条事件 seq 1..25 连续无缺口**） |

### 2. 本地离线协议校验（Local 模式 · SQLite WAL + 内存多分区 Broker）
运行 `python scripts/benchmark.py`：
- **并发演练（120 runs · 并发 20）**：`120/120` 完成（开启 WAL 后本地提交 P50 `32.2 ms`）；
- **混沌故障注入（10 次模拟宕机）**：断点续跑 `10/10`、僵尸写拦截 `10/10`（Fencing Token 零覆盖）、事件流连续性 `10/10`。

---

## 快速开始

### 1. 本地零 Docker 启动（Windows / macOS / Linux）

默认 `TREE_ENGINE_MODE=local`，自动启用 SQLite WAL + 内存多分区 Broker + 内存 ControlBus：

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"

# 启动单进程本地控制台（Gateway + 内嵌 Worker）
python -m app.cli all-in-one --port 8000
```

打开浏览器即可访问：
- **可视化控制台 GUI**：`http://127.0.0.1:8000/`（支持一键测试幂等、模拟断网续传、实时 Cancel、DLQ 重放）
- **Swagger 交互文档**：`http://127.0.0.1:8000/docs`
- **Prometheus 指标**：`http://127.0.0.1:8000/metrics/prometheus`

### 2. 生产分布式集群启动（Docker Compose）

一键拉起 **PostgreSQL 16 + Redis 7 + Kafka 3.8 (KRaft) + Gateway + Worker × 2**：

```bash
docker compose up --build
```

配置真实大模型（DeepSeek / OpenAI 兼容）只需在 `.env` 填入：

```env
LLM_BASE_URL=https://api.deepseek.com/v1
LLM_API_KEY=sk-...
LLM_MODEL=deepseek-chat
```

### 3. 运行自动化测试与压测

```bash
# 24 项核心分布式不变量、防 Rebalance/队头阻塞、Time-Travel Fork 与 ReAct 单测
pytest -v

# 5 场景端到端实时演练
python scripts/demo_walkthrough.py

# 本地并发与混沌故障注入校验（local 模式）
python scripts/benchmark.py

# 生产集群并发 + SSE 断线重连压测（面向 docker compose up）
python scripts/stress_prod.py --base-url http://127.0.0.1:8000 --runs 500 --concurrency 40 --sse-clients 40
```

---

## 核心 API 速查

| 方法与路径 | 说明 |
|---|---|
| `GET /` | 内置零构建 Web 控制台（实时 SSE / 模拟断网续传 / Cancel / DLQ 重放） |
| `POST /v1/runs` | 异步提交 Agent 任务（支持 `Idempotency-Key` 幂等与 `X-Trace-Id` 透传） |
| `GET /v1/runs` | 查询最近任务列表 |
| `GET /v1/runs/{run_id}` | 查询任务状态、当前 `attempt_epoch`、重试次数与结果 |
| `GET /v1/runs/{run_id}/events` | SSE 实时事件流（支持 `Last-Event-ID` 请求头或 `?after_seq=` 断线续传） |
| `GET /v1/runs/{run_id}/history` | 拉取持久化事件日志 |
| `GET /v1/runs/{run_id}/checkpoints` | 查看任务所有已落盘的步骤级 Checkpoint 快照 |
| `POST /v1/runs/{run_id}/fork` | **Time-Travel 分叉重跑**：从指定历史 Checkpoint 分叉新任务（原历史不可变，跳过已完成步骤） |
| `POST /v1/runs/{run_id}/cancel` | 跨节点实时取消任务 |
| `GET /v1/dlq` | 查看死信队列任务列表 |
| `POST /v1/dlq/{run_id}/replay` | 一键重放死信任务回主队列 |
| `GET /healthz` / `GET /metrics` / `GET /metrics/prometheus` | 健康检查、JSON 指标与 Prometheus 标准指标 |

---

## 项目目录

```text
tree-engine/
├── app/
│   ├── domain/          # 领域模型、状态机合法转换表、异常体系
│   ├── storage/         # SQLAlchemy Async 双模表结构与 CAS/Fencing Token 仓储
│   ├── messaging/       # KafkaTaskBroker (aiokafka) & RedisControlBus (Pub/Sub + Lua)
│   ├── executor/        # MockAgentExecutor、ReActAgentExecutor (Tool/Checkpoint/LoopGuard)、AsyncAgentWorker
│   ├── gateway/         # FastAPI 路由、零漏事件 SSE 续传、内置 Web 控制台
│   └── observability/   # Prometheus 0.0.4 指标注册表
├── docs/
│   ├── architecture.md          # 完整架构与 Schema 设计文档
│   └── interview-deep-dive.md   # 核心源码手写级拆解与架构取舍复盘
├── scripts/                     # demo_walkthrough.py、benchmark.py & stress_prod.py
├── tests/                       # 24 项分布式不变量、反队头阻塞、Fork 与 ReAct 单元测试
├── Dockerfile
└── docker-compose.yml   # PG + Redis + Kafka KRaft + Gateway + 2 Workers
```
