# Tree-Engine

[![CI](https://github.com/zeetree11/tree-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/zeetree11/tree-engine/actions/workflows/ci.yml)

面向多租户、长耗时、多步骤 Agent 任务的 **Python 分布式异步执行引擎**（FastAPI + Kafka + Redis + PostgreSQL）。

详细架构图、数据表设计与分布式不变量说明见 [docs/architecture.md](docs/architecture.md)。

## 核心特性

- **网关与执行器解耦**：无状态 FastAPI Gateway 毫秒级接单，独立 `asyncio` Worker 池水平扩展消费。
- **Kafka Topic / 分区 / 消费者组**：按 `tenant_id:session_id` 一致性哈希分区保序、手动提交 Offset（At-Least-Once）、独立 DLQ Topic。
- **入站幂等防重**：`Idempotency-Key` + 请求体 SHA-256 指纹（同参数复用 `run_id`，异参数返回 `409 Conflict`）。
- **Fencing Token（`attempt_epoch`）防脑裂**：每次抢单递增 `attempt_epoch`，续租、写事件、写 Checkpoint、完成全链路 SQL CAS 校验，僵尸 Worker 自动失权。
- **Checkpoint 断点续跑 + 租约宕机接管**：步骤级快照落盘，Worker 崩溃后新节点直接从 `step_index + 1` 续跑。
- **零漏事件 SSE 断线续传**：先订阅 Redis Pub/Sub 缓冲 → 再按 `Last-Event-ID` 补拉 DB → 按 `seq` 精确去重无缝切实时流。
- **跨节点实时 Cancel + 死信队列（DLQ）重放**：Redis Pub/Sub 毫秒级广播中断；超限任务入 DLQ 并支持一键重放。
- **双模式运行**：
  - `TREE_ENGINE_MODE=local`：零 Docker 本地运行（SQLite `aiosqlite` + 内存多分区 Broker + 内存 Pub/Sub）。
  - `TREE_ENGINE_MODE=prod`：生产分布式运行（PostgreSQL `asyncpg` + Kafka `aiokafka` + Redis `redis.asyncio` Lua 限流与 Pub/Sub）。

## 本地快速启动（无需 Docker）

```bash
python -m venv .venv
.venv\Scripts\activate   # Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"

# 跑全套自动化测试
pytest -v

# 启动单进程本地演示（Gateway + 内嵌 Worker）
python -m app.cli all-in-one --port 8000
```

## 生产分布式启动（Docker Compose: PG + Redis + Kafka KRaft + Gateway + 2 Workers）

```bash
docker compose up --build
```

## 核心接口示例

```bash
# 1. 幂等提交异步 Agent 任务
curl -X POST http://127.0.0.1:8000/v1/runs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: req-001" \
  -d '{"tenant_id":"acme","session_id":"s1","prompt":"分析最新季度财报并生成总结"}'

# 2. SSE 实时流订阅（断线重连携带 Last-Event-ID 即可零丢失续传）
curl -N -H "Last-Event-ID: 2" http://127.0.0.1:8000/v1/runs/<run_id>/events

# 3. 跨节点实时取消
curl -X POST http://127.0.0.1:8000/v1/runs/<run_id>/cancel

# 4. 查看与重放死信队列
curl http://127.0.0.1:8000/v1/dlq
curl -X POST http://127.0.0.1:8000/v1/dlq/<run_id>/replay
```
