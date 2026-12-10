# Tree-Engine 核心源码手写级拆解与面试深挖手册

> 针对 4 个面试官最爱深挖的分布式硬核模块，整理**可手写级伪代码 + 压迫追问标准答法**，避免“只懂架构图、抠到细节答不上来”。

---

## 一、长耗时 Agent 任务 vs Kafka：如何解决 Rebalance 与队头阻塞？（最高频压轴追问）

### 面试官原题
> “Agent 跑一次要 30 秒到 5 分钟。如果 Worker 跑完才提交 Kafka Offset，很容易超过 `max.poll.interval.ms` 触发 Rebalance，而且会把同分区其他租户全堵死（Head-of-Line Blocking）；如果拉到就丢进异步池并发跑，同会话顺序和 At-Least-Once 怎么保证？”

### 我们的代码级取舍（`app/messaging/broker.py` + `app/executor/worker.py`）
核心思想：**让 Kafka 和 PostgreSQL 各干最擅长的事，不要拿 Kafka 的 5 分钟 poll 窗口硬扛 10 分钟 Agent 任务**。
- **Kafka 负责**：高并发削峰 + 至少一次（At-Least-Once）送达 Worker 完成抢单；
- **PostgreSQL Lease + Checkpoint + Reaper 负责**：长耗时执行期（30s~10min）的持久化与故障接管。

#### 手写级核心逻辑（3 步闭环）
```python
# 1. Claim-Before-Commit（broker.py + worker.py._dispatch_message）
#    消费循环只做 2~5ms 的 DB CAS 抢单，抢单落库拿到租约后立刻 Commit Offset
async def _dispatch_message(msg):
    claimed = await repo.claim_run(msg.envelope.run_id, worker_id, lease_ttl=15)
    if claimed is None:
        return  # 幂等跳过：已终态或正被健康 Worker 持有
    task = asyncio.create_task(_execute_claimed(msg.envelope, claimed.run))
    inflight_tasks.add(task)
    # 立刻返回 -> Kafka 立即 commit(offset + 1)，永不触发 max.poll.interval.ms Rebalance！

# 2. 满载背压 pause/resume（broker.py.KafkaTaskBroker.consume_runs）
if not can_accept():  # len(inflight_tasks) >= worker_concurrency
    consumer.pause(*assigned)
    await consumer.getmany(timeout_ms=200, max_records=0)  # 保持心跳，不拉新消息
    continue
consumer.resume(*assigned)

# 3. 消除跨租户队头阻塞 + 保留同会话有序（worker.py._SessionLockPool）
#    同分区内不同 tenant:session 并发跑；同一 tenant:session 串行拿引用计数锁
async with session_locks.acquire(f"{tenant_id}:{session_id}"):
    await executor.execute(ctx)
```

### 追问：“刚 Commit 完 Offset，Worker 还没跑完就被 `kill -9` 怎么办？任务丢了吗？”
- **绝不会丢**：因为我们在 Commit Offset **之前**已经通过 `claim_run()` 把 `status='running'` 和 `lease_expires_at = now + 15s` 原子落进了 PostgreSQL！
- Worker 被 `kill -9` 后心跳停止，15 秒后其他健康 Worker 的 `reap_expired_leases()` 扫到过期租约，原子把状态重置回 `queued` 并重新发一条消息进 Kafka，新 Worker 抢单后从最新 Checkpoint 断点续跑。

---

## 二、Fencing Token（`attempt_epoch`）防脑裂与 CAS SQL（`app/storage/repository.py`）

### 面试官原题
> “老 Worker 因为 GC 卡住 20 秒，租约过期后新 Worker 接管了任务；此时老 Worker 恢复过来写结果，你怎么防止它把新 Worker 的数据覆盖掉？”

### 手写级 SQL（必须能默写）
```sql
-- 1. 原子抢单：只有 queued 或租约已过期的 running 才能抢，并单调递增 Fencing Token
UPDATE runs
SET status = 'running',
    attempt_epoch = attempt_epoch + 1,
    worker_id = :worker_id,
    lease_expires_at = :now + :lease_ttl
WHERE id = :run_id
  AND cancel_requested = FALSE
  AND (
    status = 'queued'
    OR (status = 'running' AND lease_expires_at < :now)
  );
-- 校验 rowcount == 1，否则说明被别人抢走或已取消

-- 2. 所有后续写操作（续租 / 写事件 / 写 Checkpoint / 标记完成）强制带 epoch 校验
UPDATE runs
SET status = 'completed', result_json = :result, lease_expires_at = NULL
WHERE id = :run_id
  AND attempt_epoch = :my_epoch   -- ★ Fencing Token 门禁
  AND status = 'running';
-- rowcount == 0 -> 抛出 StaleEpochError，僵尸 Worker 立即自我中止！
```

---

## 三、零漏事件 SSE 断线续传（`app/gateway/sse.py`）

### 面试官原题
> “前端断网重连带 `Last-Event-ID: 42`，你先查库再订阅 Redis Pub/Sub，查库到订阅中间那 10 毫秒产生的新事件漏了怎么办？”

### 手写级核心算法（先订阅缓冲 → 再补库 → 去重 + 补洞）
```python
async def stream_run_events(run_id, last_event_id):
    cursor = max(0, last_event_id)

    # ① 先订阅 Redis Pub/Sub！查库期间的新事件先缓存在 live_queue，绝不丢失
    async with bus.subscribe_events(run_id) as live_queue:
        # ② 再查 PostgreSQL 补拉 seq > cursor 的权威历史事件
        for evt in await repo.list_events_after(run_id, after_seq=cursor):
            cursor = evt.seq
            yield format_sse(evt)
            if evt.event_type in TERMINAL_EVENTS:
                return

        if is_terminal(await repo.get_run(run_id)):
            return

        # ③ 切回实时队列，严格按 seq 去重 + 跳号补洞
        while True:
            evt = await wait_for(live_queue.get(), timeout=15)  # 超时发 `: keepalive`
            if evt.seq <= cursor:
                continue  # 丢弃已在步骤②补发过的重复事件
            if evt.seq > cursor + 1:
                # 极端情况 Pub/Sub 丢帧导致跳号 -> 立即回查 DB 补齐空洞
                for missing in await repo.list_events_after(run_id, after_seq=cursor):
                    if missing.seq > cursor:
                        cursor = missing.seq
                        yield format_sse(missing)
                continue
            cursor = evt.seq
            yield format_sse(evt)
            if evt.event_type in TERMINAL_EVENTS:
                return
```

---

## 四、租约心跳与跨节点实时 Cancel（`app/executor/worker.py`）

### 面试官原题
> “Cancel 请求打到 Gateway B，任务跑在 Worker A，怎么立刻停掉？如果 Cancel 发出去时 Worker A 还没来得及订阅 Redis 频道怎么办？”

### 双保险设计（Pub/Sub 实时推 + DB 标志位兜底）
1. **Gateway 侧**：收到 `POST /v1/runs/{id}/cancel`，先改库（`queued` 直接置 `cancelled`；`running` 置 `cancel_requested = true`），再往 Redis Pub/Sub 广播 `tree:run:cancel:{id}`。
2. **Worker 侧**：
   - `subscribe_cancel(run_id)` 订阅频道后，**立刻反查一次 DB 的 `cancel_requested`**（彻底堵死“订阅前广播已发走”的竞态窗口！）；
   - 后台心跳协程每 `heartbeat_interval` 秒续租的同时也会检查 `cancel_requested`；
   - 一旦触发 `cancel_event`，立刻 `exec_task.cancel()` 中止 Agent 协程，再以 `WHERE attempt_epoch = :epoch` 原子落库 `cancelled` 并广播 `run.cancelled`。

---

## 五、真实 6 容器集群排障实战案例（面试加分杀手锏）

在 2C4G 云主机拉起真实 `PostgreSQL 16 + Redis 7 + Kafka 3.8 + Gateway + Worker × 2` 压测 1,000 并发任务时，真实抓出并修复了 3 个单机测试完全测不出的分布式 Bug：
1. **`aiokafka` 背压崩溃**：`consumer.pause()` 暂停分区后调 `getmany(max_records=0)` 直接抛 `ValueError: max_records must be a positive Integer`，改为 `max_records=1`（分区暂停状态下仍返回空批次并保活心跳）。
2. **多容器冷启 DDL 竞态**：Gateway 与双 Worker 同一毫秒并行执行 `CREATE TABLE IF NOT EXISTS` 触发 PostgreSQL `pg_type` 唯一冲突，在 `init_schema()` 加 `SELECT pg_advisory_xact_lock(7373001)` 串行化初始化彻底根治。
3. **高并发连接池瓶颈**：50 并发提交下 SQLAlchemy 默认 `pool_size=5` 导致连接等待，按生产负载调优为 `pool_size=20, max_overflow=30, pool_pre_ping=True` 后 **1,000/1,000 HTTP 202、1,000/1,000 完成、50/50 并发 SSE 续传零丢失**，随后执行真实 `docker kill -s KILL tree-engine-worker-2-1` 验证存活 `worker-1` 自动接管并跳过已完成 Step 1 续跑完成（`attempt_epoch: 1 → 2`）。

---

## 六、诚实边界（面试主动提，直接加分）

1. **资源约束说明**：2C4G 单机同时托管 6 个容器（PG + Kafka + Redis + Gateway + 2 Workers），50 并发打满 CPU 时网关 P50 约 939ms、吞吐 45.6 req/s；生产多机拆分部署后网关不再与 Kafka/PG 争抢 CPU，延迟可进一步下降一个数量级。
2. **DB 写与 Kafka 发消息双写窗口**：`POST /v1/runs` 目前是先落 DB `queued` 再发 Kafka；若网关写完 DB 瞬间进程崩溃会导致一条孤儿 `queued` 行。生产演进方案是补 **Transactional Outbox（本地消息表）** 或由 Reaper 定期扫描超时的 `queued` 行兜底重投。
