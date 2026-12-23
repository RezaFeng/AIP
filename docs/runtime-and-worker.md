# 运行内核与分布式 Worker

[文档总览](README.md) · [总体架构](architecture.md) · [纯推理 Harness](harness.md) · [会话与多 Agent 编排](sessions-and-orchestration.md)

运行内核（[app/services/runtime/](../app/services/runtime/)）与分布式执行器（[app/services/worker/](../app/services/worker/)）共同负责任务的持久化排队、租约认领、单步推进、中断挂起、异常恢复、终态收口与双轨 AG-UI 1.0 实时事件流。HTTP 入口见 [app/api/v2/runs.py](../app/api/v2/runs.py)。

## Run 状态机与中断让位

`RunState` 与 `InterruptKind` 定义于 [app/core/enums/run.py](../app/core/enums/run.py)，状态转换由 [app/services/runtime/attempts.py](../app/services/runtime/attempts.py)、[app/services/runtime/lifecycle.py](../app/services/runtime/lifecycle.py) 与 [app/services/runtime/finalization.py](../app/services/runtime/finalization.py) 通过乐观锁与租约 CAS 严格保护：

```mermaid
stateDiagram-v2
    [*] --> QUEUED: "create_run 事务落盘"
    QUEUED --> RUNNING: "DatabaseRunQueue 认领 + mint_lease_token"
    QUEUED --> CANCELLED: "cancel_queued_run"
    RUNNING --> INTERRUPTED: "持久化 RunInterrupt 并释放执行槽位"
    INTERRUPTED --> RUNNING: "中断已解决 + 重新认领"
    INTERRUPTED --> CANCELLED: "取消 / 父树级联取消"
    RUNNING --> COMPLETED: "finalize_run + 交付物晋升"
    RUNNING --> FAILED: "不可恢复错误 / 预算耗尽"
    RUNNING --> TIMED_OUT: "执行 / 工具 / 模型超时"
    RUNNING --> CANCELLED: "CancelWatcher 检测到取消请求"
    COMPLETED --> [*]
    FAILED --> [*]
    TIMED_OUT --> [*]
    CANCELLED --> [*]
```

运行进入 `INTERRUPTED` 后立即释放 Worker 槽位，避免等待人工审批、外部信号或长程子代理阻塞并发执行。内置中断处理器由 [app/services/runtime/interrupts.py](../app/services/runtime/interrupts.py) 注册：

- `tool_approval`：工具或写操作人工审批确认（携带参数摘要绑定防止恢复期篡改）。
- `user_question`：原生 `AskUser` 提问交互。
- `delegation`：同步或 `await_subagents` 等待子运行完成，子运行终态经反应式收件箱或完成监听唤醒父运行。
- `timer`：定时休眠等待，到期由维护任务自动恢复。
- `external_event`：等待外部系统回调，由 `POST /api/v2/runs/events/{correlation_key}` 幂等唤醒。
- `stagnation_alert`：语义停滞二级检测触发的安全挂起确认。

## Worker 多池调度与租约围栏

[app/worker.py](../app/worker.py) 装配 `WorkerRuntime`（[app/services/worker/scheduler.py](../app/services/worker/scheduler.py)），在同一进程内协调主 Run 调度、四个独立后台作业池、心跳监控与集群 Leader 维护循环：

```mermaid
flowchart TD
    WAKE["Redis WakeupChannel (loom:stream:notify)"] --> WR["WorkerRuntime (app/services/worker/scheduler.py)"]
    WR --> Q["DatabaseRunQueue (admission.py)"]
    Q -->|"handoff > P0 > P1 > P2 + aging"| EXEC["execute_claimed_run (executor.py)"]
    EXEC --> LEASE["BatchLeaseManager (lease_epoch / lease_token CAS)"]
    EXEC --> RT["execute_text_run (runtime/execution.py)"]

    WR --> P1["BackgroundJobPool: space_routing"]
    WR --> P2["BackgroundJobPool: session_inbox"]
    WR --> P3["BackgroundJobPool: memory_extract"]
    WR --> P4["BackgroundJobPool: memory_index"]

    WR --> HB["WorkerHeartbeatLoop (monitor.py)"]
    HB --> MARK["实例隔离健康/就绪标记 (JSON)"]
    WR --> MAINT["Leader MaintenanceScheduler (maintenance.py)"]
    MAINT --> M1["自动化到期派发"]
    MAINT --> M2["过期/孤儿 Run 恢复"]
    MAINT --> M3["7 天中间快照冷热 GC"]
    MAINT --> M4["过期产物与孤儿对象清理"]
```

- **公平准入与防饥饿**：`DatabaseRunQueue` 按 `handoff (0) > P0_INTERACTIVE (1) > P1_SYNC_SUBAGENT (2) > P2_BACKGROUND (3)` 分层，每等待 `aging_step_seconds=180.0` 自动提升有效优先级；当首轮扫描窗口（`32..256`）填满时额外补扫高优任务、未出现租户及未出现用户，防止长批次洪峰遮蔽较晚入队的交互请求。PostgreSQL 下仅在配置了显式租户/用户/容器并发上限时加 `tx_advisory_lock`，无管理上限时依赖行锁与 `FOR UPDATE SKIP LOCKED`。
- **双保险租约与失权拦截**：每次认领生成新 `lease_token` 并递增 `lease_epoch`；`BatchLeaseManager` 周期性续租并监听取消信号。所有步骤提交、事件追加与终态写入均带 `attempt_where_clauses` 校验，旧 Worker 失权后无法覆写新主状态。
- **实例隔离探针与优雅排空**：每个 Worker 拥有独立运行目录、`health.json`（JSON 格式）与就绪标记。收到 `SIGTERM` 时立即撤销就绪态，等待在途任务与后台池在 `drain_seconds=75` 内排空。

## 增量检查点与双轨 AG-UI 实时流

```mermaid
sequenceDiagram
    participant RT as "Runtime 步骤循环 (steps.py)"
    participant DB as "PostgreSQL (chunks / snapshots / events)"
    participant AG as "AGUIEventBridge (streaming/ag_ui.py)"
    participant RD as "Redis (Stream + Pub/Sub)"
    participant SSE as "SSE 连接 (streaming/sse.py)"
    participant C as "客户端"

    RT->>DB: "追加不可变消息至 loom_thread_message_chunk"
    RT->>DB: "写入 RunStepSnapshot (message_refs_json + StepCursor v1)"
    RT->>AG: "推送高频 token / reasoning 增量"
    AG->>RD: "写入 Redis Stream (live frames)"
    AG->>DB: "结构边界折叠写入 loom_agent_run_event (连续 ag_ui_seq)"
    AG->>RD: "发布 Pub/Sub 唤醒信号"
    C->>SSE: "GET /api/v2/runs/{id}/stream (Last-Event-ID / after)"
    SSE->>RD: "先订阅共享频道，再读高水位去重"
    SSE->>DB: "缺口重放 + 30s 周期鉴权复核"
    SSE-->>C: "连续 AG-UI 1.0 事件帧"
```

- **增量分块快照**：不可变消息按 `(tenant_id, thread_id, chunk_seq)` 增量写入 `loom_thread_message_chunk`，`RunStepSnapshot` 保存 `message_refs_json` 引用与 `StepCursor`（`version=1`，`phase` 覆盖 `before_model`、`tool_planned`、`waiting`、`candidate_output`、`finalizing`、`completed`、`terminal`）。未知游标版本或损坏分块一律 fail-closed 拒止。
- **事务后通知**：业务事务通过 `PostCommitSignals` 缓冲唤醒、流与黑板修订号通知，仅在 `COMMIT` 成功后发出。
- **无缺口续传与鉴权复核**：[app/services/runtime/streaming/sse.py](../app/services/runtime/streaming/sse.py) 使用 `ReplayState` 纯状态机推进父子独立游标，先订阅再读高水位去重；API 进程复用单条共享 Redis Pub/Sub 连接实现 `O(1)` 扇出，并按每 30 秒数据库复核与零 DB 内存 JWT 过期检查守护长连接。

## 控制接口、引导与崩溃恢复

- **排队改单与中途引导**：`POST /api/v2/runs/{run_id}/update-queued` 支持带 `If-Match` 乐观锁修改未启动排队输入；`POST /api/v2/runs/{run_id}/steer` 向运行中任务注入 `asap`（立即）或 `when_idle`（空闲时）引导消息，在步间同步进入模型上下文。
- **孤儿恢复矩阵**：[app/services/runtime/recovery.py](../app/services/runtime/recovery.py) 的 `decide_orphan_recovery` 与 `reconcile_checkpoint` 按当前 `StepCursor` 阶段、在途 `loom_run_tool_action` 状态与重试次数决定恢复路径：未超过 `max_recovery_attempts=3` 且无未决不可重放副作用时从最近闭合检查点继续推进；存在未确认外部写操作时向模型回填明确异常说明并在需要时转为人工交互确认；超过恢复上限则安全终结为 `FAILED(failure_code="worker_restarted")` 并保留中断前进度。
- **快照冷热回收**：维护任务按 `(sort_ts, id)` 持久游标推进回收超过 `snapshot_retention_days=7` 的终态中间快照与孤儿消息分块，保留终态恢复点。
