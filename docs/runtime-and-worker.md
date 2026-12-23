# 运行内核与 Worker

[文档总览](README.md) · [架构总览](architecture.md) · [推理循环与上下文预算](harness.md) · [会话与多 Agent 编排](sessions-and-orchestration.md)

直接在 HTTP 请求里跑 Agent 很容易出问题：用户刷新一下页面或者后端发个版，长任务就断了；要是任务卡在人工审批或等待子任务上，执行线程还会被一直占着。Loom 把请求受理和任务执行拆开，让每次运行都落库排队、按步存检查点、遇等待就让位、断线后按序号补齐事件。

![运行生命周期与断线续传](assets/loom-run-flow.svg)

## 状态怎么流转

```mermaid
stateDiagram-v2
    [*] --> queued: "提交请求 (幂等校验)"
    queued --> running: "Worker 认领并签发租约"
    queued --> cancelled: "排队期间取消"
    running --> interrupted: "需要审批 / 提问 / 等子任务 / 定时 / 回调"
    interrupted --> running: "收到结果后重新认领"
    interrupted --> cancelled: "用户或父任务取消"
    running --> completed: "发布文件并标记完成"
    running --> failed: "不可恢复错误或预算耗尽"
    running --> timed_out: "模型 / 工具 / 执行超时"
    running --> cancelled: "检测到取消信号"
```

任务进入 `interrupted` 后马上释放 Worker 槽位，不会堵住其他人的任务。目前支持 6 类暂停原因：写操作人工审批（`tool_approval`）、向用户提问（`user_question`）、等待子任务完成（`delegation`）、定时休眠（`timer`）、等待外部系统回调（`external_event`）以及模型停滞求助（`stagnation_alert`）。

## Worker 怎么选任务、防抢写

```mermaid
flowchart TD
    SIG["收到唤醒通知或定时扫描"] --> Q["从队列挑选待执行任务"]
    Q --> ORDER["优先级: 转交 > 交互 > 子任务 > 后台"]
    ORDER --> AGE["等待每满 180 秒自动升一级防饿死"]
    AGE --> LOCK["签发 lease_token 并递增 lease_epoch"]
    LOCK --> RUN["执行任务并定时续租"]
    RUN --> POOLS["独立后台池: 群路由 / 收件箱 / 记忆提炼 / 向量索引"]
    RUN --> MAINT["单主维护: 定时任务 / 恢复孤儿 / 清理旧快照与过期文件"]
```

当首轮扫描窗口（默认 `32..256` 条）被某一个租户的后台大批量任务塞满时，队列会额外补扫高优任务、其他租户和其他用户的待办，避免新进来的正常对话被挤在后面。

PostgreSQL 下，只有管理员显式设置了租户、用户或容器并发上限时才加事务咨询锁；留空时直接依赖行锁和 `SKIP LOCKED`。每次认领都会递增 `lease_epoch`，旧 Worker 就算卡死后恢复，写库时也会因为纪元不匹配被拒绝，不会覆盖新 Worker 的结果。收到 `SIGTERM` 后，Worker 会立刻撤掉就绪标记，并在 `75` 秒内把手头任务排空再退出。

## 断线怎么无缝续传

逐字输出的增量帧频率很高，全部写进数据库既慢又浪费空间。Loom 走两条通道配合：

1. **实时逐字输出走 Redis Stream**：延迟低，多台 API 实例共享同一条 Redis 频道推送给在线客户端。
2. **结构边界事件进 PostgreSQL**：步骤开始、工具结果、审批卡片和终态事件都会落盘并分配连续序号。

客户端带 `Last-Event-ID` 或 `after` 参数重连时，服务端先订阅通知再读当前高水位并去重，把错过的帧补齐后切回实时流。订阅期间每 `30` 秒复核一次数据库权限，同时在内存中检查 JWT 是否过期。

## 崩溃恢复、中途引导与快照清理

- **崩溃恢复**：进程意外挂掉后，维护任务会检查租约过期的任务。如果没超过最大恢复次数（默认 `3` 次），就从最近的闭合检查点继续跑；如果崩溃前恰好有一笔写操作结果不明，会明确把异常信息交给模型（必要时让人工确认），不会盲目重复执行写操作；超过恢复次数则标记失败并保留中断前的进度。
- **排队改单与中途引导**：任务还没开始跑时，可以带 `If-Match` 修改输入正文；任务正在跑时，可以发中途引导消息（选择立即生效 `asap` 或空闲时生效 `when_idle`），下一步会自动并入模型上下文。
- **增量检查点与清理**：每一步只把新增消息作为不可变分块写入数据库，快照里只存分块引用和步骤游标（`version=1`）。终态任务的中间快照默认保留 `7` 天，到期由维护任务按游标分批回收，保留终态恢复点。

## 源码与配置速查

- 路由：[app/api/v2/runs.py](../app/api/v2/runs.py)（含 `/update-queued`、`/steer`、`/cancel`、`/stream`、`/interrupts`、`/events/{correlation_key}`）
- 运行内核：[app/services/runtime/](../app/services/runtime/)（`lifecycle.py`、`attempts.py`、`execution.py`、`steps.py`、`recovery.py`、`finalization.py`、`interrupts.py`、`supervision.py`、`streaming/`）
- Worker 调度：[app/worker.py](../app/worker.py)、[app/services/worker/](../app/services/worker/)（`scheduler.py`、`admission.py`、`executor.py`、`monitor.py`、`maintenance.py`）
- 主要表：`loom_agent_run`、`loom_run_step_snapshot`、`loom_thread_message_chunk`、`loom_agent_run_event`、`loom_run_interrupt`、`loom_run_worker_heartbeat`、`loom_distributed_lease`
- 常用事件名：`agent.run-state`、`agent.resource`、`agent.blackboard`、`agent.subagent-state`、`agent.subagent-frame`、`agent.subagent-resource`、`agent.tool_activity`
- 常用配置：`WORKER_RUN_CONCURRENCY`、`WORKER_DRAIN_SECONDS`（`75`）、`WORKER_SNAPSHOT_RETENTION_DAYS`（`7`）、`WORKER_MAX_RECOVERY_ATTEMPTS`（`3`）
