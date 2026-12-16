# 架构与核心业务

[文档总览](README.md) · [部署拓扑](../README.md#系统架构) · [架构测试](../tests/test_architecture_imports.py)

Y-Point 的 API 和 Worker 独立运行。外部前端 `nashu-aip` 和其他客户端通过 `/api/v2` 提交请求、订阅事件。数据库保存运行状态和恢复所需的检查点，S3 保存文件内容。

## 核心业务闭环

1. **接收请求**　[FastAPI 入口](../app/main.py) 注册中间件、异常处理器与路由。`app/api/v2/` 负责 HTTP 契约、鉴权和响应，业务决策交给领域服务。
2. **创建运行**　[运行生命周期](../app/services/runs/lifecycle.py) 创建 `AgentRun`，按线程控制排队。API 可以直接返回运行信息，也可以保持 SSE 连接。
3. **认领与执行**　[Worker 入口](../app/worker.py) 启动执行器。Worker 通过数据库租约认领任务，装配模型、上下文与工具，再由 [Harness](../app/services/harness/engine.py) 推进 `Agent.iter()`。
4. **保存与恢复**　每步新增的不可变消息按 `(tenant_id, thread_id, chunk_seq)` 增量写入 `yp_thread_message_chunk`，`RunStepSnapshot` 通过 `message_refs_json` 引用分块，消除长程运行 $O(N^2)$ 写放大；终态运行超期中间快照由 Worker 冷热分层 GC 回收。需要人工确认、定时休眠（`timer`）、外部信号（`external_event`）或语义停滞确认（`stagnation_alert`）时保存 `RunInterrupt` 并释放执行槽位。
5. **交付结果**　高频流式增量推入流缓冲（Redis Stream / 本地环形缓冲），结构边界一次性折叠落盘并按严格连续帧号回放，客户端通过 [事件流](../app/services/runs/streaming/) 接收模型输出和细粒度执行阶段变化。正式文件由产物服务发布，项目或空间按作用域归档并自动生成语义变更摘要。

提交、重连、取消与分叉的客户端操作见 [Run、会话与实时恢复](runs-and-sessions.md)。

## 后端模块与数据边界

`app/core/` 管理配置、枚举与基础设施。`app/models/` 定义持久化对象，`app/schemas/` 定义传输结构。服务位于 `app/services/`，下表按问题列出入口。

| 服务域 | 先查这里 | 职责 |
| --- | --- | --- |
| [auth](../app/services/auth/) | 登录失败、凭据过期 | 账号、浏览器会话与 Bearer 身份 |
| [agents](../app/services/agents/) | 助手配置、能力绑定 | 个人主控和专职 Agent 的配置与可见性 |
| [providers](../app/services/providers/) | 模型请求失败、限流 | 供应商连接、模型目录、三车道 QoS 自适应背压与分项 Token 用量 |
| [sessions](../app/services/sessions/) | 历史、委派、黑板、收件箱、转交 | 会话、反应式收件箱、协作黑板（`blackboard.py`）、DAG 委派/批处理工具（`subagent_tools.py`）与工作区任务工具 |
| [runs](../app/services/runs/) | 排队、审批、休眠、重连 | 运行生命周期、执行阶段投影、中断与流式卸载回放 |
| [worker](../app/services/worker/) | 任务未执行、进程退出 | 层次公平队列认领、租约续期、后台作业池与快照 GC |
| [harness](../app/services/harness/) | 模型上下文、停滞、工具循环 | 提示词、增量消息分块、比例预算、语义停滞告警与出站增强 |
| [tools](../app/services/tools/) | 工具暴露、调用结果 | 内置工具、执行策略和调用处理 |
| [mcp](../app/services/mcp/) | 远端工具、授权 | 连接、用户绑定和读写策略 |
| [sandbox](../app/services/sandbox/) | 代码执行、工作区恢复 | bwrap、OpenSandbox、租约与快照 |
| [skills](../app/services/skills/) | 技能发布和加载 | 不可变包、版本与挂载 |
| [artifacts](../app/services/artifacts/) | 附件、下载与交付物 | 访问控制、内容提取与私有对象存储 |
| [projects](../app/services/projects/) | 个人项目 | 跨会话动态黑板、文件版本摘要与任务联动 |
| [spaces](../app/services/spaces/) | 群消息、话题、成员权限 | 持久化异步路由执行（`router.py`/`routing_executor.py`）、$O(1)$ 动态黑板（`blackboard.py`）、群助手和群文件 |
| [automations](../app/services/automations/) | 定时或 Webhook 未触发 | 调度、派发、无人值守审批与收件箱 |
| [memory](../app/services/memory/) | 记忆召回、提炼、审核、遗忘 | 多租户五维长期记忆（`store_pg.py`/`policy.py`/`recall.py`/`jobs.py`）、可拔插原生 PG `vector` HNSW+GIN 双路 RRF 检索与出站副本注入 |

领域服务不得反向导入 API。运行核心通过 [hooks](../app/services/runs/hooks.py) 接收领域扩展，例如 [空间钩子](../app/services/spaces/hooks.py) 提供访问策略、上下文和完成后的归档。模块白名单、禁止导入方向及依赖环检查由架构测试维护。

## 核心对象与数据关系

- **会话和运行**　`AgentSession` 承载多轮历史。`thread_id` 界定执行顺序。主运行和子运行按父子关系追踪，转交使用 `handoff_from_run_id` 记录来源。
- **个人与共享范围**　[项目](projects.md) 在同一用户的会话间共享资料。[空间](spaces.md) 按成员授权共享时间线，每个话题拥有独立会话。自动化专属会话与人工话题隔离。
- **事务与存储**　生产使用 PostgreSQL，本地开发与测试可用 SQLite。迁移入口见 [数据库迁移与测试](testing.md)。运行步骤、决议与会话检查点同库提交。[附件和交付物](artifacts.md)、技能包与沙箱休眠快照使用 S3 对象存储。
- **通知与遥测**　多实例 SSE 通过 Redis 共享唤醒通知，单进程可用内存总线。可选 OTLP 追踪用于排查执行过程，运行恢复依赖数据库检查点。选型见 [ADR-0003](adr/0003-observability-and-replay.md)。
