# 架构与核心业务

[文档总览](README.md) · [部署拓扑](../README.md#系统架构) · [架构测试](../tests/test_architecture_imports.py)

Y-Point 的 API 和 Worker 独立运行。外部前端 `nashu-aip` 和其他客户端通过 `/api/v2` 提交请求、订阅事件。数据库保存运行状态和恢复所需的检查点，S3 保存文件内容。

## 核心业务闭环

1. **接收请求**　[FastAPI 入口](../app/main.py) 注册中间件、异常处理器与路由。`app/api/v2/` 负责 HTTP 契约、鉴权和响应，业务决策交给领域服务。
2. **创建运行**　[运行生命周期](../app/services/runs/lifecycle.py) 创建 `AgentRun`，按线程控制排队。API 可以直接返回运行信息，也可以保持 SSE 连接。
3. **认领与执行**　[Worker 入口](../app/worker.py) 启动执行器。Worker 通过数据库租约认领任务，装配模型、上下文与工具，再由 [Harness](../app/services/harness/engine.py) 推进 `Agent.iter()`。
4. **保存与恢复**　每步的消息历史和控制状态写入 `RunStepSnapshot`。需要人工确认时保存 `RunInterrupt` 并释放执行槽位。决议落库后，Worker 根据检查点继续执行。
5. **交付结果**　客户端通过 [事件流](../app/services/runs/streaming/) 接收模型输出和状态变化。正式文件由产物服务发布，项目或空间按作用域归档。

提交、重连、取消与分叉的客户端操作见 [Run、会话与实时恢复](runs-and-sessions.md)。

## 后端模块与数据边界

`app/core/` 管理配置、枚举与基础设施。`app/models/` 定义持久化对象，`app/schemas/` 定义传输结构。服务位于 `app/services/`，下表按问题列出入口。

| 服务域 | 先查这里 | 职责 |
| --- | --- | --- |
| [auth](../app/services/auth/) | 登录失败、凭据过期 | 账号、浏览器会话与 Bearer 身份 |
| [agents](../app/services/agents/) | 助手配置、能力绑定 | 个人主控和专职 Agent 的配置与可见性 |
| [providers](../app/services/providers/) | 模型请求失败、限流 | 供应商连接、模型目录与网关故障转移 |
| [sessions](../app/services/sessions/) | 历史、委派、转交 | 会话、子代理线程和工作区任务工具 |
| [runs](../app/services/runs/) | 排队、审批、取消、重连 | 运行生命周期、查询、检查点与事件流 |
| [worker](../app/services/worker/) | 任务未执行、进程退出 | 队列认领、租约续期、执行与故障回收 |
| [harness](../app/services/harness/) | 模型上下文、工具循环 | 提示词、上下文压缩与逐步执行 |
| [tools](../app/services/tools/) | 工具暴露、调用结果 | 内置工具、执行策略和调用处理 |
| [mcp](../app/services/mcp/) | 远端工具、授权 | 连接、用户绑定和读写策略 |
| [sandbox](../app/services/sandbox/) | 代码执行、工作区恢复 | bwrap、OpenSandbox、租约与快照 |
| [skills](../app/services/skills/) | 技能发布和加载 | 不可变包、版本与挂载 |
| [artifacts](../app/services/artifacts/) | 附件、下载与交付物 | 访问控制、内容提取与私有对象存储 |
| [projects](../app/services/projects/) | 个人项目 | 跨会话上下文、文件版本与任务联动 |
| [spaces](../app/services/spaces/) | 群消息、话题、成员权限 | 共享时间线、路由、群助手和群文件 |
| [automations](../app/services/automations/) | 定时或 Webhook 未触发 | 调度、派发、无人值守审批与收件箱 |

领域服务不得反向导入 API。运行核心通过 [hooks](../app/services/runs/hooks.py) 接收领域扩展，例如 [空间钩子](../app/services/spaces/hooks.py) 提供访问策略、上下文和完成后的归档。模块白名单、禁止导入方向及依赖环检查由架构测试维护。

## 核心对象与数据关系

- **会话和运行**　`AgentSession` 承载多轮历史。`thread_id` 界定执行顺序。主运行和子运行按父子关系追踪，转交使用 `handoff_from_run_id` 记录来源。
- **个人与共享范围**　[项目](projects.md) 在同一用户的会话间共享资料。[空间](spaces.md) 按成员授权共享时间线，每个话题拥有独立会话。自动化专属会话与人工话题隔离。
- **事务与存储**　生产使用 PostgreSQL，本地开发与测试可用 SQLite。迁移入口见 [数据库迁移与测试](testing.md)。运行步骤、决议与会话检查点同库提交。[附件和交付物](artifacts.md)、技能包与沙箱休眠快照使用 S3 对象存储。
- **通知与遥测**　多实例 SSE 通过 Redis 共享唤醒通知，单进程可用内存总线。可选 OTLP 追踪用于排查执行过程，运行恢复依赖数据库检查点。选型见 [ADR-0003](adr/0003-observability-and-replay.md)。
