# Y-Point 文档总览

[返回项目首页](../README.md)

Y-Point 是基于 Pydantic AI 2.81.0 与 `pydantic-ai-harness` 0.81.0 的纯后端 AI Agent 运行平台（API + 独立 Worker），独立前端工作台维护在外部仓库 `nashu-aip`。本目录按任务组织当前有效的专题文档；文中命令默认在仓库根目录执行，源文件路径也相对于仓库根目录。

## 从这里开始

| 你想做什么 | 推荐入口 |
| --- | --- |
| 使用 `.env` + Docker Compose 快速启动 | [项目快速开始](../README.md#快速开始) · [部署手册](deployment-guide.md) |
| 本地开发与配套 RustFS 启动 API 与 Worker | [本地开发](local-development.md) |
| 了解 12-Factor 配置与运行限额 | [配置与运行限额](configuration.md) |
| 了解后端 15 域架构与核心数据流 | [架构与核心业务](architecture.md) |
| 配置管理员、供应商与模型目录 | [认证、授权与模型配置](authentication-and-models.md) |

## 核心运行与扩展专题

| 文档 | 覆盖内容 |
| --- | --- |
| [Run、会话与实时恢复](runs-and-sessions.md) | V2 原生 SSE 与 AG-UI 1.0 事件流、O(1) Redis Pub/Sub 多路复用与 30s 鉴权复核、单库 ACID 步骤快照、步骤级分叉、上下文压缩、循环守卫、纯 DB 中断审批与多 Worker 子代理委派。 |
| [独立沙箱与工具架构规范](sandbox-architecture-spec-261209.md) | OpenSandbox / `bwrap` 双模隔离、原生 `pydantic_ai.workspaces` 权限分级、`FileSystem` / `Shell` / `execute_python`、`/workspace/output/` 自动交付、纯 S3 会话休眠状态机与原生 MCP 工具治理。 |
| [Skill 不可变包与原生加载](skills.md) | 单规范 ZIP 不可变版本发布、O(1) 回滚、只读 `/skills/<skill_name>/` 水合与原生 `pydantic_ai_harness.Skills` 渐进披露。 |
| [文件存储与附件](artifacts.md) | 纯 S3 对象存储（默认 RustFS / 兼容 Ceph RGW、OBS、OSS）、流式下载与切片读取、`BinaryContent` 多模态上下文、办公文档提取与交付物自动发布。 |
| [单人项目工作区](projects.md) | 个人长期上下文容器、项目规范指令注入、`ProjectFile` 版本化交付物归档与共享参考文件沙箱挂载、审批受控自演进工具及会话/自动化级联联动。 |
| [多人多 Agent 协作空间](spaces.md) | 100% 共享群聊空间、内置零凭据群助手与 `WorkspaceTaskToolSource` 公开编排、两阶段无锁消息流、派生共享黑板、单响应者智能感知路由与群自动任务治理。 |
| [Agent 自动化](automations.md) | 定时 / 间隔 / 一次性 / Webhook 触发、集群 Leader 派发、无头治理、Standing Grant 与站内收件箱。 |

## 开发、测试与决策记录

| 文档 | 覆盖内容 |
| --- | --- |
| [数据库迁移与测试](testing.md) | 单基线 Alembic 迁移校验、快速/慢速/E2E 分层回归、架构守卫与 Ruff 静态检查。 |
| [贡献指南](../CONTRIBUTING.md) | 后端目录规范、API 与分层红线、验证流程与 PR 约定。 |
| [ADR-0001：自动化数据库调度器](adr/0001-automation-scheduler-architecture.md) | 基于主库与 `WorkerRuntime` 集群选主的自动化调度选型。 |
| [ADR-0002：自动化无人值守治理](adr/0002-automation-unattended-governance.md) | 无头审批策略、Standing Grant 与防递归边界。 |
| [ADR-0003：原生 OTLP 遥测与轻量回放演进](adr/0003-observability-and-replay.md) | 历史可观测性自研表方案的演进记录及原生 Pydantic AI OTLP + `runs/queries.py` 替代说明。 |
| [ADR-0004：多人多 Agent 协作空间架构](adr/0004-collab-space-multi-agent-architecture.md) | 100% 共享协作空间、内置零凭据群助手公开编排、两阶段无锁发消息、派生黑板单响应者路由、`COMPLETED` 水位线与群自动任务决策记录。 |

## 唯一真相源约定

专题文档仅保留架构边界、设计契约与运维要点；具体接口路径、请求/响应 Schema 与环境变量默认值以源码、[.env.example](../.env.example) 及启动 API 后的在线 OpenAPI（`/docs`、`/api/v2/openapi.json`）为唯一真相源。
