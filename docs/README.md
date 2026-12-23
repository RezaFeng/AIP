# Y-Point 文档总览

[项目首页](../README.md) · [快速开始](../README.md#快速开始) · [贡献指南](../CONTRIBUTING.md)

命令与源码路径以仓库根目录为准。接口字段以运行实例的 `/docs` 或 `/api/v2/openapi.json` 为准，配置项以 [.env.example](../.env.example) 与 [app/core/config.py](../app/core/config.py) 为准。

## 快速上手与运维

| 任务 | 入口 |
| --- | --- |
| 用 Docker 部署、配置反向代理与离线 Swagger | [部署手册](deployment-guide.md) |
| 启动本地 API、Worker、PostgreSQL、Redis 与 RustFS | [本地开发](local-development.md) |
| 调整运行限额、弹性委派与 OTLP 遥测 | [配置与运行限额](configuration.md) |
| 执行数据库迁移、CI 门禁与分层测试 | [数据库迁移与测试](testing.md) |

## 总体架构与运行内核

| 领域 | 入口 |
| --- | --- |
| 分层 DAG、16 业务域、插件装配与数值治理矩阵 | [架构与核心业务](architecture.md) |
| 运行状态机、Worker 调度、增量快照、断线重连与 AG-UI 流 | [运行内核与分布式 Worker](runtime-and-worker.md) |
| 纯推理驱动、L0–L5 比例上下文预算与循环停滞治理 | [纯推理 Harness 与上下文预算](harness.md) |
| 会话生命周期、弹性子代理监督树、反应式收件箱与转交 | [会话与多 Agent 编排](sessions-and-orchestration.md) |

## 认证、模型、工具与沙箱

| 领域 | 入口 |
| --- | --- |
| 多租户认证、RBAC、能力代数收窄与动作绑定审批 | [认证、权限与治理](auth-and-governance.md) |
| 多模型目录、三车道 QoS 背压、客户端池与故障转移 | [模型网关与供应商韧性](providers-and-models.md) |
| 工具动态装配、副作用操作台账与 MCP 运行时治理 | [工具装配与 MCP 治理](tools-and-mcp.md) |
| 外部共享 MCP 服务端接入、`v2` 签名透传与 `/bindings/*` | [共享 MCP 鉴权与身份协议](mcp-authentication.md) |
| 算存分离双模沙箱（OpenSandbox / bwrap）、挂载计划与交付 | [沙箱与工作区架构](sandbox-and-workspace.md) |
| Skill 不可变 ZIP 包仓库与原生渐进披露 | [Skill 不可变包与原生加载](skills.md) |

## 工作区、记忆与自动化

| 领域 | 入口 |
| --- | --- |
| 纯 S3 预签名两阶段直传、多模态提取与交付物发布 | [文件存储与附件](artifacts.md) |
| 个人项目指令、派生黑板与版本化参考文件 | [单人项目工作区](projects.md) |
| 协作空间时间线、异步路由、群黑板与权限收窄 | [多人协作空间](spaces.md) |
| 多租户五维长期记忆、双路 RRF 检索与审核 | [多租户五维长期记忆](memory.md) |
| 定时与 Webhook 触发、幂等派发与无人值守治理 | [Agent 自动化](automations.md) |

## 架构决策记录（ADR）

- [0001 数据库调度器](adr/0001-automation-scheduler-architecture.md)
- [0002 无人值守治理](adr/0002-automation-unattended-governance.md)
- [0003 原生 OTLP 遥测与检查点回放](adr/0003-observability-and-replay.md)
- [0004 协作空间与多话题编排](adr/0004-collab-space-multi-agent-architecture.md)
