# Loom 文档总览

[项目首页](../README.md) · [快速开始](../README.md#快速开始) · [贡献指南](../CONTRIBUTING.md)

不确定从哪开始时，先读 [项目首页](../README.md) 和 [架构总览](architecture.md)。接口字段查运行实例的 `/docs` 或 `/api/v2/openapi.json`，环境变量查 [.env.example](../.env.example) 和 [app/core/config.py](../app/core/config.py)。

## 快速上手与运维

| 你想做什么 | 文档 |
| --- | --- |
| 用 Docker 部署、配反向代理或离线看 Swagger | [部署手册](deployment-guide.md) |
| 在本机跑起 API、Worker 和依赖服务 | [本地开发](local-development.md) |
| 调整上下文比例、委派额度、超时或追踪开关 | [配置与限额](configuration.md) |
| 跑数据库迁移、CI 门禁和各业务域测试 | [数据库迁移与测试](testing.md) |

## 核心架构与运行

| 你想了解什么 | 文档 |
| --- | --- |
| 系统分工、16 个服务域边界与关键限额 | [架构总览](architecture.md) |
| 任务怎么排队、断线怎么续传、重启怎么恢复 | [运行内核与 Worker](runtime-and-worker.md) |
| 长对话怎么压缩、怎么防模型原地打转 | [推理循环与上下文预算](harness.md) |
| 多个 Agent 怎么分工协作、回退对话怎么实现 | [会话与多 Agent 编排](sessions-and-orchestration.md) |

## 权限、模型、工具与沙箱

| 你想了解什么 | 文档 |
| --- | --- |
| 登录、多租户隔离、授权收紧和参数绑定审批 | [认证、权限与治理](auth-and-governance.md) |
| 多模型接入、快慢车道隔离和连接池故障转移 | [模型网关与供应商韧性](providers-and-models.md) |
| 工具怎么挂载、写操作怎么记账、MCP 怎么管控 | [工具装配与 MCP](tools-and-mcp.md) |
| 自研或接入多用户共享 MCP 服务 | [共享 MCP 鉴权](mcp-authentication.md) |
| Python / Shell 隔离执行和工作区快照恢复 | [沙箱与工作区](sandbox-and-workspace.md) |
| ZIP 技能包发布、回滚与按需加载 | [Skill 技能包](skills.md) |

## 工作区、记忆与自动化

| 你想了解什么 | 文档 |
| --- | --- |
| 大文件直传 S3、附件解析与交付物发布 | [文件存储](artifacts.md) |
| 个人项目的共享指令、文件版本与看板任务 | [单人项目](projects.md) |
| 群聊时间线、异步路由与成员权限控制 | [多人协作空间](spaces.md) |
| 五维长期记忆、混合检索与审批遗忘 | [长期记忆](memory.md) |
| 定时任务、Webhook 触发与无人值守审批 | [Agent 自动化](automations.md) |

## 架构决策记录

- [0001 数据库调度器](adr/0001-automation-scheduler-architecture.md)
- [0002 无人值守治理](adr/0002-automation-unattended-governance.md)
- [0003 原生 OTLP 追踪与检查点回退](adr/0003-observability-and-replay.md)
- [0004 协作空间与多话题编排](adr/0004-collab-space-multi-agent-architecture.md)
