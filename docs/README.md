# Y-Point 文档总览

[项目首页](../README.md) · [快速开始](../README.md#快速开始) · [贡献指南](../CONTRIBUTING.md)

命令与源码路径以仓库根目录为准。接口字段查运行实例的 `/docs` 或 `/api/v2/openapi.json`，配置项查 [.env.example](../.env.example) 和 `app/core/config.py`。

## 从这里开始

| 任务 | 入口 |
| --- | --- |
| 用 Docker 部署、配置网关或离线查看 Swagger | [部署手册](deployment-guide.md) |
| 启动 API、Worker 和 RustFS | [本地开发](local-development.md) · [阶段 4 推理与调度](runtime-plan-4.md) |
| 调整运行限额与遥测 | [配置与运行限额](configuration.md) |
| 定位服务域、插件装配与回滚矩阵 | [架构与核心业务](architecture.md) |
| 排查对话故障、安排整改与发布验收 | [对话稳定性整改与验收清单](runtime-acceptance-checklist.md) |
| 迁移数据库、选择测试范围 | [数据库迁移与测试](testing.md) · [运行内核整改总览与阶段 0](runtime-plan-0.md) |

## 核心运行与扩展专题

| 任务 | 入口 |
| --- | --- |
| 管理账号、供应商和模型目录 | [认证、授权与模型配置](authentication-and-models.md) |
| 排查队列、SSE、审批、委派与分叉 | [Run、会话与实时恢复](runs-and-sessions.md) · [阶段 1 运行生命周期](runtime-plan-1.md) |
| 配置沙箱、工具权限和 MCP | [独立沙箱与工具架构](sandbox-architecture-spec-261209.md) |
| 开发共享 MCP 服务、验签与个人绑定 | [共享 MCP 鉴权与身份协议](mcp-authentication.md) · [阶段 2 授权与工具执行](runtime-plan-2.md) |
| 发布、加载或回滚技能 | [Skill 不可变包](skills.md) |
| 上传、提取、下载与发布文件 | [文件存储与附件](artifacts.md) · [阶段 3 工作区与沙箱](runtime-plan-3.md) |
| 跨会话共享个人资料和成果 | [单人项目工作区](projects.md) |
| 排查群消息路由、群助手与权限 | [多人协作空间](spaces.md) |
| 配置定时任务、Webhook 与审批 | [Agent 自动化](automations.md) |
| 多租户五维长期记忆、检索与审核 | [多租户五维记忆](memory.md) · [阶段 5 派生数据与运维](runtime-plan-5.md) |

## 架构决策记录

- [0001 数据库调度器](adr/0001-automation-scheduler-architecture.md)
- [0002 无人值守治理](adr/0002-automation-unattended-governance.md)
- [0003 遥测与回放](adr/0003-observability-and-replay.md)
- [0004 协作空间与多话题编排](adr/0004-collab-space-multi-agent-architecture.md)
