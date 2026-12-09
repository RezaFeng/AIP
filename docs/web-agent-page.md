# Agent 页面

[文档总览](README.md) · [组件约定](web-component-guidelines.md)

页面与接口封装以 [web/src/features/agents/](../web/src/features/agents/)、[app/api/v1/agents.py](../app/api/v1/agents.py) 与 [app/schemas/agent.py](../app/schemas/agent.py) 为唯一真相源，本文仅保留交互与状态约束。

## 关键交互边界

- **目录与详情分离**：目录默认卡片视图并支持切换表格，区分本人与获共享 Agent；轻量查看走右侧抽屉，完整配置进入独立 `/agents/:id/studio` 路由，保留返回目录时的筛选上下文。
- **并发编辑冲突保护**：Studio 保存草稿携带乐观版本校验，遇到版本冲突（HTTP 409）时通过 `StudioConflict` 提示并完整保留表单未保存输入，绝不静默覆盖。
- **工具版本与共享授权**：工具升级需拥有者在 Studio 显式确认新版本摘要；共享授权变更立即影响被共享用户的后续新建会话与 Run，不影响已被锁定的历史快照。
- **新建默认值与限额**：表单限额与默认值从 `GET /api/v1/runtime-limits` 与 `GET /api/v1/models/available` 动态加载，不写死模型列表或服务端限额；`max_model_timeout_seconds` 与 `max_output_tokens` 允许留空表示跟随供应商或按窗口自动规划。
