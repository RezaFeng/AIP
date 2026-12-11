# 普通对话挂在每个用户私有的隐藏智能体"南枢助手"下

> **状态：已由 y-point API v2 取代（2026-12-11）**。y-point API v2 新增平台默认主智能体（`GET /api/v2/platform/default-agent`）与顶层会话接口（`GET/POST /api/v2/sessions`），并支持每轮通过 `mentioned_agent_ids`（`@AI员工`）委派专业智能体。前端已移除客户端自建“南枢助手”（删除 `src/features/chat/assistant.ts`），所有新对话统一进入顶层会话，旧路由 `/chat/:agentId/:sessionId` 重定向至 `/chat/:sessionId`。

y-point 的会话必须属于某个智能体（`/agents/{id}/sessions`），无智能体的 `POST /runs` 没有会话列表与历史，且后端不允许修改。因此前端在用户首次进入对话时为其创建一个私有智能体"南枢助手"（按固定名称识别），未选 AI员工的对话都建在它下面，并在 AI员工列表中隐藏它。

## Considered Options

- 管理员建一个共享助手：y-point 只能逐个用户共享，新用户需手工补授权。
- 强制先选 AI员工：与原型"嗨，我是你的专属AI"的开放输入不符。

## Consequences

- 识别依赖名称约定；用户若通过其他客户端改名，前端会再建一个。
- 会话列表需遍历"我的 + 共享给我的"全部智能体再合并排序，没有单一分页接口。
