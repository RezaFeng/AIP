# 待办与后续优化

本期交付顺序之外、已确认需要后续处理的事项。

## AG-UI 对接后续

y-point 已直接输出 AG-UI 1.0（2026-11-17，y-point `6a66226`），前端删除了翻译层：提交与审批恢复走 `POST /agents/{id}/ag-ui`，历史走 `GET /agents/{id}/ag-ui/threads/{sessionId}`，刷新或断线后用 `GET /runs/{id}/stream?after=` 续传。剩余可优化项：

- **提交幂等重试**：协议支持用相同 runId 与消息 ID 重试结果不明的提交，前端目前直接报错，未自动重试。
- **运行中的文件**：`y-point.artifact.available` 只给出文件 ID，前端在运行结束刷新历史后才显示文件卡片。
- **旧数据补充信息**：迁移前的助手消息补充信息以数据库 ID 为键，无法按消息 ID 对应，前端按 run_id 合并。
- **`@ag-ui/client`**：y-point 的游标续传、审批恢复需带完整历史等扩展与通用客户端不完全一致，暂未接入。
