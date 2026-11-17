# 待办与后续优化

本期交付顺序之外、已确认需要后续处理的事项。

## AG-UI 协议适配层优化

当前在前端 `src/api/agui.ts` 把 y-point 的运行事件翻译为 AG-UI 标准事件，界面只消费 AG-UI 事件。现状与后续方向：

- **标准事件覆盖不全**：y-point 不下发工具参数与结果，`TOOL_CALL_ARGS` / `TOOL_CALL_RESULT` 无法产生；没有步骤事件，`STEP_STARTED/FINISHED` 未使用。
- **自定义事件**：审批（`ypoint.approval_required/resolved`）、取消中、产物发布用 `CUSTOM` 表达。AG-UI 的人机协同标准做法是以 `RUN_FINISHED` 的 `interrupt` 结局结束运行、再以 resume 续跑，与 y-point“同一运行内挂起等待审批”的模型不同，需评估是否改造。
- **调用类型**：技能 / 连接器 / 知识库的区分目前靠每次工具事件后拉取 `/runs/{id}/calls` 补齐，可考虑放进事件 metadata。
- **历史消息**：历史记录仍按 y-point 消息结构组装，后续可统一为 AG-UI `MESSAGES_SNAPSHOT`。
- **迁移到后端**：理想形态是由 y-point（或网关）直接输出 AG-UI 事件流，前端删除翻译层并可接入 `@ag-ui/client`。
