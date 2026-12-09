# Playground 与 Agent 会话工作台

[文档总览](README.md) · [AG-UI 契约](ag-ui.md) · [组件约定](web-component-guidelines.md)

页面实现位于 [web/src/features/sessions/](../web/src/features/sessions/)，AG-UI 流式协议与状态规约封装于 [web/src/lib/ag-ui.ts](../web/src/lib/ag-ui.ts)，执行活动与中断面板组件位于 [web/src/components/RunActivity.tsx](../web/src/components/RunActivity.tsx)。

## 对话体验与消息操作边界

- **无闪烁切换与后台同步**：历史消息有数据时后台静默同步，不卸载消息列表或用骨架屏覆盖；流式结束切换终态不得清空已有正文；仅当用户位于底部时自动滚底，向上回读时锁住阅读位置。
- **消息操作与分支**：支持复制原文与代码块独立复制；合规已保存回复支持「从此轮新建分支」（见 [从历史回复创建会话分支](runs-and-sessions.md#从历史回复创建会话分支)）。
- **附件与产物下载**：用户消息 `attachments` 与助手消息 `artifacts` 均逐次经服务端授权接口预览或下载（响应 `no-store`），未发布到消息的文件不出现下载入口；支持 `.pptx` 上传提取与按页预览（详见 [PowerPoint 演示文稿](artifacts.md#对话中的-powerpoint-演示文稿)）。

## 执行活动、诊断与工具审批

- **统一过程与终态**：`RunActivity` 合并展示任务步骤与工具调用（按 `taskId` 归组），断线先追平冻结上界快照再接观察流，失败/超时/取消轮次仅保留最后模型片段作为未完成正文并停止输出光标。
- **当前运行诊断**：活动 Run 默认每 5 秒轮询详情并在标签页隐藏、切换或失权时自动暂停/清空；管理员可在运行监控页每 10 秒观察队列与 Worker 心跳。
- **中断审批与会话放行**：进入 `interrupted` 后事件驱动读取中断详情并经 AG-UI `resume` 提交决定；输入区「审批选项」弹出浮层管理本轮审批与会话内临时放行（规则见 [审批声明与可调用状态](tools.md#mcp-审批声明与可调用状态) 与 [对话内放行与撤销](tools.md#对话内放行与撤销)），不回显敏感参数或凭据。
