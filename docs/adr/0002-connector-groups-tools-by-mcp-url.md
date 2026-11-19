# 连接器 = 同一 mcp_url 下的一组 Tool，由前端聚合

> 状态：已被 [ADR 0003](./0003-connector-is-mcp-connection.md) 取代（2026-11-19，y-point `e03c587` 提供了 MCP 连接实体）。

用户认知中的连接器是一个业务系统（如 PMS），但 y-point 中每个远程 MCP 工具是一条独立的 Tool 记录，没有"MCP 服务器"实体。前端以 `mcp_url` 为键聚合 Tool 展示为一个连接器；新建时 discover 后批量创建 Tool，删除连接器即删除其下全部 Tool。script 类型 Tool 不暴露。

## Consequences

- 连接器级属性（名称、业务域、凭据）没有存储位置：名称取自 URL/首个工具，凭据随每个 Tool 分别保存。
- serverName 以工具名前缀保存（`serverName_远端工具名`），列表时从工具名反推，作为连接器名称；显示名称、API Key、额外 Headers、stdio、私网地址暂不支持，表单中标注暂未开放。
- 远端未声明读写属性的工具按外部写处理，未配置幂等契约并经管理员验收前不可调用；管理员可确认为只读（同时提交 `recovery_policy=safe`）。页面对不可调用的工具给出标注。
- 以上缺口已整理为后端方案（`docs/backend-proposals/mcp-server-config.md`），已向 y-point 提 issue：https://github.com/ExileLine/y-point/issues/1。
- 若后端将来提供服务器实体，应改为直接使用并删除前端聚合逻辑。
