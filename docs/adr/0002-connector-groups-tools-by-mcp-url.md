# 连接器 = 同一 mcp_url 下的一组 Tool，由前端聚合

用户认知中的连接器是一个业务系统（如 PMS），但 y-point 中每个远程 MCP 工具是一条独立的 Tool 记录，没有"MCP 服务器"实体。前端以 `mcp_url` 为键聚合 Tool 展示为一个连接器；新建时 discover 后批量创建 Tool，删除连接器即删除其下全部 Tool。script 类型 Tool 不暴露。

## Consequences

- 连接器级属性（名称、业务域、凭据）没有存储位置：名称取自 URL/首个工具，凭据随每个 Tool 分别保存。
- 若后端将来提供服务器实体，应改为直接使用并删除前端聚合逻辑。
