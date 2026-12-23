# 连接器 = Loom 的 MCP 连接及内嵌工具目录

前端的“连接器”直接对应 Loom API v2 的 MCP 连接实体（`/api/v2/mcp-connections`），保存名称、地址、鉴权方式、凭据及连接级审批策略。

## 决策要点

- **单一实体与内嵌目录**：通过 `GET /api/v2/mcp-connections?scope=all&include_tools=true` 一次读取连接与所属工具清单，前端不再按 URL 聚合工具或从工具名前缀反推连接名。
- **远端同步与乐观锁**：新增与刷新均调用 `POST /api/v2/mcp-connections/{id}/sync`（支持 `dry_run` 探测与一步同步），更新携带 `If-Match` 版本校验防止并发覆盖。
- **连接级级联与审批**：删除连接由后端级联清理关联工具与绑定；审批档位（`read_only` / `controlled_write` / `auto_approve`）统一收敛在连接级配置，不再维护单工具手工重命名或单独启停流程。
- **传输协议边界**：仅支持 Streamable HTTP（无鉴权、Bearer、API Key 与自定义 Header）；自定义 Header 校验拦截 `x-agent-*` 等保留前缀。
