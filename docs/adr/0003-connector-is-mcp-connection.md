# 连接器 = y-point 的 MCP 连接及绑定它的 Tool

> 取代 [ADR 0002](./0002-connector-groups-tools-by-mcp-url.md)。
>
> **y-point API v2 演进（2026-12-11）**：`/api/v2/mcp-connections` 原生支持 `scope=all&include_tools=true` 直接内嵌工具目录、`POST /mcp-connections/{id}/sync`（`dry_run` 探测与一步同步）、`If-Match` 乐观锁以及连接级级联删除与审批策略；独立的 `/tools` 增删改与单工具只读人工确认/重命名/单独启停流程已移除，前端连接器抽屉改为只读工具目录 + 一键远端同步。

y-point `e03c587` 新增了 MCP 连接实体（`/api/v1/mcp-connections`），保存名称、地址与 Bearer 凭据，Tool 通过 `mcp_connection_id` 绑定连接并有可编辑的 `display_name`。前端删除按 `mcp_url` 聚合和从工具名前缀反推 serverName 的逻辑，一个连接器直接对应一个连接；迁移前的旧 Tool（只有 deepwiki 测试数据）已手动绑定到新建的连接，前端不保留无连接 Tool 的兼容分支。

## Consequences

- 后端保存 Tool 时固定连接的当前版本（快照）：保存连接器时先更新连接，再逐个重新保存其下 Tool，使其绑定新版本，并写入新的显示名称与可见范围；停用的连接不能绑定，重新启用并保存时再绑定。
- Tool 的显示名称为“连接器名称 · 远端工具名”（同一用户下显示名称不能重复）；连接器改名时随之更新。
- 连接没有可见范围：可见范围保存在每个 Tool 上，由连接器统一设置；公开且带凭据时须在连接上允许共享凭据。共享资源页仍为静态示例。
- 后端只能对已保存的连接发现工具：添加时点“发现工具”即保存连接，未添加任何 Tool 就关闭时删除该连接。
- 后端删除连接不删除 Tool：删除连接器时先删 Tool，全部成功后再删连接。
- 工具目录不返回连接 ID，列表仍需逐个读取自己的 MCP Tool 详情后归组。
- 只支持 Streamable HTTP + 无鉴权 / Bearer；stdio（需管理员启动配置）不开放，额外 Headers 标注暂未开放。
