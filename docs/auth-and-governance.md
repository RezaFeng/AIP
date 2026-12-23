# 认证、权限与治理

[文档总览](README.md) · [架构总览](architecture.md) · [工具装配与 MCP](tools-and-mcp.md)

企业内网跑 Agent，权限最怕两种漏洞：一是应用代码漏写一条 `WHERE tenant_id = ?`，导致 A 租户看到 B 租户的数据；二是用户审批了一句“查询订单”，结果模型恢复执行时把参数换成了“删除订单”。Loom 在数据库层启用行级隔离，在执行前把所有授权层取交集收紧，并把审批卡片绑定到规范化后的参数摘要。

## 登录方式与多租户隔离

```mermaid
flowchart TD
    B["浏览器登录 (HttpOnly Cookie)"] --> ID["校验身份并确定活动租户"]
    T["API 客户端 (Bearer + 轮换刷新令牌)"] --> ID
    S["4A / OIDC 单点登录 (PKCE + 托管上游令牌)"] --> ID
    ID --> CTX["写入当前事务租户 ID"]
    CTX --> RLS["PostgreSQL 行级安全策略 (RLS)"]
    RLS --> ROLE["运行账号无超级权限、无法绕过 RLS"]
```

- **三种接入方式**：浏览器使用 `HttpOnly` Cookie 配合刷新/登出；程序化客户端用 `Bearer` 访问令牌和原子轮换的刷新令牌；接入统一身份认证时走 4A / OIDC PKCE 流程，并加密托管上游 4A 令牌供共享 MCP 直透。
- **数据库行级隔离**：所有租户表都在 PostgreSQL 上启用 `ENABLE/FORCE ROW LEVEL SECURITY`。即使业务查询漏写过滤条件，不带超级权限的运行账号也读不到其他租户的行。平台共享资产（`tenant_id IS NULL`）只对所有租户开放只读查询，写删仍受严格限制。切换活动租户会签发新的访问令牌。
- **组织架构与角色**：支持维护多级部门树、外部目录批量同步、工号绑定、内置角色和自定义角色。停用成员或调整组织时，会触发监听回调同步收回权限。

## 权限怎么逐层收紧

Loom 判定一次工具调用、子任务派生或沙箱资源时，会把所有适用的限制取交集。越往下游只能收紧，不能放宽：

```mermaid
flowchart LR
    P1["平台全局配置"] --> INTER["逐层取交集"]
    P2["租户配额与开关"] --> INTER
    P3["个人授权与发布范围"] --> INTER
    P4["Agent 绑定覆盖"] --> INTER
    P5["项目 / 协作空间档位"] --> INTER
    P6["父任务委派限制"] --> INTER
    INTER --> RES{"执行判定"}
    RES -->|"允许"| OK["直接执行"]
    RES -->|"越权或只读"| DENY["返回拒绝说明"]
    RES -->|"需要人工确认"| WAIT["挂起等待审批"]
```

资产分为四级可见性：私有、定向授权、租户内发布、全平台发布。查询 Agent、模型和 Skill 列表时，去重、草稿/发布版本选择、计数和分页全部在 SQL 层完成，不会出现“先查 20 条再内存过滤导致只剩 3 条”的错页问题。

## 参数绑定审批与发布工单

- **防止审批后换参数**：生成人工审批中断时，系统会对规范化后的工具参数计算摘要并一并落盘。用户点击同意后，恢复执行前会再次核对参数摘要和最新策略；只要参数变了或权限已经被撤销，就拒绝放行。
- **分级免审批**：个人会话里支持按工具或会话范围记住放行（协作空间交互运行禁用“全部放行”）；无人值守自动化有独立的常驻授权，随时可以一键撤销。
- **组织审批链工单**：发布或申请跨组织资产时，系统按申请人和目标资产所在部门的最近公共祖先计算审批链，支持先预演再提交工单。一旦授权被撤销、成员被停用、供应商被关闭或个人 MCP 被解绑，受影响的在途任务会立刻中止。

## 源码与配置速查

- 路由：[app/api/v2/auth.py](../app/api/v2/auth.py)、[app/api/v2/users.py](../app/api/v2/users.py)、[app/api/v2/tenants.py](../app/api/v2/tenants.py)、[app/api/v2/governance.py](../app/api/v2/governance.py)、[app/api/v2/agents.py](../app/api/v2/agents.py)
- 领域服务（零跨服务依赖）：[app/services/auth/](../app/services/auth/)（`identity.py`、`tenants.py`、`rbac.py`、`sso.py`、`grants.py`、`publications.py`、`delegation.py`、`authorization.py`、`approvals.py`、`hooks.py`）
- 租户上下文与安全工具：[app/core/tenant.py](../app/core/tenant.py)、[app/core/security.py](../app/core/security.py)
- 主要表：`loom_admin`、`loom_auth_session`、`loom_tenant`、`loom_tenant_member`、`loom_org_unit`、`loom_role`、`loom_role_binding`、`loom_resource_grant`、`loom_approval_ticket`、`loom_audit_event`
