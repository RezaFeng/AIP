# 认证、权限与治理

[文档总览](README.md) · [总体架构](architecture.md) · [工具装配与 MCP 治理](tools-and-mcp.md)

认证与治理域（[app/services/auth/](../app/services/auth/)）是零跨服务依赖的基础领域包，统一承载身份认证、多租户、组织树 RBAC、4A/OIDC SSO、资源授权、资产四级可见性发布、能力代数收窄与审批工单。HTTP 入口分布于 [app/api/v2/auth.py](../app/api/v2/auth.py)、[app/api/v2/users.py](../app/api/v2/users.py)、[app/api/v2/tenants.py](../app/api/v2/tenants.py)、[app/api/v2/governance.py](../app/api/v2/governance.py) 与 [app/api/v2/agents.py](../app/api/v2/agents.py)。

## 身份认证与多租户 RLS 隔离

```mermaid
flowchart TD
    subgraph Client["接入模式"]
        WEB["浏览器 (HttpOnly Cookie + CSRF)"]
        API["程序化客户端 (Bearer + Refresh 原子轮换)"]
        SSO["4A / OIDC SSO (PKCE + 上游令牌托管)"]
    end

    ID["identity.py / sso.py 校验与切换租户"] --> CTX["tenant_scope ContextVar (app/core/tenant.py)"]
    CTX --> DB["PostgreSQL 连接钩子: SET LOCAL app.current_tenant_id"]
    DB --> RLS["ENABLE / FORCE ROW LEVEL SECURITY"]
    RLS --> ROLE["运行角色: NOSUPERUSER / NOBYPASSRLS"]
    CTX -->|"跨域后台任务"| SYS["显式 system_cross_tenant_scope 审计作用域"]
```

- **双通道会话**：浏览器端使用 `HttpOnly` Cookie 配合 `refresh`/`logout` 管理短期访问令牌；程序化客户端使用 `POST /api/v2/auth/tokens` 与原子轮换刷新令牌 `POST /api/v2/auth/tokens/refresh`；支持平台级与租户私有 OIDC/4A IdP 配置，回调验签后签发平台令牌并加密托管上游 4A 令牌（用于 MCP `upstream_4a_token` 直透）。
- **租户上下文与数据库行级安全**：所有租户级表启用 PostgreSQL `ENABLE/FORCE ROW LEVEL SECURITY` 策略，连接事务自动绑定当前活动租户；切换租户（`POST /api/v2/auth/switch-tenant`）签发新访问令牌。非租户隔离操作须显式进入 `system_cross_tenant_scope`。
- **组织树与 RBAC**：[app/services/auth/tenants.py](../app/services/auth/tenants.py) 与 [app/services/auth/rbac.py](../app/services/auth/rbac.py) 维护组织单元树（支持子树移动与外部目录批量同步）、成员工号/组织归属、内置角色与自定义角色绑定；成员停用或调岗通过 [app/services/auth/hooks.py](../app/services/auth/hooks.py) 的监听钩子联动撤销权限。

## 能力代数与单调收窄

[app/services/auth/delegation.py](../app/services/auth/delegation.py) 与 [app/services/auth/authorization.py](../app/services/auth/authorization.py) 对工具调用、子代理派生、沙箱资源与交付物配额执行严格交集收窄（`intersect_capability_layers`），任何下游层只能收紧、不可放宽：

```mermaid
flowchart LR
    L1["平台配置 (AppSettings)"] --> INTER["intersect_capability_layers (单调收窄)"]
    L2["租户治理策略"] --> INTER
    L3["主体授权 (ResourceGrant / Publication)"] --> INTER
    L4["Agent 工具绑定覆盖"] --> INTER
    L5["工作区 / 协作空间 AccessTier"] --> INTER
    L6["委派链 DelegationLimits"] --> INTER
    INTER --> DEC["ToolAuthorizationDecision"]
    DEC -->|"允许"| ALLOW["ALLOW 直接执行"]
    DEC -->|"越权 / 只读"| DENY["DENY 结构化拒绝"]
    DEC -->|"需人工确认"| APPROVE["REQUIRE_APPROVAL 动作绑定中断"]
```

- **统一策略事实**：`resolve_run_policy_facts` 在每次准入判定时聚合资源事实（`ResourceAuthorizationFact`）与领域执行事实（`DomainExecutionFact`），结合实时撤权状态输出 `ToolAuthorizationDecision`，包含生效能力集与数值约束（`effective_capabilities`、`effective_constraints`）。
- **四层资产发布与鉴权后分页**：[app/services/auth/grants.py](../app/services/auth/grants.py) 与 [app/services/auth/publications.py](../app/services/auth/publications.py) 定义四级可见性（私有、定向授权、租户发布、平台发布）。Agent、模型与 Skill 目录在 SQL 层完成多租户授权去重、草稿/发布版本选择、总数统计与稳定分页，避免内存过滤造成分页失真。

## 动作绑定审批与组织工单

- **参数摘要绑定防篡改**：[app/services/auth/approvals.py](../app/services/auth/approvals.py) 的 `canonicalize_tool_arguments` 与 `build_action_binding_payload` 对规范化后的工具参数生成确定性摘要，与 `RunInterrupt(kind="tool_approval")` 绑定；恢复执行时复核参数摘要与当前策略未漂移，杜绝审批后参数被替换或策略已撤销仍放行。
- **分级授权记忆**：交互会话内支持基于 v2 契约的会话级免审批放行（`GET / POST /api/v2/sessions/{session_id}/approval-grants*`，协作空间交互运行禁用 `ALL` 放行）；无人值守自动化使用独立的 Standing Grant 策略。
- **LCA 组织审批链工单**：资产发布或受控访问审批通过 `compute_lca_org_path` 计算申请人与目标资产所属组织的最近公共祖先路径生成审批链，经 `POST /api/v2/governance/publications/preview` 预演后提交工单（`/api/v2/governance/approval-tickets*`），审批通过或下架即时联动更新授权与在途任务。
- **实时撤权**：授权撤销、成员停用、模型/供应商停用或个人 MCP 解绑通过 `grant_revoked` 与 `member_deactivated` 监听器实时失效缓存并取消受影响的在途运行。
