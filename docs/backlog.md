# 待办与后续优化

本期交付顺序之外、已确认需要后续处理的事项。

## 对话与运行流（API v2 迁移后，2026-12-11）

前端已从 v1 AG-UI 入口迁移至 y-point API v2 原生接口：提交走 `POST /api/v2/sessions/{id}/runs`（带 `Idempotency-Key` 与 `If-Match` 乐观锁，**不再需要传完整历史，issue #2 的 409 重读重试已移除**），审批恢复走 `POST /api/v2/runs/{id}/interrupts/{iid}/resolve`，续传走 `GET /api/v2/runs/{id}/stream?after=&include_children=true`，历史走 `GET /api/v2/sessions/{id}/messages` 与 `GET /api/v2/protocols/ag-ui/runs/{id}/snapshot`，附件走 `/api/v2/artifacts`。剩余可优化项：

- **提交幂等重试**：协议支持用相同 `Idempotency-Key` 重试结果不明的提交，前端目前直接报错，未自动重试。
- **运行中的文件**：`y-point.artifact.available` 只给出文件 ID，前端在运行结束刷新历史后才显示文件卡片。
- **长会话分页加载**：v2 `GET /sessions/{id}/messages` 已支持游标分页，后续可改为按页加载（如 25～50 条，滚到顶部再加载更早轮次），并在折叠时延迟挂载历史运行过程。
- **对话内按需勾选技能与连接器**：当前技能/连接器仍绑定在 AI员工上（已支持每轮 `@AI员工` 动态委派）。若后续后端支持单轮覆盖技能/连接器（issue #7），再开放 `+ → 技能 / 连接器` 勾选。
- **用户主动停止生成后保留上下文**：见 issue #8（副本 `docs/backend-proposals/cancelled-run-context.md`）。
- **任务清单项显式关联子代理线程 ID（[issue #69](https://github.com/ExileLine/y-point/issues/69)）**：副本 `docs/backend-proposals/task-list-subagent-link.md`。`PinnedTaskList.tsx` 已预留读取 `item.subagent_thread_id` 并兼容成员名称匹配，待后端实现后即可实现 100% 精准绑定。
- **多人多AI员工协作群聊（[RezaFeng/AIP#30](https://github.com/RezaFeng/AIP/issues/30)）**：副本 `docs/backend-proposals/collab-space-v2.md`。原型 `02D`（`02.16` ~ `02.21`）已确认定稿，明确单 AI员工细粒度凭据模式（`trigger_user` / `shared_delegated`）、新成员可见公开历史、群自动任务全状态播报（无静默模式）与右侧 4 根标签工作区，待后端实现 `/api/v2/spaces/*` 后开始前端开发。
- **无标题长回答的增量解析**：如长回答流式渲染出现卡顿，可考虑按块冻结、只重新解析末尾。

## 连接器（MCP）后端缺口

y-point API v2 已完成连接级目录内嵌（`scope=all&include_tools=true`）、`sync` 一步同步（含 `dry_run`）、连接级级联删除与 `If-Match` 乐观锁，前端已全部接入。仍待处理：

- **“无需审批”与对话内始终允许（issue #6）**：后续如后端支持会话级放行策略，在审批卡片中补充“本对话允许此工具 / 全部允许”。
- **可见范围与单位授权（issue #5）**：连接器目前仅支持私有与指定用户共享（`can_edit === false` 归入“共享资源”），尚无“公开 + 单位授权”。
- 大结果分页读取 `artifacts/{id}/result-page` 未接入（结果已作为会话文件可预览 / 下载）。

## 技能后端缺口

y-point API v2 已取消草稿/发布/回退流程，改为不可变包直接上传（`POST /skills`、`POST /skills/{id}/versions`）与元数据轻量更新（`POST /skills/{id}/update`，不再生成新版本），前端已接入。仍待后端支持：

- 公开技能返回发布者姓名与部门（共享卡片发布者现为占位）。
- 删除前引用检查、导入重名返回已有技能 ID、显示名称字段、单位授权。

本期未做、后续可做：详情（文件树与预览）、版本列表 / 下载、在线编辑（含描述）、从对话创建。

## AI员工后端缺口（2026-11-20）

待用户决定后向 y-point 提 issue：

- Agent 输出不含技能的固定版本号：技能仍在保存时更新到最新版本（工具已由 `tool-upgrades` 解决）。
- Agent 没有可见范围（仅自己 / 公开），只能逐个授权指定用户；技能、Tool、Agent 都没有单位授权。用户要求三者共享方式一致（可见范围 + 单位授权），抽屉中两项为“暂未开放”占位，未使用指定用户共享接口。已提 issue https://github.com/ExileLine/y-point/issues/5（副本 `docs/backend-proposals/agent-visibility.md`）。后端支持后：抽屉启用可见范围与单位授权，卡片按实际可见范围显示，共享资源显示发布者。
- 共享的 Agent 不返回发布者姓名与部门：共享资源卡片为占位。
