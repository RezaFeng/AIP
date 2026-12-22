# 交接记录（2026-12-22 更新）

南枢前端（`nashu-aip`）对接 y-point 后端。决策与术语见 `GLOSSARY.md`、`docs/adr/`、`docs/backlog.md`。

## 〇、当前状态（2026-12-22：工具活动详情与历史运行过程按需回放）

已完成前端消费 `ACTIVITY_SNAPSHOT(activityType="yp.tool_activity")` 与历史轮次按需回放运行过程（对齐 y-point `f5084514`、`689973ca`，通过 `prettier` / `typecheck` / `lint` / `build` 与 Playwright 1440px/390px 截图验证，**待用户验收**）：

- **工具活动解析与单行元信息**：新增 `src/features/agent-runtime/toolActivity.ts`，校验 `yp.tool_activity` 负载（兼容 camelCase 可选字段），按操作类型生成单行灰色元信息（路径、增删行数、匹配数、条目数、退出码/行数）并提取可展开代码详情（`diff`、写入 `content` 或命令文本）。
- **调用行折叠预览**：新增 `src/features/agent-runtime/CallStep.tsx`，从 `RunProcess.tsx` 抽离调用行渲染并共享 `StepIcon`；复用现有 `Markdown` / Shiki 渲染带高亮的 unified diff、写入内容与命令（限高 `max-h-64` 可滚动，超长提示 8KB 截断）。
- **统一历史运行回放底座**：在 `src/features/agent-runtime/runStreamEngine.ts` 新增共享原语 `replayFinishedRun(runId, signal)`（先水合运行与子代理，再排空回放流直至 EOF），`src/features/agent-runtime/queries.ts`（`useRunReplay`）统一以 `['runs', runId, 'replay']` 缓存完整 `Reply`；个人对话 `RunProcess.tsx`、协作群聊内联卡片 `SpaceMessages.tsx`（终态历史消息设置 `replayable: true`）与群聊任务标签页 `SpaceTaskTab.tsx`（冷终态复用缓存，不再重复建连）共用同一套回放底座。移除 `spaceLiveRuns.ts` 中的 `allowTerminalReplay` 冷回放分支（该 store 仅保留活跃流观测与尾帧排空），同步清理 `SpacePendingApprovalDock.tsx`。
- **回归脚本**：`/tmp/pw/tool-activity-e2e.py`（个人对话：展开前不请求、展开触发 1 次回放、标题/元信息/diff 展开与折叠再展开缓存复用，附 1440px/390px 截图 `/tmp/pw/tool-activity-1440.png`、`/tmp/pw/tool-activity-390.png`）；`/tmp/pw/space-replay-e2e.py`（协作群聊：内联展开触发 1 次回放，打开“查看对话”任务页共享缓存不发第二次 stream 请求，附 `/tmp/pw/space-replay-1440.png`）。

---

### 2026-12-13：个人对话项目工作区联调接入

已完成单人项目工作区（Projects）前端接入（对齐 y-point `f36a9bf9` `/api/v2/projects*` 与 `/api/v2/sessions?project_id=...` / `unassigned=true`，通过 `prettier` / `typecheck` / `lint` / `build` 与 Playwright 端到端及视觉截图校验，**待用户验收**）：

- **OpenAPI 与 API 封装**：重新执行 `pnpm gen:api` 更新 `src/api/schema.generated.ts`；新增 `src/api/projects.ts` 封装项目 CRUD（`If-Match`）、归档/置顶、软删除（可选 `delete_sessions`）与共享参考文件管理（列表、绑定、直传、移除）；扩展 `src/api/chat.ts` 支持 `sessionApi.list({ archived, projectId, unassigned })`、`create(..., projectId)` 与 `update(..., { project_id })`；`labels.ts` 补充 `update_project_instructions` 与 `pin_project_file` 中文名称。
- **侧栏项目树与默认工作区隔离**：新增 `src/features/chat/projects/`（`queries.ts`、`ProjectSidebarSection.tsx`、`ProjectDrawer.tsx`、`DeleteProjectDialog.tsx`）；替换个人对话侧栏原 `项目` 占位，支持按需展开加载项目内对话（`/sessions?project_id=...`）、查看已归档项目、右键/悬停菜单（新建项目内对话、项目设置、共享文件、置顶、归档、删除）；默认工作区对话列表调用 `/sessions?archived=false&unassigned=true` 与项目严格隔离，搜索与归档态跨全部工作区检索并标注所属项目。
- **对话创建、头部直达、会话迁移与自动任务联动**：新建对话输入框 `默认工作区` 按钮升级为真实的 `WorkspacePicker`（支持 `?project=` 预选、项目默认模型自动跟随与快捷新建项目）；对话菜单新增 `移动到工作区` 子菜单；对话头部展示可点击的项目工作区徽标直达配置/共享文件抽屉；自动任务表单 `关联个人项目` 同步从占位升级为真实的 `project_id` 选择器并适配 `project_archived` / `project_deleted` 暂停原因。
- **回归脚本**：`/tmp/pw/projects-workspace-e2e.mjs`（覆盖 `unassigned=true`、`project_id` 过滤、项目 CRUD + `If-Match`、共享文件上传/移除、工作区新建对话、对话跨工作区迁移与 `delete_sessions=false` 删除确认，0 报错与 1440px/390px 截图复检）。

---

### 2026-12-13：自动任务页面功能 & 管理台用户管理

已完成高度解耦的自动任务模块（对接 Pencil `03.01`~`03.03` 与 y-point v2 `/api/v2/automations/*` 全部接口，已通过 `prettier` / `typecheck` / `lint` / `build` 与 Playwright 契约/全态视觉 E2E 校验，**待用户验收**）：

- **独立 API 与自治模块**：新增 `src/api/automations.ts`（封装列表/详情/新建/更新/暂停/恢复/删除/手动试跑/运行记录/日程预览/Webhook 密钥轮换/常驻授权撤销/站内收件箱与已读接口，严格区分 `automation.version` 与 `standing_grants.version` 乐观锁头及 `Idempotency-Key`）及 `src/features/automations/*`；仅修改 `src/app/router.tsx` 接入 `/automation` 与 `/automation/:automationId`，不触碰对话、拓展、模型管理、外壳与样式模块。
- **主从分栏与完整治理交互**：桌面端左侧 `任务列表` / `运行收件箱` 双页签 + 状态/触发类型/关键词筛选，点击任务右侧并排停靠详情面板（窄屏自动切换 `Sheet` 抽屉）；规则页支持 `cron`（每天/工作日/每周/每月/自定义 Cron）、`interval`、`once`、`webhook` 四类触发器、`POST /automations/schedule-preview` 实时中文预览、目标 AI员工与模型覆写、执行位置（`fresh`/`reuse`）、无人值守审批策略、一次性 Webhook 密钥弹窗与轮换、常驻免审批工具逐项/全部撤销，以及熔断/AI员工删除/待审批异常提示；原型中后端暂未支持的“关联个人项目 / 关联协作空间”以禁用态 + `暂未开放` 占位；运行记录与收件箱支持自动轮询、单条/全部已读及直达 `/chat/:sessionId` 审批或查看结果。
- **回归脚本**：`/tmp/pw/automations-e2e.mjs`（覆盖全部契约断言、乐观锁/幂等头、0 控制台报错与 1440px/390px 截图验收；本机运行中的 Docker y-point 管理员密码与文档默认测试账号不同，故以同构 v2 状态机契约验收，待用户使用本机账号登录实测联调）。

---

### 2026-12-12：对话页多智能体编排与协作成员工作区

已完成对话页多智能体编排可视化与交互功能（全部通过 `prettier` / `typecheck` / `lint` / `build` 与 Playwright E2E 验证，**待用户验收**）：

- **OpenAPI 类型与 API 封装**：重新执行 `pnpm gen:api` 对齐 y-point `a73914d` / `ba9a8e4`，在 `src/api/chat.ts` 接入 `GET /sessions/{id}/files`、`GET /sessions/{id}/subagents`、`GET /sessions/{id}/subagents/{thread_id}`、`POST /sessions/{id}/subagents/{thread_id}/runs` 与 `POST /runs/{id}/steer`，适配 `RunExecutionMode`（`sync`/`background`）、`ArtifactVisibility`（`deliverable`/`internal`）、`SessionFileOut`、`pending_main_sync_count` 与 `producer_name`/`producer_thread_id`。
- **独立后台子智能体观察与跨标签页流式保活**：新增模块级 `subagentLiveRuns.ts`（与主对话 `liveRuns.ts` 同构的 Zustand Store），彻底解耦 `SubagentTab` 挂载/卸载生命周期，切换工作区标签或收起抽屉后后台持续接收流式增量、切回首帧即刻无损恢复；移除主/子运行流中残存的失效 404 `/protocols/ag-ui/runs/{id}/snapshot` 调用，统一改为 y-point v2 真实的 `GET /runs/{id}` + `GET /runs/{id}/stream?after=...` 重放（后端 `init_run_tracker` 自动重放 PG 帧与未落库 Redis 增量）；`useBackgroundSubagents.ts` 仅监听未被主运行或 `subagentLiveRuns` 托管的成员；`SubagentTab.tsx` 并发排队边界仅拦截 `workspace_mode === 'shared'`，释放 `isolated` / `readonly` 成员并行直聊能力。
- **服务端统一会话文件栏与自动版本升级**：`ChatSession.tsx` 与 `SessionFiles.tsx` 切换至 `GET /sessions/{id}/files`（覆盖子标签页直聊上传与后台子智能体交付物，按文件名收敛版本），展示多版本标识（`vN`）与产出者来源，支持点击或右键“查看来源对话”直达协作成员标签页；`Workspace.tsx` 与 `FilePreview.tsx` 自动将已打开的同名交付物预览标签页升级到最新 `artifact_id`（避免旧版缓存与重复同名标签）；`FileChip.tsx` 同步透传产出者/内部交接来源。
- **右上角协作成员入口**：`ChatHeader.tsx` 新增 `Bot` 图标 + 数量 + 聚合状态点胶囊（按最高优先级着色：琥珀待确认 > 主蓝运行中 > 红异常 > 绿已完成），点击展开右侧工作区抽屉。
- **右侧统一多标签工作区**：`Workspace.tsx` 统一管理 `协作成员`、`文件` 两个根标签（不可关闭）以及已打开的文件预览与协作成员独立可关闭标签页；`SubagentList.tsx` 按优先级列出协作成员与实时状态（无底部说明小字，支持轻量 `后台运行` / `有新进展` 徽章）；`SubagentTab.tsx` 复用 `assistant-ui` 的 `AssistantRuntimeProvider` + `Thread` + `YPointUserMessage` / `YPointAssistantMessage` 与主对话保持完全一致的对话与输入框视觉（左侧仅保留上传附件按钮，移除 `@AI员工` / 模型切换与顶部“自动同步”标记），完整支持主控委派折叠指令、执行过程、交付物预览、就地审批（`ApprovalCard`）、运行中 `steer` 补充引导、`cancel` 停止、共享工作区自动排队及空闲/隔离并行直聊。
- **整页滚动溢出修复**：为 `ChatPage.tsx`、`Workspace.tsx`、`SessionFiles.tsx`、`SubagentList.tsx` 补全 `relative min-h-0 overflow-hidden` 定位/裁剪边界，避免运行态动画或代码/Markdown 块在 `SidebarInset` 上触发整页滚动与底部大块留白。
- **任务清单与运行过程直达**：`PinnedTaskList.tsx` 与 `RunProcess.tsx` 支持直接点击协作成员跳转至对应独立标签页并高亮查看中状态；任务项显式 `subagent_thread_id` 关联缺口已向 y-point 提交 [issue #69](https://github.com/ExileLine/y-point/issues/69)（副本 `docs/backend-proposals/task-list-subagent-link.md`），当前兼容按成员名称匹配及任务清单标题栏快捷入口。
- **委派等待期无阻塞继续主对话（对接 y-point `b808170`）**：当主运行处于 `interrupted(delegation)` 等待态且无活跃 `shared` 工作区协作成员时，`ChatSession.tsx` 放行主对话框输入与发送（直接呈现原生发送按钮 `↑`，避免空输入显示停止按钮造成“仍被阻塞”的误导），发送新消息触发后端原子将运行中的隔离/只读协作成员转为 `background` 后台执行并立即开启新一轮主对话；`SubagentTab.tsx` 自动识别转后台并无缝续接流式输出；同步修复 `RunProcess.tsx` 与 `ConversationList.tsx` 将 `interrupted(delegation)` 误标为“等待你的确认”的问题，以及 `reply.ts` 在 `ACTIVITY_SNAPSHOT(y-point.run)` 与 `RUN_FINISHED(delegation)` 上的 `interruptKind` 一致性。
- **多人多AI员工协作群聊前端（已全量对接 `feat/collab-space` `2a4fbf8` 真实 API v2 契约）**：
  - 在 `电网智能体.pen` 新增 `02D` 分区 6 张原型页（`02.16` ~ `02.21`），后端方案提交为 [RezaFeng/AIP#30](https://github.com/RezaFeng/AIP/issues/30)（本地副本 `docs/backend-proposals/collab-space-v2.md`）。
  - 已从 `../y-point` `feat/collab-space`（`2a4fbf8`）重新生成 `src/api/schema.generated.ts`（涵盖全部 31 个 `/api/v2/spaces/*` 接口、`UserDirectoryItemOut`、公开可见 `AgentOut`、`InterruptOut.can_current_user_approve` 等），并将 `src/api/spaces.ts`、`src/api/agents.ts`（`listUsable`）、`src/api/chat.ts`（`runApi.artifacts`）及 `src/features/chat/collab/*` 全量对齐至真实契约：
    - 修正 `SpaceOut.current_user_role`、`SpaceAgentOut.name` / `credential_healthy` / `access_tier`、`SpaceMemberOut.nickname`、`SpaceMessageCreateIn`（移除 `extra="forbid"` 禁止的 `model_id`、补齐 `require_mcp_approval` / `context_artifact_ids` / `reply_to_seq`）、`SpaceMessageOut.payload`（`automation_dispatch` 全状态播报卡、`private_to_trigger` 一键 `公开到全群`、`withdrawn` 撤回态）、`SpaceFileOut`（私密文件一键 `公开`、多版本展开、`delete`）、群自动任务分页契约与 `If-Match` 乐观锁（`pause`/`resume`/`delete`/`standing-grants/revoke`）及 `shared_delegated` AI 校验。
    - 修正 `spaceApi.observeEvents` 真实 SSE `event:` 字段解析与 60s 空闲断线自动续连；单任务标签页 `SpaceTaskTab.tsx` 直接对接标准 `/api/v2/runs/{id}` + `/stream`（实时 AG-UI 流与 `RunProcess`）+ `/interrupts`（真实 `can_current_user_approve`）+ `/artifacts` + `/steer` + `/cancel`；新建群与邀请同事接入真实 `GET /api/v2/users/directory` 搜索选人。
    - 保留 404/405/501 优雅降级（本地 Docker 容器 `y-point-api-1` 当前仍在 `refactor/major`，重建切换至 `feat/collab-space` 后 `http://127.0.0.1:5180/chat/spaces` 即可直接全功能可用）。
  - 实测与回归脚本：`/tmp/pw/collab-live-e2e.mjs`（针对临时独立运行的真实 `feat/collab-space` 后端 + RustFS 跑通建群、用户目录搜索、发消息与 SSE、文件重复上传 v2/v1 版本链、群自动任务创建与 `If-Match` 启停、群背景编辑与单 AI 细粒度权限切换，0 接口报错、0 溢出）、`/tmp/pw/multi-agent-e2e.mjs`、`/tmp/pw/artifact-refresh-e2e.mjs`、`/tmp/pw/async-delegation-e2e.mjs`。

---

### 前序记录（2026-12-11：全量完成 y-point API v2 迁移）

已完成从 y-point API v1 到 **y-point API v2**（OpenAPI 3.1.0，分支 `refactor/major` `ed7b162`）的全量迁移，共分 5 个阶段提交（`ece4d52`、`eb19a19`、`a86b23f`、`11bc503`、`272b8a6`），全部通过 `prettier` / `typecheck` / `lint` / `build` 校验，**待用户联调验收**：

1. **API v2 协议底座、OpenAPI 类型生成与 HttpOnly Cookie 认证（`ece4d52`）**：
   - 引入 `openapi-typescript`（`pnpm gen:api`，脚本 `scripts/gen-api-types.mjs` 支持 `OPENAPI_FILE` / `OPENAPI_URL` / `../y-point/.venv/bin/python`），生成 `src/api/schema.generated.ts`。
   - `src/api/client.ts` 切换至 `/api/v2`，移除 `{code, message, data}` 外壳，接入 RFC 9457 `ProblemDetails` 错误解析、`204` 空响应、`If-Match` 乐观锁、基于 `src/utils/id.ts` 的 `Idempotency-Key` 与 `BroadcastChannel('nashu:auth')` 多标签同步。
   - 登录认证升级为 HttpOnly `SameSite=Strict` Cookie 会话（`/api/v2/auth/sessions`、`/auth/sessions/current/refresh`、`/auth/sessions/current/logout`、`GET /api/v2/users/me`），Access Token 仅驻留内存，不再写 `localStorage`。
   - `vite.config.ts` 开发代理设置 `changeOrigin: false`（满足后端同源 `Origin` 校验，避免 `/api/v2/auth/sessions` 返回 403）。
2. **模型与供应商管理（`eb19a19`）**：
   - `src/api/models.ts` 与 `src/features/model-admin/` 全量对接 v2：支持 `openai_chat` / `openai_responses`、6 种鉴权方式、三段超时、`max_concurrency`、`model_kind`（对话/向量/重排）、`reasoning`/`rerank` 能力、多槽位默认模型（`GET/POST /models/defaults`）、统一探活（`POST /models/{id}/probes`）与 `If-Match`。
3. **技能管理（`a86b23f`）**：
   - 对接 v2 不可变包接口：`POST /skills`、`POST /skills/{id}/versions`、`POST /skills/{id}/update`（`If-Match` 使用元数据锁 `skill.version`，而非包版本 `current_version`）、`POST /skills/{id}/delete`，移除草稿/发布/回退链路。
4. **连接器与 AI员工管理（`11bc503`）**：
   - 连接器改为 `GET /mcp-connections?scope=all&include_tools=true`、单步 `POST /mcp-connections/{id}/sync`（支持 `dry_run` 探测）、只读工具目录与连接级删除/审批策略，移除旧 `/tools` 增删改与单工具只读人工确认弹窗。
   - AI员工改为 v2 `AgentMcpConnectionIn`（`selection_mode: 'all'`）、`bindingsHealth` / `upgradeBindings`，点击开始对话跳转 `/chat?mention=<agentId>`。
5. **统一对话 + `@AI员工` + V2 原生事件流（`272b8a6`）**：
   - 废止 ADR 0001 客户端私有“南枢助手”（删除 `src/features/chat/assistant.ts`），所有新对话走顶层 `/api/v2/sessions`（由后端平台默认主智能体驱动），支持每轮 `@AI员工`（`mentioned_agent_ids`）并在运行过程中实时与历史展示子智能体委派卡片（`y-point.subagent-state` / `subagent-frame` / `subagent-resource`）。
   - 对话提交走 `POST /api/v2/sessions/{id}/runs`（`Accept: text/event-stream`、`Idempotency-Key`、`If-Match`），审批恢复走 `POST /api/v2/runs/{id}/interrupts/{iid}/resolve`，续传走 `GET /api/v2/runs/{id}/stream?after=&include_children=true`，历史走 `GET /api/v2/sessions/{id}/messages` + `GET /api/v2/protocols/ag-ui/runs/{id}/snapshot`，附件走 `/api/v2/artifacts`。旧路由 `/chat/:agentId/:sessionId` 自动重定向至 `/chat/:sessionId`。

---

### 历史记录（v1 阶段，2026-11-20 ~ 2026-11-24）

第 4 步“会话文件预览”、第 5 步“连接器”、第 6 步“技能”、第 7 步“AI员工”已完成，**等待用户验收**；下一步是第 8 步“工作台 / 工作台模板 / 自动任务 / 知识空间 静态页”。开发规则与必读文档见根目录 [AGENTS.md](../AGENTS.md)。本地共有若干未推送提交，**仓库没有配置 git 远程**（用户需要时提供地址）。

**y-point 更新到 `82d2efe`（2026-11-24，迁移 066）**：issue #1、#3、#4 已关闭，#2、#5 仍开放。前端已全部按新接口调整（用户确认“全部调整”）：AI员工 `0bd2940`、连接器 `77450de`、对话审批 `2b010bd`，均**待用户验收**。

- AI员工：见下方 AI员工小节。
- 连接器：见下方连接器小节。
- 对话：审批卡片“停止 / 拒绝 / 允许”（拒绝 = `reject_continue`，不执行、AI 继续；停止 = `stop`）；一次审批含多个调用时逐项勾选（`resolve` + `decisions`，按 `action_id`）；显示脱敏 `preview`。连接器工具的调用名是平台生成的 `user_tool_<id>_…`，界面用连接目录的 `model_name → display_name` 换成显示名称（`useCallLabel`）。“+ → 连接器”新增“调用工具前都确认”（`require_mcp_approval`，本地偏好）。新增故障码文案。未接入 `artifacts/{id}/result-page`（大结果分页读取；这类结果已作为会话文件可预览 / 下载）。
- 未接入：连接“指定用户”共享（`/mcp-connections/{id}/shares`），与 #5 方向（可见范围 + 单位授权）不一致。
- 连接器“无需审批”：已开放（后端支持 `never`；只读工具与已验收幂等契约的写工具无需审批，其余写操作仍需审批，字段 tooltip 说明）。
- 代码审查整改（2026-11-24）：连接目录查询、已关联工具 / 连接器判断、过期判断、勾选切换（`src/utils/set.ts`）、分组选项均已合并为一处；query key 集中定义（`chatKeys.allConversations` / `allAgentDetails`）；“调用工具前都确认”在 `submit.ts` 统一读取；工具升级改为对话框（逐项勾选，显示变化项）；新对话默认模型不可用时改选第一个可用模型；同步按 128 项分批；Header 校验与后端一致（字符、保留字段、大小写重复、与 API Key 同名），保留后端已有的普通 Header（修改时须重填其值）；工具显示名截取 110 字与后端一致；删除 `toolLabel`。

**AI员工**（`src/features/extensions/agents/`，2026-11-20；用户说“继续”，以下为默认决定，待验收确认）

- 接口：Agent 相关接口从 `src/api/chat.ts` 移到 `src/api/agents.ts`（列表、详情、增删改、共享给我的、可用模型）；分页结构 `Page` 移到 `client.ts`。
- 列表：个人 = 我创建的（不含南枢助手），卡片显示技能数 / 连接器数 / 已停用、“仅自己”标签；点击编辑，“…”菜单为开始对话 / 编辑 / 删除。共享资源 = `/agents/shared`（后端现为指定用户授权），点击开始对话，发布者“暂未开放”。原型的“添加 / 已添加”后端没有对应概念（共享即可用），未做。
- 抽屉（创建与编辑共用一张表单，两页一次保存）：基础信息（名称、介绍、岗位职责 = system_prompt、欢迎语、默认模型、启用 仅编辑、可见范围与单位授权“暂未开放”）；能力（技能多选分“我的 / 共享资源”；连接器多选；知识库“暂未开放”）。**用户要求（2026-11-20）**：不要高级设置（运行参数用平台默认值、编辑时保持原值）；不显示“n/16”计数；**工具只按连接器为单位选择**。
- 连接器 = 连接目录（`/mcp-connections/catalog`）中该连接未被阻断的全部已发布工具，保存为 `mcp_connections`（连接 + 工具固定版本），`tool_ids` 置空（旧的直接关联在保存时迁移，电网调度助手、DeepWiki 连接器验证已迁移；电网调度助手因此关联了 browser-mcp 全部 17 个工具）。已关联工具沿用固定版本，新加入的取当前发布版本；有新版本时抽屉顶部提示，“查看并更新”打开对话框，显示每个工具的变化项并可逐个勾选，确认后走 `tool-upgrades`。工具数量不再限制。共享给我的连接归入“共享资源”分组。
- 版本固定：技能每次保存更新到当前版本；工具保持固定版本，只在“更新”时升级。默认模型下拉禁用暂不可用的模型（`selectable` / `notice`），模型管理页状态列显示“暂不可用”及原因。
- 已关联但停用 / 删除的技能或工具：打开抽屉时剔除并在顶部提示“保存后将移除”（后端不允许保存不可用的关联）。
- **共享（用户要求 2026-11-20）**：与技能、连接器一致，用“可见范围（仅自己 / 公开）+ 单位授权”；后端 Agent 只有指定用户授权，不做“共享给指定用户”，两项为占位。已提 [issue #5](https://github.com/ExileLine/y-point/issues/5)（副本 `docs/backend-proposals/agent-visibility.md`）。
- 回归脚本：`/tmp/pw/agents-e2e2.js`（按连接器选择、超限报错、创建与删除）、`/tmp/pw/agents-e2e.js`（旧版三页，含共享 / 停用流程，需按新表单调整后再用）、`/tmp/pw/agents-extra.js`（不可用能力提示、对话页、nashu_test 视角的共享资源）、`/tmp/pw/agents-mobile.js`；接口小工具 `/tmp/pw/yp.sh METHOD PATH [JSON]`。
- 新增验证数据：用户 `nashu_test`（ID 2，密码 `NashuTest123456`，role=user，可用于后续共享验证）；测试用的 Agent 5 已删除。测试中停用又启用了工具 15，并重新保存了 Agent 1、3 以固定最新版本。

**未决 / 用户暂缓的决定**

- 连接器“服务标识”：用户认可“显示名称 + 服务标识（工具标识前缀，创建后不可改）”的主流做法，但决定暂不实现。现状：新建工具不传 `name`，后端生成 `tool_<随机串>`，模型看到的调用名无意义（deepwiki 旧工具仍是 `deepwiki_*`）。曾讨论让后端返回 `serverInfo` 预填、连接增加 `server_name` 字段，均未提。
- issue #1 的补充评论（额外 Headers、连接更新后批量重新绑定工具、删除连接时连带工具、工具目录返回 `mcp_connection_id`）**尚未发出**，等用户决定。
- 技能 issue（7 条，见下）约定在技能验收后提交。

**后端 issue 汇总**（用户无 y-point 推送权限，后端缺口一律提 issue，不提 PR、不 fork；本地副本在 `docs/backend-proposals/`）

| issue                                               | 内容                                                                                                                 | 状态                                                                  |
| --------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| [#1](https://github.com/ExileLine/y-point/issues/1) | MCP 服务连接配置                                                                                                     | 后端 `e03c587` 已实现连接实体，前端已改造（ADR 0003）；剩余项待补评论 |
| [#2](https://github.com/ExileLine/y-point/issues/2) | AG-UI 提交改用会话版本校验、缓存已结束运行投影                                                                       | 待处理；前端临时用已加载历史提交 + 409 重读重试                       |
| [#3](https://github.com/ExileLine/y-point/issues/3) | 写操作 MCP 工具未验收幂等契约即不可调用（开审批也不行）；Agent 工具上限 16                                           | 待处理（用户认定为重要 bug）                                          |
| [#4](https://github.com/ExileLine/y-point/issues/4) | MCP 重构：审批策略决定执行、按连接关联 Agent、Run 内会话复用（#3 根因方案，用户账号提交）                            | 待处理                                                                |
| [#5](https://github.com/ExileLine/y-point/issues/5) | Agent 可见范围（仅自己 / 公开），技能 / Tool / Agent 统一单位授权，共享资源返回发布者                                | 待处理；前端两项为“暂未开放”占位                                      |
| [#6](https://github.com/ExileLine/y-point/issues/6) | MCP 审批应以所有者配置为准（“无需审批”被读写推断与幂等契约覆盖），参照 Octop 支持对话内“始终允许”                    | 待处理；前端悬停说明强制审批原因                                      |
| 技能（未提）                                        | 脚本未试运行允许发布、启停/公开轻量接口、公开技能返回发布者、删除前引用检查、重名冲突返回已有 ID、显示名称、单位授权 | 验收后提，副本将放 `docs/backend-proposals/skills.md`                 |

另：单次模型超时问题已由上游 `cf5b501` 解决（参考 dsh-desktop 空闲看门狗、Octop 600s 读取超时，均无主对话总时长）。

**技能**（`src/features/extensions/skills/`，2026-11-19 与用户逐项确认范围）

- 只对接文件包接口（`/skills/packages*`、`/workspace`、`/draft/*`），旧的纯文本接口不用。后端的修改都是“写入草稿 → 发布”，封装在 `publish.ts`；**面向用户不出现“发布”概念**：用户只有“上传技能 → 是否启用（AI员工可用）→ 可见范围”。
- 列表：个人 / 共享资源（他人公开且启用）。卡片点击打开编辑抽屉；“…”菜单为编辑 / 上传新版本 / 删除。
- 导入：只上传 ZIP，默认启用 + 仅自己。后端拒绝发布（如脚本未试运行）即视为上传失败：删除刚创建的技能，原因显示在文件框下方。重名按后端 409 提示去菜单上传新版本。
- 上传新版本：确认覆盖后替换草稿并发布；失败时原因显示在文件框下方，技能保持原内容（改名会被后端拒绝）。
- 编辑抽屉：显示名称（暂未开放，禁用输入框，默认同技能标识）、技能标识与描述只读（来自技能包）；启用开关；可见范围仅自己 / 公开，公开时显示“单位授权”禁用多选（暂未开放，可留空）。保存一次提交，后端生成一个新版本；保存前若草稿残留上传失败的内容，先恢复为当前版本。
- 本期不做（用户明确）：详情（文件树 / 预览）、版本列表、下载、回退、对比、在线编辑（含描述）、新建空白技能、模板包下载、前端读 ZIP 判重。“从对话创建”、业务域、共享技能发布者为“暂未开放”占位。
- 用户决定保留“·”连接符（曾提出全局禁用，后撤回）。
- 待提 issue（验收后）：脚本未试运行允许发布、启停/公开轻量接口、公开技能返回发布者、删除前引用检查、重名冲突返回已有技能 ID、显示名称字段、单位授权。副本放 `docs/backend-proposals/skills.md`。
- 验证数据：技能 `nashu-test-report`（ID 9）与用户上传的 `power-construction-plan-review`（ID 6）绑定在电网调度助手上。回归脚本 `/tmp/pw/skills-e2e2.js` 会先删除同名测试技能再导入，**跑完技能 ID 会变，需重新绑定电网调度助手的 `skill_ids`**；`skills-rollback.js` 验证上传失败后草稿回滚。测试包在 `/tmp/pw/skills/`（b.zip 为带脚本的失败用例）。

**连接器**（`src/features/extensions/connectors/`，ADR 0003；2026-11-24 按 y-point `82d2efe` 调整）

- 一个连接器 = 一个 MCP 连接（`/api/v1/mcp-connections`）+ 绑定它的工具；列表仍逐个读取自己的 MCP 工具详情后按连接归组（需要读写属性、审批方式等完整字段；AI员工选择与对话能力列表改用连接目录 `/mcp-connections/catalog`）。
- 表单（`ConnectionFields`）：名称、MCP URL、鉴权（无鉴权 / Bearer / API Key + Header 名称；密钥留空保持不变，换鉴权方式须重填）、额外 Headers（新增的作为敏感 Header 保存，值不回显；名称按小写保存；其他客户端保存的普通 Header 也会列出，修改时须重填全部普通 Header 的值）、调用审批（写操作需审批 / 全部需审批 / 无需审批）、启用（仅编辑）、可见范围（公开且带凭据须勾选共享凭据）。
- 添加：保存连接后 `sync-preview`（并行 `discover` 取说明）→ 勾选 → `sync` 批量发布（创建为私有，连接器公开时再逐个设为公开）。未添加工具就关闭则删除该连接。
- 编辑保存（`saveConnector`）：更新连接 → 名称 / 可见范围变化的工具逐个更新 → 其余因连接配置变化而过期的工具经 `sync` 发布新版本。**连接地址、密钥或 Header 变化会使只读确认失效**：这些只读工具不自动处理，保存后提示“需在工具页重新确认”。
- 工具页：读写标签 + 可调用状态（可直接调用 / 需审批 / 不可调用，悬停显示原因）+ 有更新 / 远端已移除；审批方式下拉（跟随连接器 / 每次审批 / 无需审批，写操作固定需审批、下拉禁用）；启用开关；“…”菜单：更新到远端最新定义、确认为只读（填理由）、改为写操作、删除。工具栏“全部更新（n）”发布不需重新确认的过期工具。旧数据中的只读（`effect_source=legacy`）修改前须重新确认。
- 删除（`removeConnector`）：先逐个删工具，全部成功后删连接（后端删连接不删工具）。
- 回归脚本：`/tmp/pw/conn3b.js`（工具页：确认只读、审批方式）、`/tmp/pw/conn3-add.js`（添加：API Key、Header、公开，需本地测试服务）、`/tmp/pw/conn-approval.js`；旧的 `conn2-*.js` 已不适用。测试服务：`/tmp/mcptest/server.py`（FastMCP，127.0.0.1:8765，weather 只读 / create_ticket 写操作），在 `../y-point` 下用 `.venv/bin/python -I /tmp/mcptest/server.py` 启动。

**对话提交（2026-11-19）**：修复“消息历史与服务器公开历史不一致”（提交空窗期重复发送）；提交改为直接使用已加载的历史，409 时重读重试。y-point issue #2（按会话版本校验），后端处理后按 `docs/backlog.md` 删除重试逻辑。y-point 已拉取到 `cf5b501` 并迁移到 060（迁移前备份 `/home/reza/devtools/y_point.db.bak-202611191830`）：单次模型超时可留空（不设平台倒计时，只受供应商请求超时约束），三个 AI员工已清空为留空。其中 `e03c587` 新增 MCP 连接实体（`/api/v1/mcp-connections`）并分离工具显示名称与调用标识，基本回应 issue #1，连接器页已据此改造（见上）。

**UI 规范（本轮新增，已写入 AGENTS.md）**

- 间距统一用 antd 4px 阶梯 token（`--ant-margin-*` / `--ant-padding-*`），全项目已迁移；只保留 1–3px 细节和与固定尺寸绑定的值（已注释）。
- 抽屉内容与底部按钮栏左右同为 24px，底部无分隔线（`antdConfig.tsx` 全局配置）；抽屉内 Tabs 用 `styles.header` 留 24px。
- 不加说明小字，靠控件状态、占位符、校验提示和图标提示表达。
- 公共样式：`shared.module.css`（含 `drawerFooter`、`infoPanel`）、`page.module.css`；通用分页 `src/hooks/usePagination.ts`。

**保留的验证数据**（用户验收后可询问是否删除）

- 连接器：`深度wiki`（连接 ID 1，工具 12/13/15 只读、无审批，读写来源仍为旧数据）、`browser-mcp`（连接 ID 6，`http://127.0.0.1:8000/mcp`，用户本地服务，17 个工具；18/19/22/25/26/32/33 已由所有者确认为只读、每次审批，其余为写操作、审批后可调用）、`测试服务`（连接 ID 9，本地测试服务，API Key + Header `x-tenant`，公开）。
- AI员工“审批测试员”（Agent 10，关联测试服务，用于审批回归 `/tmp/pw/approval2.js`、`/tmp/pw/approval-multi.js`）。
- 技能：`nashu-test-report`（ID 9）、`power-construction-plan-review`（ID 6，用户上传的施工方案审核技能，完整跑一次约 6 分钟）。
- AI员工“电网调度助手”（Agent 1）：技能 [6, 9]，工具 [12, 13, 15, 18, 19, 22, 25, 26, 32, 33]。回归脚本删改技能或工具会换 ID，需同步更新（PUT 带 `expected_version`）。
- AI员工“DeepWiki 连接器验证”（Agent 3，工具 12/13/15）及其对话。
- 对话：“【前端联调测试】只回复：好”（南枢助手）为本轮回归专用；“你有什么技能”里有几条排查时发的测试提问（1+1 等）。

**环境要点**

- 本机代理 fake-ip 会让 MCP 域名解析到 198.18.x.x，被 y-point 拒绝；WSL `/etc/hosts` 中的 `mcp.deepwiki.com` 须指向真实 IP（2026-11-24 旧 IP `44.233.18.135` 已失效，新 IP 如 `34.215.225.22`，可用 `https://dns.google/resolve?name=mcp.deepwiki.com` 查询；需 sudo 修改，WSL 重新生成 hosts 后需重加）。
- WSL 的 gh 通过包装脚本 `~/.local/bin/gh` 实时复用 Windows Git Credential Manager 中的 GitHub 凭据（账号 RezaFeng），真实程序在 `~/.local/lib/gh-cli/gh`。
- 后端接口文档：`http://127.0.0.1:7769/api/v1/openapi.json`（响应 schema 多为空，返回字段以后端代码为准）。
- Playwright 脚本在 `/tmp/pw`（重启丢失）：连接器 `conn2-e2e.js`、`conn2-add.js`、`conn2-call.js`、`conn2-tags.js`；技能 `skills-e2e2.js`、`skills-rollback.js`（测试包 `/tmp/pw/skills/`）；对话 `agui-409.js`（连按两次发送）、`agui-stale.js`（另一页先发一轮）、`agui-known2.js`。新写脚本用新文件名。
- y-point 当前 `cf5b501`，数据库迁移到 060；迁移前备份 `/home/reza/devtools/y_point.db.bak-202611191830`。参考项目：dsh-desktop 在 `/tmp/ref/dsh-desktop`（运行时为 `vendor/dsh-runtime/*.tgz`，解压到 `/tmp/ref-x/dsh` 只读查看）、Octop 在 `/mnt/d/Downloads/devtools/Octop`（harness 源码在 `~/.cache/uv/archive-v0/*/octop_harness`）。
- Bash 偶发不可用是自动模式的安全审核服务故障，可按 Shift+Tab 切换权限模式绕过。

## 一、进度

交付顺序（每完成一项提交 git 并请用户测试）：

| #   | 内容                                                                    | 状态                              |
| --- | ----------------------------------------------------------------------- | --------------------------------- |
| 1   | 脚手架、主题、登录、外壳、响应式导航                                    | ✅ 已验收                         |
| 2   | 模型管理（供应商/模型/一键测试，价格项已去掉）                          | ✅ 已验收                         |
| 3   | 个人对话                                                                | ✅ 已验收                         |
| 4   | 会话文件预览（docx/xlsx/pptx/pdf/md/html/txt/图片；.doc/.ppt 降级下载） | 🔶 待用户验收                     |
| 5   | 连接器（直接使用 MCP 连接，ADR 0003）                                   | 🔶 待用户验收；后端缺口已提 issue |
| 6   | 技能（列表/导入/上传新版本/编辑抽屉/删除）                              | 🔶 待用户验收；验收后提 issue     |
| 7   | AI员工（=y-point Agent，右侧抽屉编辑）                                  | 🔶 待用户验收                     |
| 8   | 工作台/工作台模板/自动任务/知识空间 静态页                              | ⏳                                |

最新提交：见 `git log`。

**插入的代码审查整改**（2026-11-17，用户要求先做）：1 可见问题 ✅、2 token 收敛与去深层覆盖 ✅、3 公共样式与 antd Button ✅、4 改为“对话直接对接 y-point AG-UI” ✅（`28835e1`）+ 用户追加的细节需求（见第〇节，未提交）、4 剩余审查项 ✅、5 组件替换 ✅。整改已完成，接着做交付顺序的第 5 步“连接器”（现以 ADR 0003 为准）。

**y-point 已升级**：2026-11-19 拉取到 `cf5b501`（迁移 060）；此前 2026-11-17 拉取到 `6a66226`（AG-UI 统一入口），已 `uv sync` 并迁移到 057；迁移前数据库备份在 `/home/reza/devtools/y_point.db.bak-202611171601`。

**未决 / 待观察**：

- PDF 预览曾出现“PDF 缺少可读取的数据源”：已确认是用户 IDM 下载扩展拦截所致，非本项目问题。
- 字体：用户确认“仿宋/楷体缺失”是生成文档本身未写字体（pandoc 默认模板），非预览器问题，不做 Word 式回退。
- `.ppt` 资源包与标准资源包冲突，旧版 .ppt 仍为下载。

## 二、运行环境

- **项目位置（2026-11-17 迁移）**：两个仓库都已从 /mnt/d 移到 WSL 原生文件系统：`/home/reza/devtools/nashu-aip`、`/home/reza/devtools/y-point`。原 `/mnt/d/Downloads/devtools/{nashu-aip,y-point}` 现为指向新位置的软链接（Claude 对话已用 `../migrate-nashu-aip.sh` 迁移完成）（仅 WSL 内可用；Windows 侧用 `\\wsl$\Ubuntu\home\reza\devtools\…`），旧数据备份在同级 `*.moved` 目录，确认无误后可删除。**请在新路径下开会话**（Claude 的项目记忆按路径区分，已复制到新路径）。
- 前端：`pnpm dev` → http://127.0.0.1:5180（/api 代理到 127.0.0.1:7769）。不在 /mnt 下时 vite 不再轮询，启动约 0.3s。
- 后端 y-point（`../y-point`，不可改代码）：仍以 `DEBUG=False` 启动 API 与 worker（此前在 /mnt/d 上 SQL 日志 + 慢 IO 导致 SQLite 锁、长回答被回收为 `lease_expired`；迁移后未再验证 DEBUG=True，保持稳妥）。附件存储在 `/home/reza/.y-point-artifacts`（`.env.development.local`）。
  ```bash
  cd ../y-point
  DEBUG=False nohup uv run python local_run.py > /tmp/yp-api.log 2>&1 &
  DEBUG=False nohup uv run python -m app.worker > /tmp/yp-worker.log 2>&1 &
  ```
  注意：`pkill -f` 与带 vite/python 字样的 grep 都会匹配到当前 shell 自身；用 `ps -eo pid,args | grep -E "vite/bin/vite\.js|local_run\.py|app\.worker" | grep -v grep` 取 pid 再 kill。
- 账号：`admin` / `Admin123456!`。库里已有 deepseek 供应商与 DeepSeek-V4.1-Flash 模型，可直接联调。
- 浏览器验证：用户的 huashu-chrome 桥不可用；用 /tmp/pw 下的 Playwright 脚本（`chromium-1254` 可执行文件路径见脚本；/tmp 重启会丢失）。常用：`followup.js`（已有会话追问的流式采样）、`perf.js`（预览耗时分解）、`composer.js`（内联附件）、`tabs2.js`（文件栏标签）。输入框现为 contenteditable，脚本里用 `.ant-sender [contenteditable=true]` 点击后键入。

## 三、流式显示问题（已解决：用户已更新扩展，非本项目缺陷）

**根因**：用户 Chrome 加载的 huashu-chrome 扩展是 **1.3.0**（解压安装自 `D:\Downloads\devtools\huashu-chrome\extension`）。其 `net-hook.js` 在页面 MAIN world 改写 `window.fetch`，并对响应执行 `await res.clone().text()`，导致 SSE 的 `fetch()` 直到流结束才返回，界面一直停在“正在思考”，结束后一次性出现。旧版还以 `<all_urls>` + `persistAcrossSessions:true` 注册，用过一次 network 工具后对所有页面生效。

- 证据：Playwright 注入 1.3.0 的 `net-hook.js` 后完全复现；注入 1.3.1 版（npx 缓存）或不注入则正常逐字流式。
- 处理：把扩展更新到 1.3.1（npx 缓存 `~/.npm/_npx/*/node_modules/huashu-chrome/extension`）后在 chrome://extensions 重新加载，并重启 Chrome；或在本站禁用该扩展。
- 本项目随之改进：事件流异常不再静默吞掉（`console.error`）。（原调试开关已随 AG-UI 迁移删除。）

**同时完成的 UX**：思考阶段自动展开“思考过程”并跟随滚动（用户上滚则暂停），思考结束折叠为“已思考 N 秒”（仅实时观察到的轮次有时长）；摘要文案按阶段：思考中 → 正在回答 / 正在调用 X → 已完成。

复现脚本：`/tmp/pw/followup.js`（`HOOK=<net-hook.js 路径>` 注入扩展钩子，`RM=1` 模拟减少动效，`DBG=1` 输出调试日志）、`/tmp/pw/phases.js`（阶段文案与思考面板采样）。

## 四、文件预览要点

- 预览引擎：`@file-viewer/react` + `preset-office` + `preset-lite`（Apache-2.0），在 `FilePreview.tsx` 中显式注册；**不要用 `@file-viewer/vite-plugin`**：其预设自动发现会反复 realpath，在 /mnt 盘上 dev server 卡死（迁移后未复测，保持显式注册）。
- 运行时资源：`pnpm assets:viewer`（postinstall 自动执行）安装到 `public/file-viewer/`（已 gitignore）；`.ppt` 资源包与标准资源包互相冲突，未安装。
- 文件栏 = `Workspace.tsx` 多标签（文件树 + 预览），悬浮控件在 `FilePreview.tsx`。
- 字体：Windows Chrome 能解析“仿宋/楷体”等中文字体名；与 Word 的差异来自宋体等无粗体字形时浏览器不做明显伪粗体，以及 docx 中异常窄单元格的换行。
- 测试：会话“文件预览测试”含 6 个样例；pptx/csv/html 上传被 y-point 拒绝，用 Playwright 路由模拟（/tmp/pw/preview.js `MOCK=1`）。
- 性能：若在 /mnt 下运行，dev 轮询必须排除 `dist`、`public/file-viewer`（vite.config 已配置；否则 vite 空闲占 CPU 55%，静态资源约 1MB/s）。迁移后 dev 首次预览 docx≈0.8s、xlsx≈0.4s、pdf≈0.9s。生产构建首次预览 docx≈0.8s、xlsx≈0.35s、pdf≈1.2s（无内嵌字体的 PDF 需下载 CJK 回退字体）。
- 输入框附件：Sender 插槽模式，附件为内联 custom 插槽（`Composer.tsx` 的 `FileToken`），退格删除。

## 五、对话页已实现要点（便于接手）

- 普通对话挂在每人私有智能体“南枢助手”下（ADR 0001），会话列表汇总所有智能体。
- 事件链路（2026-11-17 起直接对接 y-point AG-UI）：`submit.ts` 以完整公开历史 + 会话版本提交 → POST 返回的 SSE 帧（id=`业务运行ID:游标`）→ `reply.ts` 的 `applyFrame` 合并 → `liveRuns.ts` 全局 store（按帧发布）→ 正在输出的气泡 `TurnReply` 订阅；`useLiveRun` 只提供提交/审批/停止与“打开页面时续跟”；页面刷新或断线时用 `runApi.observe` 从游标续传；审批为 `RUN_FINISHED(interrupt)` + resume。历史由 `buildTurns` 按用户消息切分轮次、按 run_id 合并补充信息。终态后以历史为准。
- 过程展示 `RunProcess.tsx`（ThoughtChain，4px 栅格、单图标、类型名作 tooltip）；`Markdown.tsx`（XMarkdown 打字机、CodeHighlighter 完整 Prism、`MermaidBlock` 全局串行渲染 + 缓存）。
- 模型选择器 `ModelPicker.tsx`：模型按供应商分组；推理等级 自动/关闭/低/中/高，强度为本地偏好，选强度即 thinking_mode=enabled（改的是智能体配置）。
- 文件栏默认收起；文件卡片悬停预览/下载；文件树右键预览/下载；预览器待第 4 步接入（当前仅定位选中）。
- 动效：不要再加全局 `prefers-reduced-motion` 覆盖（用户系统开启了减少动效，曾导致闪烁/静止）。

## 六、用户偏好（务必遵守）

- 原型有而后端无的元素：默认做静态占位，整块功能缺失时先询问。
- 接口存在但参数对不上：先与用户确认再改。
- 每完成一个功能提交 git（中文 conventional commit，带 Co-Authored-By）。
- UI 必须达到“获奖级”标准，交付前按排版/留白/层级/色彩/动效/微交互/响应式/原创性自查截图；参考 Octop dashboard 与 Ant Design X，优先成熟组件。（代码审查整改期间用户说明：每步改完告诉他改了哪里由他自查，不需要截图自查。）
- 遇到根本性问题要从根上解决，并参考成熟开源项目（用户点名 dsh-desktop、Octop）的做法，不要打补丁。
- 代码洁癖：无冗余、无 `!important`、无 eslint-disable，可读性优先。
