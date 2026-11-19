# 交接记录（2026-11-19 更新）

南枢前端（`nashu-aip`）对接 y-point 后端。决策与术语见 `GLOSSARY.md`、`docs/adr/`、`docs/backlog.md`。

## 〇、当前状态（2026-11-19）

交付顺序第 5 步“连接器”、第 6 步“技能”已完成，**等待用户验收**；技能验收后向 y-point 提技能 issue，然后做第 7 步“AI员工”。开发规则与必读文档见根目录 [AGENTS.md](../AGENTS.md)。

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

**连接器**（`src/features/extensions/connectors/`，2026-11-19 改造为直接使用 y-point MCP 连接，ADR 0003）

- 一个连接器 = 一个 MCP 连接（`/api/v1/mcp-connections`）+ 绑定它的工具（`mcp_connection_id`）；列表逐个读取自己的 MCP 工具详情后按连接归组。deepwiki 旧工具已迁移到连接“DeepWiki”（连接 ID 1，工具 ID 12/13/15 不变）。
- 列表：卡片点击即编辑，“…”菜单为编辑 / 删除；停用时卡片标“已停用”。
- 表单（`ConnectionFields`，添加与编辑共用）：名称（必填、可改）、MCP URL（HTTP/HTTPS，内网可用）、鉴权（无鉴权 / Bearer，Token 留空保持不变）、额外 Headers（暂未开放）、启用（仅编辑）、可见范围（停用时不可改；公开且带凭据需勾选共享凭据）。stdio、API Key、serverName 已删除。
- 添加：点“发现工具”先保存连接再发现；勾选后创建工具（显示名称“连接器名称 · 远端工具名”）；未添加工具就关闭则删除该连接。
- 编辑保存（`saveConnector`）：更新连接后逐个重新保存工具（绑定新版本、写入名称与可见范围），失败汇总报错；停用时只更新连接。工具页：每个工具只显示“只读 / 写操作”标签，可审批、启停、删除，“刷新”用已保存的凭据发现，停用时整页禁用并提示。
- 删除（`removeConnector`）：先逐个删工具，全部成功后删连接。
- 未声明读写属性的 MCP 工具按外部写处理，后端在验收幂等契约前拒绝执行（y-point issue #3）。按用户要求界面不显示“暂不可调用”，也不提供“确认为只读”入口；browser-mcp 的 7 个只读工具已通过接口确认为只读。
- 回归脚本：`/tmp/pw/conn2-e2e.js`（编辑、改名、停用、添加取消）、`/tmp/pw/conn2-add.js`（添加与删除）、`/tmp/pw/conn2-call.js`（AI员工调用）。

**对话提交（2026-11-19）**：修复“消息历史与服务器公开历史不一致”（提交空窗期重复发送）；提交改为直接使用已加载的历史，409 时重读重试。y-point issue #2（按会话版本校验），后端处理后按 `docs/backlog.md` 删除重试逻辑。y-point 已拉取到 `cf5b501` 并迁移到 060（迁移前备份 `/home/reza/devtools/y_point.db.bak-202611191830`）：单次模型超时可留空（不设平台倒计时，只受供应商请求超时约束），三个 AI员工已清空为留空。其中 `e03c587` 新增 MCP 连接实体（`/api/v1/mcp-connections`）并分离工具显示名称与调用标识，基本回应 issue #1，连接器页已据此改造（见上）。

**UI 规范（本轮新增，已写入 AGENTS.md）**

- 间距统一用 antd 4px 阶梯 token（`--ant-margin-*` / `--ant-padding-*`），全项目已迁移；只保留 1–3px 细节和与固定尺寸绑定的值（已注释）。
- 抽屉内容与底部按钮栏左右同为 24px，底部无分隔线（`antdConfig.tsx` 全局配置）；抽屉内 Tabs 用 `styles.header` 留 24px。
- 不加说明小字，靠控件状态、占位符、校验提示和图标提示表达。
- 公共样式：`shared.module.css`（含 `drawerFooter`、`infoPanel`）、`page.module.css`；通用分页 `src/hooks/usePagination.ts`。

**后端缺口**：已向 y-point 提 issue：https://github.com/ExileLine/y-point/issues/1（含 OpenAPI 核对评论）；本地副本 `docs/backend-proposals/mcp-server-config.md`。用户无 y-point 推送权限，后端缺口一律提 issue，不提 PR、不 fork。

**保留的验证数据**（用户验收后可询问是否删除）

- 连接器 `deepwiki`（`https://mcp.deepwiki.com/mcp`，工具 ID 12/13/15，均为只读、无审批、仅自己）。
- 验证用 AI员工“DeepWiki 连接器验证”（Agent ID 3，关联工具 12/13/15）及一条对话；已实测 AI 调用 `deepwiki_read_wiki_structure` 成功。测试中删改工具会换 ID，需同步更新该 Agent 的 `tool_ids`（PUT 需带 `expected_version`）。
- “流式测试”对话里可能多了一轮误跑旧脚本发出的“一句话：秋天是什么颜色？”。

**环境要点**

- 本机代理 fake-ip 会让 MCP 域名解析到 198.18.x.x，被 y-point 拒绝；WSL `/etc/hosts` 已加 `44.233.18.135 mcp.deepwiki.com`（WSL 重新生成 hosts 后需重加）。
- WSL 的 gh 通过包装脚本 `~/.local/bin/gh` 实时复用 Windows Git Credential Manager 中的 GitHub 凭据（账号 RezaFeng），真实程序在 `~/.local/lib/gh-cli/gh`。
- 后端接口文档：`http://127.0.0.1:7769/api/v1/openapi.json`（响应 schema 多为空，返回字段以后端代码为准）。
- Playwright 脚本在 `/tmp/pw`：连接器回归 `conn-edit.js`、分页 `conn-page.js`、全站间距截图 `spacing-shots.js`。新写脚本用新文件名，避免 Write 失败后误跑同名旧脚本。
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
| 6   | 技能（列表/导入/上传新版本/启停/公开/删除）                             | 🔶 待用户验收；验收后提 issue     |
| 7   | AI员工（=y-point Agent，右侧抽屉编辑）                                  | ⏳                                |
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
  DEBUG=False nohup uv run python -m app.cli.run_worker > /tmp/yp-worker.log 2>&1 &
  ```
  注意：`pkill -f` 与带 vite/python 字样的 grep 都会匹配到当前 shell 自身；用 `ps -eo pid,args | grep -E "vite/bin/vite\.js|local_run\.py|run_worker" | grep -v grep` 取 pid 再 kill。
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
