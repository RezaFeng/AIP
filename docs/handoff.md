# 交接记录（2026-11-17 晚更新）

南枢前端（`nashu-aip`）对接 y-point 后端。决策与术语见 `GLOSSARY.md`、`docs/adr/`、`docs/backlog.md`。

## 〇、上一轮改动已验证并提交（2026-11-17 晚）

下列改动已经过 prettier / typecheck / lint / build 与 Playwright 实测，已提交。实测脚本：`/tmp/pw/verify.js`（综合）、`switch.js`（切换再切回）、`finish.js`（React DevTools 钩子按秒统计组件渲染与长任务）、`edit.js`（编辑重发）。

验证中发现并修复：
- **运行计时归零**：切回对话时“正在回答 · N 秒”从 0 重新计时 → `Reply.startedAt` 取 `RUN_STARTED` 时间戳，计时从运行开始算起（刷新回放也正确）。
- **历史刷新导致全部回答重新解析 Markdown**（发送/结束时 130～330ms 长任务）→ `useTurns` 用 React Query `select: buildTurns`，结构共享保持未变化轮次的引用。
- **列表每次重渲染连带所有气泡的操作栏/头部/锚点**（每个气泡多个 Tooltip + Typography 省略测量）→ `TurnReply`、`AnswerHeader`、`QuestionActions`、`AnswerActions`、`TurnNav` 用 `memo`；`running` 移出 context（`resend`/`editQuestion` 点击时用 `liveRunOf` 判断并提示等待）。开发构建下长任务降到约 50～130ms。
- **锚点高亮**：改为视口顶部下方 96px 处判定，点击跳转后高亮的就是该轮。
- 实测确认：切换对话再切回立即显示已输出内容并继续；会话列表加载圈；编辑重发与运行中提示；收起会话列表；时间与用量。

已对照 dsh-desktop（anywhere-labs/dsh-desktop 打包的上游 DeepSeek 前端包）与 Octop（`/mnt/d/Downloads/devtools/Octop-onemind/dashboard`）：订阅粒度、增量 Markdown、结束后保持引用、后台续读与两者一致。按用户决定借鉴了两项（已提交）：逐字增量每 50ms 发布一次，状态变化下一帧发布（`liveRuns.ts`、`reply.ts` 的 `isDelta`）；未闭合的代码块输出中不着色（`Markdown.tsx`）。长会话分页等后端支持后再做，见 `docs/backlog.md`“对话性能”。

**本批改动内容（已提交）**：


1. **消息时间、用量与操作**（用户已在浏览器看过早期版本）
   - 提问气泡下方：发送时间 + 复制 + “编辑后重新发送”（Bubble `editable`，确认文字为“发送 / 取消”，确认后以编辑文字 + 原附件发起新一轮；运行中提示等待）。
   - AI 回复：过程摘要行“已完成 · 用时 N 秒”（无过程步骤时也显示一行，旧数据无耗时则不显示）；操作栏加“用量 27K tok”和结束时间。
   - 时间格式 `format.ts`：当天只显示时分，非当天加月日，非当年加年。AI 名字后的时间已移除。
   - 数据：`MessageDetail.metrics`（elapsed_ms / total_tokens），结束时间取同一 run_id 下非用户消息补充信息的 `create_time`；实时用量来自 `CUSTOM y-point.run.metrics`。
2. **会话列表收起**：侧栏“对话”菜单项（当前页时）右侧 ⇄ 按钮收起/展开会话列表（`uiStore.conversationsHidden`，`NavItem.hasConversations`）；收起后对话头部显示展开按钮（复用 `openConversations`）；去掉了 Splitter 的 collapsible 隐藏箭头。
3. **提问轨迹锚点** `TurnNav.tsx`：文件栏关闭且宽屏时，对话区右侧每轮一条短线；悬停 Popover 显示提问 + 回答摘要（`classNames.container` 加了细边框 + `--ant-box-shadow-tertiary`，用户要求“淡一点”）；点击用 `Bubble.List` 的 `scrollTo({ key })` 跳转；停在底部时高亮最新一轮，否则按视口上 1/3 处计算；对话区宽度 < 880px（容器查询）不显示。
4. **会话列表进行中图标**：运行中的会话图标换成旋转加载圈，等待审批时为黄色 ShieldAlert（`ConversationList.tsx` 的 `ConversationIcon`）。
5. **性能根治（用户反馈：写 3000 字时页面卡、切换对话再切回看不到已输出内容）**：
   - 运行跟随移到全局 store `liveRuns.ts`（zustand，按会话 ID）：切换对话后后台继续读到结束，切回直接显示；会话列表据此显示加载圈。
   - **按帧合并**：`put` 先写入 `pending`，`requestAnimationFrame` 每帧最多发布一次；`liveRunOf` 会先读 pending。
   - **细粒度订阅**：`ChatSession` 只订阅 `useRunning`；`MessageList` 只订阅进行中的 runId 与是否在等待首个内容；AI 气泡内容是稳定的历史 `turn`，实时回复由 `TurnReply` 用 `useLiveReply(sessionId, runId)` 自行订阅 → 每个 token 只重渲染正在输出的那条回答。
   - 历史轮次 `useMemo(buildTurns)`；`ReplyContent` 用 `memo`；`ChatActions` 用 `useMemo`，`useLiveRun` 的 send/decide/cancel 用 `useCallback` 且从 store 读最新状态；`Workspace.openPreview` 用 `useCallback`（并删掉了审查发现的无效判断行）。
   - 打字机只对“从空白开始观看”的回答启用（`ReplyContent` 挂载时回答为空才开启，`Markdown` 的 `typewriter` 属性），切回/刷新时已有内容直接显示。
   - 用户要求参考 **dsh-desktop 与 Octop** 开源项目的做法核对此方案；上一会话未找到本地源码且网络工具不可用，需向用户要路径或仓库地址后对照。


**第 4 步剩余审查项已完成**（2026-11-17 夜）：写操作统一为 `src/hooks/useAction.ts`（基于 useMutation，表格与会话菜单使用；三个抽屉直接用 useMutation 取代手写 saving）；测试状态统一为 `model-admin/TestStatus.tsx`；Composer 发送后用 `sender.clear()`；`useAgentCapabilities` 与 `useAgentDetail` 共用智能体查询（`agentQuery`，缓存 5 分钟），技能、连接器列表独立缓存；Blob 保存统一为 `download.ts` 的 `saveBlob`。实测中顺带修复：发送不再等待历史刷新（输入框约 0.8s 清空），发送后同时刷新会话列表（避免列表中的会话版本过期导致重命名 409）。

**第 5 步组件替换已完成**（2026-11-17 夜）：消息文件卡片内部用 FileCard 显示图标、文件名与说明（语义化 styles 去掉自带灰底与宽度，统一 `type="file"`），卡片外观、整卡点击与右侧悬停操作由外层负责（用户否决了 FileCard 遮罩式操作）；RunProcess 的进行中/失败/中断改用 ThoughtChain `status`（成功保留类型图标，图标位统一 24px）；Mermaid 语法错误提示改用 Alert banner；模型管理空状态改用 Empty；停用确认与移动端卡片字段改用 Descriptions；外壳改用 Layout + Layout.Sider（主题 token `Layout.bodyBg` / `lightSiderBg`），SideNav 只负责内容。

**之后**：代码审查整改全部完成，回到交付顺序第 5 步“连接器”（先读 ADR 0002）。

## 一、进度

交付顺序（每完成一项提交 git 并请用户测试）：

| # | 内容 | 状态 |
|---|---|---|
| 1 | 脚手架、主题、登录、外壳、响应式导航 | ✅ 已验收 |
| 2 | 模型管理（供应商/模型/一键测试，价格项已去掉） | ✅ 已验收 |
| 3 | 个人对话 | ✅ 已验收 |
| 4 | 会话文件预览（docx/xlsx/pptx/pdf/md/html/txt/图片；.doc/.ppt 降级下载） | 🔶 待用户验收 |
| 5 | 连接器（按 mcp_url 聚合 Tool，ADR 0002） | ⏳ |
| 6 | 技能（列表/导入/详情/启停/公开/删除） | ⏳ |
| 7 | AI员工（=y-point Agent，右侧抽屉编辑） | ⏳ |
| 8 | 工作台/工作台模板/自动任务/知识空间 静态页 | ⏳ |

最新提交：见 `git log`。

**插入的代码审查整改**（2026-11-17，用户要求先做）：1 可见问题 ✅、2 token 收敛与去深层覆盖 ✅、3 公共样式与 antd Button ✅、4 改为“对话直接对接 y-point AG-UI” ✅（`28835e1`）+ 用户追加的细节需求（见第〇节，未提交）、4 剩余审查项 ✅、5 组件替换 ✅。整改已完成，接着做交付顺序的第 5 步“连接器”（先读 ADR 0002）。

**y-point 已升级**：2026-11-17 拉取到 `6a66226`（AG-UI 统一入口），已 `uv sync` 并迁移到 057；迁移前数据库备份在 `/home/reza/devtools/y_point.db.bak-202611171601`。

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
