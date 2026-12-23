# Y-Point 对话稳定性整改与验收清单

适用基线为 `refactor/runtime-kernel` 的 `88e60676`，核验日期为 2026-12-21，Alembic 代码头为 `024`。后续版本复用时记录实际提交、数据库版本与运行配置。设计依据见 [Codex 重构建议第十五章](codex重构建议.md#十五如何判断这次架构整理是否真正成功) 和 [阶段计划](runtime-plan-0.md)。

**当前判定为待整改。** 首先处理写操作结果不明、工具卡死和历史串轮。普通对话、工具与文件、故障恢复分别验收。优先级和下文抽样次数是本轮建议，实际发布范围由产品和工程负责人确认。

| 顺序 | 要回答的问题 | 交付证据 |
| --- | --- | --- |
| 第一批 P0 | 能否正常聊天、停止、续聊、调用工具和交付文件 | 真实南枢会话记录、SSE 游标、Run 终态和文件摘要 |
| 第二批 P0 | 超时、断电、撤权后，是否会误写、重复写或卡死 | 双 Worker 故障演练、外部计数器、审批和操作账本 |
| 第三批 P1 | 多代理、共享资源和后台任务能否持续正确运行 | 预算守恒、存储恢复、跨租户隔离、调度和维护数据 |
| 第四批 P2 | 维护人员能否稳定回归、定位和回退 | 测试报告、契约差异、升级与回退记录 |

方框留给候选版本验收。复现通过后记录版本、证据、复核人再勾选。失败、环境跳过、未覆盖和范围外分别登记。已修缺陷保留为回归项。文末附[命令](#验证命令)和[签收表](#发布与签收)。

## 当前证据与待决事项

| 已核验内容 | 结果与范围 |
| --- | --- |
| 工具结算、释放 | `5d4947d9` 修复 PostgreSQL 双参数 `max`，隔离 PostgreSQL 16 工具回合已通过。复验 A05、B03 |
| 未知工具、取消后追问 | `cf3a8462` 和 `92312f9f` 已通过受控模型回归。复验 A03、A06 |
| PDF 输入 | `88e60676` 对拒收二进制 PDF 的 Chat 模型改发提取提示。是否真正读到正文由 A08 验收 |
| 静态检查 | CI 范围 Ruff、`ty check app` 通过。全仓 `ty check` 报 384 项诊断，测试 383 项、迁移 011 一项 |
| 快速测试 | 729 项通过，2 项 PostgreSQL 记忆测试因缺少临时库配置跳过，128 项由标记筛除。耗时约 6 分 42 秒 |
| 记忆测试补验 | 在独立临时 PostgreSQL 16 库复跑两项，1 项通过、1 项在模拟缺少扩展时失败，见 E06 |
| 现有 E2E | 2 项通过，使用脚本模型，覆盖调度、委派、分叉、审批和 AG-UI。南枢浏览器与真实供应商待验 |
| 选定故障慢测 | 运行下文七项，7 项失败。只统计所选样本，完整慢测待跑 |

### 七项失败的处置顺序

| 数量 | 复现入口 | 实际观察 | 关闭条件 |
| --- | --- | --- | --- |
| 2 | [工具超时与接管](../tests/tools/test_tool_authorization_and_recovery_guards.py) | 用例断言完成，实际失败。旧任务中也出现过未确认写入阻止终态提交 | B02–B04。明确核对结局，断言外部执行次数、恢复状态、最终消息 |
| 1 | [四个终态故障点](../tests/runtime/test_unified_finalization_and_guards.py) | 用例导入已移除的 `unregister_run_completion_hook` 时中断，业务断言未执行 | B06。恢复测试注入与清理，四处均实际触发并比较结果 |
| 2 | [预算与转交](../tests/harness/test_context_and_budget_invariants.py) | 一项读取到空的按动作明细，另一项转交后旧根仍预留 1。第一个断言涉及 024 精简后的表达方式 | C02、C03。用数据库总量、动作归属与执行次数验证守恒 |
| 2 | [隔离工作区补偿](../tests/sandbox/test_deliverables_and_sandbox_constraints.py) | 用例要求事件记录旧的合并状态，在检查字段时已失败。当前补偿函数固定返回空列表 | C04。按交付契约验证父目录实际字节、可重建性和失败可见性 |

实施前明确以下产品取舍，并在对应条目附决议。已有设计或公开行为确定的部分可先做回归。

- [ ] D01 对未确认写入，建议采用[阶段 2 的三种核对结局](runtime-plan-2.md)。确定谁可核对、何时允许继续、未解决时向用户展示什么。普通批准只证明允许执行。
- [ ] D02 确认隔离子任务交付承诺。当前文档包含正式 Artifact 和父工作区路径。若保留路径承诺，按 C04 修复。若产品仅保证 Artifact，需同步调整调用方、提示、测试和文档。
- [ ] D03 对照现有路由、南枢和 [会话说明](runs-and-sessions.md)，确认等待委派时新输入采用 FIFO 还是后台化，确认引导编辑、撤回和立即发送的支持范围。将终态事件、流断开和重连语义写入同一份契约。

## 第一批 P0　从南枢复验对话

使用独立验收租户和已授权测试账号。记录前后端版本、实际连接的 API 地址、模型与供应商、沙箱后端、数据库版本和 Worker 数量。使用可核对答案的文件、受控外部工具和独立存储前缀。真实模型负责验证使用体验，脚本模型固定时序与故障点。按实际启用的 Chat、Responses 和文件能力分别留样。

建议每个正常路径连续执行 3 次。任一次出现静默卡死、重复写、跨会话内容泄漏、成功但无正式回复或承诺交付物缺失，即登记失败并保留对应 Run。异常路径以明确错误、可恢复状态和副作用证据作为判据。

### 首轮、续聊和实时显示

- [ ] A01 新建会话，发送“只回复 蓝桥-37”，刷新并重新登录。消息页恰有一条提问、一条正式回答，回答与流结束后的正文相同，Run 为 `completed`。重复提交同一幂等键和同一载荷，Run ID 相同，历史与计费各一次。复用同键变更正文应明确冲突。
- [ ] A02 同会话再发“数字加 5”和“复述最初代号”，预期 42 和蓝桥-37。关闭页面后继续提问。新建独立会话、关闭记忆注入，核对出站上下文没有上一会话的代号。长历史压缩后仍保留当前指令与未闭合工具对。
- [ ] A03 分别在排队、生成中、工具执行中停止，再发送“继续”。取消进入终态，停止后的迟到结果不重启旧轮，原问题与已公开内容可追溯，已发工具按账本处理。重复停止只生成一次闭合快照。
- [ ] A04 生成长回答，在首帧前、正文中、末帧后断开并用原游标重连，再刷新。逐 Run 核对父子事件顺序和去重结果，最终正文与历史一致，终态只呈现一次。Redis 缓冲过期后通过持久化事件或历史恢复，空闲连接撤权后停止投递。

入口见 [会话协议](../app/services/sessions/protocol.py)、[流式回放](../app/services/runtime/streaming/sse.py)、[取消和续聊](../tests/harness/test_resilience.py)、[重连与丢通知](../tests/runtime/test_post_commit_signals_and_sse_replay.py)。

### 工具、附件和交付

- [ ] A05 用 Python 计算 17 × 23，生成两行 CSV，再读取并汇报 391。检查真实工具回执、往返模型消息、正式回答和下载内容，成功结算一次，未发出动作释放预留。主动让一次工具返回可确认失败，下一轮仍能发言。
- [ ] A06 脚本模型先请求不存在的工具，再调用有效工具。前者获得可纠正反馈且没有悬挂的预备操作，后者只执行一次。追加参数错误、混合批次、别名和延迟加载场景，核对每个调用与回执配对。
- [ ] A07 同一写操作分别选同意、拒绝后继续、停止、过期。再模拟重复点击和审批过程中修改参数。核实只有授权且批准的原动作可执行一次，其余外部计数为零，回复区分已执行与未执行。
- [ ] A08 上传带唯一校验词的文字 PDF、扫描 PDF、DOCX、XLSX、PNG。逐份问校验词、表格合计或图中数字，核对实际来源。对拒收 PDF 的模型检查出站请求不带 PDF 二进制，能用工具时取出正文，无法提取时明确说明。带旧 PDF 历史再追问一次。
- [ ] A09 让模型生成并交付文件，验证下载、Range、文件大小和 SHA-256。刷新、跨轮追问和重启计算实例后再次读取。显式发布与自动发布重入时同一动作只产生一份正式成果，取消前已正式发布的文件仍可按授权访问。
- [ ] A10 运行中追加引导、编辑排队输入、同时提交两轮，按 D03 核验顺序与每条输入消费次数。随后回退中间轮和第一轮，从有效检查点分叉。历史、任务列表和模型输入同步回拨，工作区与已发布文件按产品策略保留。
- [ ] A11 使用真实供应商验证首包超时、流中断、空回复、限流和凭据失效。界面能退出等待并显示可采取的动作。核对重试次数与用量，已输出的正文可追溯，重新选择模型后可继续对话。

入口见 [工具调度](../app/services/tools/invocation.py)、[模型网关](../app/services/providers/gateway.py)、[文件发布](../app/services/artifacts/store.py)、[回退测试](../tests/sessions/test_session_rewind.py)。南枢侧核对 `src/api/chat.ts`、`src/features/agent-runtime/submit.ts` 与 `ApprovalCard.tsx`。提交响应的 `X-Y-Point-Run-ID`、`X-Y-Point-After`，续流的 `after`、`include_children` 以及中断决议载荷均需保留样本。

## 第二批 P0　运行恢复与写操作

在隔离 PostgreSQL 16、Redis、对象存储和两个 Worker 上演练。仅对测试实例注入故障。外部写工具使用能按操作身份独立统计接收次数、提交次数和回执的替身。每次只切断一个边界，同时保存 Run、检查点和外部事实。

- [ ] B01 **运行归属和停滞。** 在 Worker A 领走任务后分别模拟进程失联、进程仍有心跳但执行协程退出、合法长耗时工具。按实际心跳、超时和巡检配置记录预期截止时间。前两种可在期限内接管、进入明确等待或带原因终止，活跃长调用保持续租。接管后 A 的步骤、工具派发、用量与终态写入全部被拒绝。单次 `active_runs=0` 只作为排查线索。见 [执行权](../app/services/runtime/attempts.py)、[Worker 监控](../app/services/worker/monitor.py)。
- [ ] B02 **工具计划与恢复。** [驱动](../app/services/harness/driver.py) 生成 `planned_calls`，[步骤提交](../app/services/runtime/steps.py) 构造游标时遗漏 `pending_tool_calls`，[恢复](../app/services/runtime/recovery.py) 又会读取该字段。确定唯一操作来源和游标引用，原子提交步骤、操作、用量与输入确认。用真实生成的检查点重启，核对同批已完成、未派发、待审批、结果不明的调用顺序和身份。覆盖缺失账本的历史快照，无法证明安全的写入禁止自动重发。
- [ ] B03 **结果未知的退出路径。** 接通 [操作核对](../app/services/tools/invocation.py)、[中断处理](../app/services/runtime/interrupts.py) 与 [终态提交](../app/services/runtime/finalization.py)。目前已有核对函数和枚举，内置处理器缺少对应入口。按 D01 验证 `confirm_succeeded` 复用回执、`confirm_not_executed` 记录未执行、`close_unresolved` 保留未解决事实。重复或相反决议、越权、迟到回执、取消竞争均可追溯，预算只结算一次。新动作需单独授权。同步核验南枢决议卡和老客户端遇到未知类型时的表现。
- [ ] B04 **历史遗留任务。** 统计超时仍运行、等待无有效依赖、终态仍有在途动作、未核对写入、孤立预留五类记录。按租户、Run、操作和外部回执逐笔核实。区分可恢复、需人工核对、已确认结束，保留处理前后计数与负责人。对已失败的旧轮次单独解释结果，未经核对的操作禁止批量重放或改为成功。
- [ ] B05 **对话历史权威来源。** [会话提交指针](../app/services/sessions/service.py) 已存在，普通新轮仍按线程最新快照取历史。区分新轮、同轮接管、审批恢复与分叉种子。制造比已提交指针更新的中间快照，下一轮只能读已提交历史，同轮只能从合法运行指针恢复。验证回退、旧格式、空指针、错误线程、游标未知版本与坏计数字段。
- [ ] B06 **唯一终态。** 使用 [终态故障测试](../tests/runtime/test_unified_finalization_and_guards.py) 比较正常完成与恢复完成。检查正式消息、已解决动作、交付清单、指针、用量和可见终态。取消获胜时没有新增成功消息或自动发布的正式成果。事务回滚后没有对外成功通知。
- [ ] B07 **撤权与委派。** 在装配后、等待审批时、恢复前分别撤销成员、Agent、项目、空间或 MCP 授权，轮换个人凭据。外部执行次数为零。变更参数、资源、工具版本或执行主体后旧批准失效。用不同发起人、配置人、凭据持有人和子代理发布人验证审计归属、只读继承及能力交集。见 [权限事实](../app/services/auth/authorization.py)、[审批绑定](../tests/tools/test_action_bound_approval.py)。
- [ ] B08 **存储与隔离底线。** 两租户使用同名文件和相同业务键，交叉访问消息、SSE、MCP、文件下载、索引与沙箱挂载均应拒绝。复用计算实例时重新验证只读、网络和资源限制，后端能力不足时拒绝运行。删除计算实例后从已提交版本恢复，校验摘要，恢复失败时保护原版本。见 [挂载](../app/services/sandbox/mounts.py)、[实例生命周期](../app/services/sandbox/lifecycle.py)。

### 故障注入矩阵

| 切断位置 | 恢复后必须看到 | 核验依据 |
| --- | --- | --- |
| 认领后、首个模型请求前 | 只有新世代能提交，原输入只出现一次 | Worker 心跳、租约世代、首步引用 |
| 工具计划提交后、派发前 | 复用计划身份，已批准动作再次校验资源 | 操作主键、参数摘要、批准证据 |
| 远端已接收、回执未落库 | 不可逆操作保持待核对，同名同参换调用 ID 也被拦截 | 外部提交次数为 1，账本有对应状态 |
| 工具回执已落库、下一步未提交 | 直接消费原回执，一次且按原顺序交付给模型 | 操作结果、模型输入、预算变化 |
| 审批待决或刚决议 | 保持等待或消费原决议一次，禁止绕开撤权 | 中断 ID、决议版本、外部计数 |
| 候选回答生成后、文件暂存后 | 完成检查与交付可恢复，失败有明确原因 | 最终指针、正式消息、对象摘要 |
| 终态事务提交后、广播前 | 刷新和重连恢复同一终态，通知丢失不丢结果 | 事件序列、消息页、文件列表 |
| 取消后迟到的子任务或外部唤醒 | 旧世代被忽略，新输入仍可执行 | 会话、Run、Inbox 的取消世代 |

## 第三批 P1　协作、资源与后台维护

- [ ] C01 **监督树。** 单 Worker 槽位运行同步委派、后台委派、Map、DAG、Await 和转交。等待中的父任务释放槽位，最后两个孩子同时结束只唤醒一次，重复通知不扩大并发窗口。等待成环被拒绝，取消子树不波及兄弟任务。见 [监督关系](../app/services/runtime/supervision.py) 和 [委派](../app/services/sessions/delegation.py)。
- [ ] C02 **跨根转交。** `transfer_root_budget_reservations` 当前丢弃全部入参。让 A 有一个预留、B 无预留，转交后 A 为 0、B 为 1，重复转交结果相同。子任务结束后 B 预留归零并结算一次。反向转交、目标额度不足和中途回滚时监督关系、投递目标与额度保持一致。见 [根预算](../app/services/runtime/attempts.py)。
- [ ] C03 **并行预算。** 剩一次动作或模型调用额度时让两个子任务并发申请，只允许一个消耗。区分未发出、在途、已结算和未知，拒绝未派发动作不能释放其他任务的预留。跨重试累积模型调用、Token、工具和子任务用量，核对供应商实际用量及超限处理。明确硬限制和事后统计各自的边界。
- [ ] C04 **父工作区投影。** [工作区模块](../app/services/sandbox/workspace.py) 的补偿函数固定返回空列表，合并状态由子任务完成状态推导。按 D02 在正式 Artifact 提交后中断父目录写入，重启并删除子计算实例。由正式对象恢复到约定目录，内容摘要一致，重复补偿无额外副本。失败时显示待处理或失败，保护父目录已有内容与其他孩子的同名文件。
- [ ] C05 **沙箱与正式文件。** 模拟创建 A 超时、B 接管、A 迟到清理，以及休眠上传失败和 GC 并发。验证代次、远端 ID 与版本一致，旧请求无法删除新实例。暂存覆盖不改变 READY 字节，重复完成上传只扣一次配额，项目多重引用释放到最后一份才按保留策略回收。见 [创建代次](../tests/sandbox/test_provisioning_identity.py)、[文件提交](../tests/artifacts/test_formal_vs_staging_delivery.py)。
- [ ] C06 **调度与公平性。** 两个 Worker 争最后一个租户槽，只有一个认领成功。持续注入大租户积压、普通用户和高优先级请求，记录队列年龄与跨批次分配，检查小租户持续取得进展。排空期间停止新认领、续期已领任务。见 [准入](../app/services/worker/admission.py)。
- [ ] C07 **异常对象隔离。** [过期回收](../app/services/worker/maintenance.py) 在候选循环外处理异常，故障对象可能阻塞整批。把坏游标、受保护快照、上传失败分别放队首，批量设为 1 和多条。要求后续有效对象在完整扫描内得到处理，失败对象有记录可重试，回绕后重新检查保护条件。对 Inbox、记忆、文件和沙箱维护重复检查。
- [ ] C08 **派生数据。** 在隔离库清除缓存或制造投影漂移，重建黑板、摘要、运行预览、记忆检索与文件索引。验证源记录撤回、撤权和 A → B → A 模型版本切换后检索仍符合当前权限，回滚不广播，重复修复结果一致。见 [记忆对账](../tests/memory/test_projection_reconciliation.py)。
- [ ] C09 **业务入口。** 项目绑定与自动归档并发时同名文件只有一个最新版本。群助手按当前群成员和授权可见范围回复。Webhook 同键重送共用一次派发，定时与手工触发按重叠策略处理。Skill 更新后在途轮次沿用固定版本，新轮次看到发布版本。见 [项目文件](../tests/projects/test_file_versioning_and_locks.py)、[自动化](automations.md)、[空间](spaces.md)。
- [ ] C10 **供应商生命周期。** 同一供应商保持两条流，刷新配置、禁用、撤销密钥、切换备用模型并排空。普通刷新等待在途调用释放，撤权按策略立即生效。新请求使用新配置，旧客户端最终关闭。验证已输出内容的流失败后不会拼接另一份完整答案。见 [客户端池](../app/services/providers/client_pool.py)。
- [ ] C11 **上下文预算。** 对小窗口、未知窗口、长文件、工具 Schema 占满窗口、连续两次修正执行真实出站请求检查。保留系统约束、用户最新要求和工具调用配对，优先裁剪可选资料，报告与实际保留内容一致。记忆和外部内容不改变执行权限。见 [上下文组装](../app/services/harness/context.py)。

## 第四批 P2　工程与架构收尾

- [ ] E01 逐项归因测试失败与全仓类型诊断。区分产品回归、契约变更、测试替身失效和环境缺失。保留外部调用次数、终态、隔离和可见结果断言，旧内部接口改为观察现行入口。复核迁移 011 在旧数据上的实际数值转换。
- [ ] E02 对照 [架构说明](architecture.md)、[会话契约](runs-and-sessions.md)、[数据库与测试](testing.md) 和 [024 迁移](../migrations/versions/024_ponytail_mainstream_simplification.py)。统一预算列、流事件折叠、工作区投影、引导路由和迁移头说明。逐个处理仍被调用的空实现，删除前确认调用方已有等价行为。
- [ ] E03 基于实际改动检查领域依赖。处理 Runtime 对 Agents 的直接依赖和 Agents 对生命周期的反向引用，优先复用权限事实和组合入口。保持生命周期写入集中，SDK 适配集中在 Harness，工具的授权与派发共用入口。复验 API 和 Worker 插件装配、冻结、退出与测试隔离。涉及架构测试、开发规范或外部依赖的变更按仓库约定单独确认。
- [ ] E04 对照同一数据集、模型、网络环境与并发档位，记录发布前后排队、首字、首工具、取消、断线追赶、最终交付的 P50/P95、错误率、SQL 次数、快照增长和峰值内存。包含长对话与千条以上 Agent、Skill 目录。执行前填样本量和目标值，超出约定阈值要提供定位结果及处置。
- [ ] E05 每次异常能按租户与 Run 关联 Worker、执行世代、步骤、工具动作、审批、提供方请求和交付物。演练区分模型报错、工具拒绝、远端结果未知、存储失败和执行权丢失。日志及验收附件仅保存必要标识、错误分类与摘要。

- [ ] E06 [记忆检索测试](../tests/memory/test_memory_pg_rrf.py) 在向量列已依赖扩展时执行删除扩展操作，触发 PostgreSQL 依赖错误。将缺失扩展的演练放到独立的建表前场景，或在扩展可用性探测处模拟缺失。保留真实向量检索、租户过滤和降级断言，两项均须实际运行并通过。

## 十条架构不变量对照

| 原编号 | 候选版本的判断依据 | 复核项 |
| --- | --- | --- |
| 1 | 同一时刻只有当前世代能推进 Run | B01、B06 |
| 2 | 由检查点及操作事实确定下一步 | B02、B05 |
| 3 | 成功只通过统一完成事务 | A01、B06 |
| 4 | 每项外部副作用可追溯且有确定结果或核对路径 | A05–A07、B02–B04 |
| 5 | 撤权阻断后续敏感动作 | A04、B07 |
| 6 | 子任务处于授权与预算上限内 | B07、C01–C03 |
| 7 | 取消后的旧唤醒无法推进新世代 | A03、A10、C01 |
| 8 | 丢失计算实例后可恢复已提交数据 | B08、C04、C05 |
| 9 | 可删除的投影能由权威记录重建 | A04、B05、C04、C08 |
| 10 | 异常对象存在时维护仍能推进 | B01、C07 |

## 验证命令

从后端仓库根目录执行，以下命令沿用已同步的本地环境。记录退出码、收集数、通过数、失败数、跳过原因和筛选范围。数据库演练使用独立测试实例或仓库临时库夹具。对 PostgreSQL 组核实真实连接和实际执行数。记忆测试会重建表并操作扩展，`YPOINT_MEMORY_PG_URL` 仅指向可销毁的独立空库，参考 [临时库夹具](../tests/support/postgres.py)。

### 基础验证

~~~bash
uv run --no-sync --offline ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run --no-sync --offline ty check app
uv run --no-sync --offline ty check
uv run --no-sync --offline pytest -q tests/test_architecture_imports.py
uv run --no-sync --offline pytest -q -m 'not e2e and not slow' -rs
uv run --no-sync --offline pytest -q -m e2e tests/e2e -rs
~~~

### 优先复现和回归

第一条覆盖七项失败，第二条复验已修复的 PostgreSQL 工具回合，第三条覆盖对话、流式与模型适配。第四、五条用于双连接接管、最后一个容量槽、迁移和角色验证。合并前在具备对应基础设施的测试环境运行完整慢测。

~~~bash
uv run --no-sync --offline pytest -q -m slow tests/tools/test_tool_authorization_and_recovery_guards.py tests/runtime/test_unified_finalization_and_guards.py tests/harness/test_context_and_budget_invariants.py tests/sandbox/test_deliverables_and_sandbox_constraints.py -k 'live_timeout or write_mode_execute_python or four_fault_points or root_usage_budget or r10_handoff or transient_parent_merge_failure or pending_crash' -rs
uv run --no-sync --offline pytest -q tests/sessions/test_root_budget_concurrency_and_handoff.py::test_pg_tool_turn_settles_and_releases_reserved_actions -rs
uv run --no-sync --offline pytest -q tests/sessions/test_agent_sessions.py tests/harness/test_resilience.py tests/runtime/test_post_commit_signals_and_sse_replay.py tests/providers/test_openai_compatibility.py -rs
uv run --no-sync --offline pytest -q tests/runtime/test_attempt_cas_and_takeover.py tests/worker/test_capacity_locks_and_dispatch.py tests/tools/test_tool_authorization_and_recovery_guards.py -k 'pg16 or pg_dual or pg_p1' -rs
uv run --no-sync --offline pytest -q tests/db/test_migration_upgrades_and_pg_rls.py tests/ops/test_worker_isolation_and_db_roles.py -rs
uv run --no-sync --offline pytest -q -m slow -rs
~~~

### 单轮只读核对

在有权查看该租户的测试库中用 psql 设置 `tenant_id` 和 `run_id`。用同一查询对比故障前、恢复后、再次重送后三个时点，并与外部工具接收端独立核对。子任务和根任务分别查询。

~~~sql
SELECT id, state, execution_phase, failure_code, lease_epoch, recovery_attempt,
       checkpoint_id, cancel_epoch, root_reserved_actions, root_settled_actions
FROM yp_agent_run
WHERE tenant_id = :'tenant_id' AND id = :'run_id';

SELECT id, committed_step_id, step_seq, tool_name, state, failure_disposition
FROM yp_run_tool_action
WHERE tenant_id = :'tenant_id' AND run_id = :'run_id' AND is_deleted = 0
ORDER BY committed_step_id, step_seq;

SELECT role, count(*) AS visible_messages
FROM yp_agent_run_message
WHERE tenant_id = :'tenant_id' AND run_id = :'run_id' AND is_deleted = 0
GROUP BY role;
~~~

## 发布与签收

- [ ] R01 在候选版本上核对空库和带历史数据的升级链、迁移头、数据库角色与行级隔离。保留在途、待审批、未知操作和已交付对象样本。演练恢复备份或回到兼容版本，核对样本可读，历史外部写入没有重复派发。
- [ ] R02 两个 Worker 先后排空、重启，确认临时目录和健康标识互不影响。核实 API 的 `/health/live`、`/health/ready`、Worker 就绪探针和真实任务进展。小范围发布后复跑 A01、A03、A04、A05、A08、A09，并查看错误分类与队列年龄。
- [ ] R03 出现越权、重复写、已提交数据丢失、虚假成功或持续卡死，停止扩大范围，暂停受影响的写入或清理，保留原账本与对象，按已演练的兼容版本恢复。重放前先核对外部结果，再复跑触发故障的场景。
- [ ] R04 建议放行标准为范围内 P0 全通过，关键故障实验无跳过，启用的 P1 能力通过或明确缩小发布范围。剩余工程问题逐项记录影响、负责人和到期日。完整整改签收时，十条不变量均有证据，快速、慢测、E2E、类型和架构检查的失败均已关闭，环境跳过已补验。

每个场景复制一行。最终结论分别填写“可放行”“限制范围放行”或“待整改”，列明适用功能与版本。

| 编号 | 负责人及复核人 | 日期、版本、环境 | 输入及故障点 | 预期与实测 | 脱敏证据或 Run ID | 结论、复测日期 |
| --- | --- | --- | --- | --- | --- | --- |
| 待填 | 待填 | 待填 | 待填 | 待填 | 待填 | 待填 |
