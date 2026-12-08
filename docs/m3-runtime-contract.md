# M3 Runtime 契约

## 所有权与身份

- 业务 `run_id` 标识一次用户提交及其业务终态；AG-UI 协议 `runId` 标识一次执行尝试，审批恢复生成新协议 ID 并继续原业务 Run。网络重试保持完整输入、协议 `runId` 和消息 ID 以返回原 Run；终态后重新执行任务须创建新身份，不能把失败 Run 改回排队。
- `thread_id` 标识跨轮检查点上下文，同一所有者可复用；同一线程同时只能有一个非终态 Run。业务库以可空且唯一的 `active_thread_id` 占用活动线程，创建 Run 时写入，进入终态时在状态事务中清空；并发提交冲突返回 409。
- `checkpoint_id` 是 LangGraph 已持久化状态的版本，不是公开游标。检查点只由 worker 访问，不向 API 或 SSE 返回。
- 运行使用提交时固定的模型、预算和工具开关；领取及工具调用仍须重新检查当前用户、模型和资源权限。

## 状态转换

| 当前状态 | 允许的后续状态 | 条件 |
| --- | --- | --- |
| `queued` | `running`, `cancelled`, `timed_out` | 原子领取且未过排队期限；所有者取消；排队期限到期 |
| `running` | `interrupted`, `completed`, `failed`, `cancel_requested`, `timed_out` | 保存 `RunInterrupt` 及检查点；回答与完成同事务；受控故障；取消信号；执行时限 |
| `interrupted` | `running`, `cancelled`, `failed`, `timed_out` | 处置中断后继续且检查点、原生 `graph_interrupt_id` 与载荷匹配；停止或取消；MCP 会话丢失等受控故障；到期触发 `interrupt_expired` |
| `cancel_requested` | `cancelled`, `failed`, `timed_out` | 执行器确认停止；租约过期或受控故障；执行超时 |

`completed`、`failed`、`cancelled`、`timed_out` 是终态。状态更新以版本号和租约条件原子执行，并在同一业务事务中追加状态事件。过期租约默认进入 `failed/lease_expired`，不自动重放模型或工具。只有可证明无工具、当前 Run 已结束的检查点允许补写最终回答。

执行器续租监视器无法确认租约时会立即取消正在执行的模型或工具任务。仍持有租约的 Run 记录脱敏的 `failed/lease_monitor_error`；若取消请求已提交，则确认 `cancelled`；租约已转移或状态已变化时，旧执行器只返回最新状态，不覆盖新持有者的结果。业务库持续不可用时无法提交终态，仍由后续租约到期回收处理。

## 数据与写入顺序

1. 创建事务同时写入 Run、用户 Message 与序号为 1 的 `queued` Event；提交后 worker 才能发现任务。
   AG-UI 将协议 `runId` 映射为内部 `request_key=ag-ui:<runId>`，同一所有者的提交键有唯一约束；并发提交撞上约束时，API 回滚并按提交键重新核对输入与配置，完全一致才返回已有 Run，否则返回 409。无匹配提交键的其他约束失败不会被当作幂等成功。
2. 领取事务写入租约、`running` 状态与事件。工具计数和 `tool_started` 同事务；工具结束单独写 `tool_completed` 或 `tool_failed`。取消或崩溃后允许只存在开始事件。
3. LangGraph Checkpoint 保存完整运行时状态；业务库只记录对应的 `checkpoint_id`。中断（`tool_approval` / `user_question`）的检查点先持久化，再由 `app/services/runs/interrupts.py` 经策略注册表写入 `RunInterrupt`（含 `graph_interrupt_id`）与 `interrupted` 状态。
4. 完成事务同时写入最终 assistant Message、`completed` 状态与事件。检查点和业务库不能跨库原子提交；若检查点已完成而业务事务未提交，仅在归属标记匹配、`tool_count=0`、图无待执行步骤且末尾为非空最终回答时补偿。
5. 检查点缺失、提前前进或审批摘要不匹配时停止继续执行，并记录脱敏 `checkpoint_mismatch`。纯预响应失败/超时（无工具调用、无任务清单且无公开正文）由 `reconcile_checkpoint` 回退至 `committed_checkpoint_id` 或首轮空起点干净重试；已推进工具步骤、任务清单或用户主动取消的轮次通过 `build_tape_healing_updates` 对悬空 `tool_calls` 补齐错误 `ToolMessage` 与状态收尾 `AIMessage` 后在原 `thread_id` 磁带原地自愈续跑，不重放已执行外部写调用。

## 事件协议

- 持久化业务事件是唯一事件源，`(run_id, sequence)` 唯一。源事件从 1 单调递增，先入库，再供查询或协议投影读取。
- `/stream` 与工作台统一使用 AG-UI 1.0；标准 POST 提交/审批恢复、公开消息身份及支持范围见 [AG-UI 契约](ag-ui.md)。源事件序号与协议线事件序号分别计数，不能混用。
- 源事件仅供服务端内部投影。公开 `/ag-ui/snapshot` 与 AG-UI SSE 均使用协议线游标；观察流的 ID 为 `<business_run_id>:<wire_sequence>`，客户端按 Run 和线序号去重，断线先通过冻结上界的分页快照追平。
- 对话统一经过 AG-UI POST，工作台直接消费返回的流；审批决定通过 AG-UI `resume` 提交；已移除的旧入口与仍支持的 Run 查询/控制接口见[接口兼容边界](ag-ui.md#接口兼容边界)。源事件回放及旧快照不作为公开协议。标准事件只包含公开文本、脱敏工具展示投影与活动；不泄露凭据、隐藏推理、私有检查点或文件正文，展示投影不能用于重新执行工具。
- 每次模型调用分别记录公开文本和思考边界，工具执行结果独立于参数生成结束。审批中断关闭当前协议 attempt，恢复使用新协议运行 ID，继续沿用业务 Run 的预算和审计。
- 最终消息、运行内产物与交付屏障持久化后才发成功终态。异步回答 TXT 导出由 GET 观察扩展通知资源变化，不向已闭合的标准 attempt 追加正文或活动。
- Message 是用户输入和最终可见回答；Event 是可回放的过程；Checkpoint 是私有恢复状态。公开文字和工具展示投影不构成检查点或重放副作用的依据。

## 预算、取消与副作用

- 模型和工具调用在开始前按有效租约计数。Token 与估算成本在上游响应后累计，单次请求可能超额。排队期限只约束 `queued`；人工审批默认无截止时间，等待期间不消耗 MCP 空闲或累计有效存活预算，资源数量配额与拥有者心跳继续生效。
- 运行中取消先进入 `cancel_requested`，由 worker 取消协程后确认终态；阻塞的外部工具必须自行支持取消或受单次工具时限约束。若取消与超时终态竞争，执行器遇到版本冲突后有限次重读：已提交的取消请求优先被确认，已提交的超时终态不被后到取消改写；每次状态转换只追加一个连续序号的事件。
- Tool Registry 声明启用条件、读写属性、恢复策略和是否审批；执行器统一计数并记录脱敏事件。会话及工作区文件统一通过 `list_session_files` 与分页 `read_session_file`（见 [session_files.py](../app/services/tools/builtin/session_files.py)）只读访问，每次执行均核对租约、作用域、可见性与摘要。
- 平台内置工具的 `ToolRegistry.register` 要求写操作经过审批，或采用暂存且幂等的交付方式。用户 MCP Tool 由固定版本工具链装配，普通写可使用 `manual` 并按有效审批策略执行一次；声明 `idempotent` 时另需逐版本契约验收。执行许可与恢复能力分别判断，结果未知不自动重放，检查点恢复不授予外部写操作的重试许可。
- `RuntimeRunConfig` 固定本次 Run 的归属、线程、模型和工具名；`HarnessRuntimeAdapter`（`app/services/harness/graph.py`）负责原生 LangGraph `StateGraph(HarnessState)` 图的创建、状态读取与事件流。平台执行器负责数据库事务、授权、取消、超时和恢复决策。

## 部署边界

`CHECKPOINT_BACKEND=sqlite` 保留私有文件检查点；`postgres` 使用独立 DSN 和 LangGraph 官方 PostgreSQL Checkpointer，业务数据库可以独立选择 SQLite、MySQL 或 PostgreSQL。worker 启动时初始化检查点表；全局检查点读取故障会阻止本轮过期租约回收，避免未完成补偿就判定 `lease_expired`。SQLite 与 PostgreSQL 检查点不会自动互迁，切换前须处理未完成 Run 和已有线程。生产仍需验证账户最小权限、TLS、备份恢复、保留清理、真实模型长任务与多 worker 故障。生产数据库与对象存储的真实故障验收单独记录，不由本地测试代替。

## 检查点不一致核对与恢复

`checkpoint_mismatch` 是保护性终态，不允许把失败 Run 改回排队。若前述自动恢复条件不满足，先暂停该会话的新提交，保留业务库、检查点库和私有文件的同一时点备份；按用户、`session_id`、`thread_id` 和 Run 创建顺序核对最近完成 Run 的 `checkpoint_id`、当前检查点 ID、消息和事件序号。记录核对者、时间、差异及处置结果，不在日志或工单中复制检查点正文或凭据。

1. 检查点缺失：确认是否切换后端、数据库或恢复了不同时间点的备份。若原检查点仍可恢复，先在隔离副本验证线程归属与最后完成 Run 的 ID，再恢复服务。无法恢复时创建新会话；旧会话保持只读历史，不用可见消息伪造检查点。
2. 检查点比业务库前进：检查最新检查点的 `run_id` 归属、图是否终止、工具调用计数及工具事件。只有现有自动补偿条件全部成立时才由 worker 补写回答；有工具执行、待审批步骤或归属不明时，不重放模型或工具。核对外部副作用和生成文件后创建新会话继续。
3. 审批恢复不匹配：核对审批的检查点 ID、工具名、参数摘要及当前授权；已变更或已处理的审批不得沿用，历史显式限期请求仍核对原有效期。由用户重新发起操作并获得新的审批。
4. 摘要失败：按上述归属及只读安全策略核对；可从最近确认的完成检查点或首轮空起点分支继续。涉及外部写入、未知执行结果、审计不完整或检查点归属不明时仍人工核对，不重放工具。

检查点保留以线程为单位，不能因为单个 Run 终态就删除线程：同一会话后续轮次、待审批 Run 与失败后的受限续聊都可能引用它。清理前须确认会话已删除或按明确策略永久归档、线程没有非终态 Run、业务消息与产物已按保留策略处理，且备份恢复窗口已结束；先在隔离副本验证恢复，再批量删除对应线程。当前没有自动线程清理作业，具体保留天数和备份删除边界由部署策略确定。

### 调用失败原因与会话总统计

`tool_failed` 可通过已有 `failure_code` 携带 `RunCallFailure` 的受控原因码，事件正文不保存工具输入、结果、异常原文或 stderr。正式工具中间件同时识别执行异常与 `ToolMessage.status=error`；成功与开始事件不允许设置失败码，未知原因码不能写入。调用摘要及消息内 `calls` 新增 `failure_code/failure_reason`，按固定映射生成中文说明，旧事件或未知历史码返回空码及明确的原因缺失提示；运行状态与单次调用状态继续独立。租约丢失后无法补造调用结束事件，原有 `interrupted` 语义保留。

`GET /api/v1/agents/{agent_id}/sessions/{session_id}/metrics` 每次复核会话所有者和 Agent 当前授权，并禁止缓存。按全部 Run 汇总，含失败、取消、排队和审批等待，提交至首次终态的累计耗时排除轮次间空闲、不叠加工具耗时；进行中累计到 `calculated_at`。返回 `run_count/active_run_count/elapsed_ms/total_tokens/missing_duration_runs/calculated_at`；未知历史时长单独计数，Token 只使用各轮上游累计已报告值。空会话耗时与用量为 0，非空且完全没有已报告用量时为 null。查询仅加载轻量计数器及终态时间，不读取正文、公开思考或私有检查点，也不受消息或 Run 列表分页影响。会话切换丢弃在途响应，活动时每 2.5 秒重新同步，累计耗时本地递增；界面保留已标记的临时错误快照，权限错误清空。

### 报告 Skill 选择纠正与安全续聊

Skill 渐进加载统一由 `load_skill` 与 `search_skills` 承担（见 [sources_builtin.py](../app/services/tools/sources_builtin.py)），按当前用户权限与 `RunSkill` 固定版本快照读取 `SKILL.md` 与包内文本文件；已挂载 Skill 的静态资产同步位于沙箱 `/workspace/skills/<skill_name>/`。

失败或取消后的续聊由 `reconcile_checkpoint`（[engine.py](../app/services/harness/engine.py)）结合 `load_incomplete_runs_since` 与 `build_tape_healing_updates`（[context.py](../app/services/harness/context.py)）统一处理：纯预响应失败无悬空调用时安全回退至已确认检查点或首轮空起点，已执行工具步骤或主动取消的轮次则对悬空 `tool_calls` 补齐错误 `ToolMessage` 与状态收尾 `AIMessage` 原地自愈，不重放已有外部写操作；历史耗时、Token 和失败记录保留。

### 主动取消后的文字上下文

通过检查点归属和副作用安全校验后，`cancelled` 轮次以“原用户消息 + 按序公开正文 + 用户取消/未完成标记”加入后续模型上下文。正文只取 `text_delta`，按模型片段保留段落边界；不复制私有检查点消息、独立思考、工具调用及结果、内部纠正提示或未公开输出。没有正文时仍保留原提问，取消轮不新增最终助手消息或发布暂存文件。

执行器从最近确认点分支；没有成功轮次时可寻找同线程的空根检查点，再从业务消息与公开事件重建文字，支持连续取消和安全失败交错。按用户、Agent、会话、线程及用户消息顺序过滤，只补当前确认点之后的取消轮，成功后不重复补入。跨模型新线程共用相同取消文字转换。重建受轮数/字符上限及现有完整请求预算保护，明确报告省略或截断。`failed`、`timed_out` 仍沿用失败输入不继承策略；未知写入和不完整审计的恢复限制保持生效。流程详见[主动取消后的继续对话](runs-and-sessions.md#主动取消后的继续对话)。

### 历史与产物回读后超时的安全续聊

平台文件与工具结果只读回读统一使用 `read_workspace_file`、`read_session_file` 与 `read_tool_result`；工具调用事件均记录完整的开始/结束状态、脱敏结果与执行审计。

产物读取收到不可用 ID 时已返回可纠正错误 ToolMessage；若后续模型请求又发生上游读取超时，原 Run 保留 `timed_out/provider_timeout` 和工具失败事件。新 Run 可从最近成功检查点分支，保留成功轮次上下文及产物，不继承失败轮次输入、待执行工具或内部纠正消息。即使中间已有多个 `checkpoint_mismatch` 失败，新提交仍追溯当前检查点所属的真实失败轮次；连续两轮新提问都应可完成。该恢复只选择检查点，不修改原 Run 或检查点，也不重放工具。

### 输出空额度的生成预留与未完成内容展示

Agent 的 `max_output_tokens=null` 继续表示 SDK 请求不发送固定最大输出 Token；这不表示生成不需要占用上下文。登记窗口时，平台为这种配置预留窗口的四分之一，扣除固定开销后计算输入预算，摘要触发阈值仍为输入预算的 75%。完整模型请求的消息、系统指令和获准工具契约也受该预算约束。显式整数额度继续使用原有 SDK 输出预留规则；未知窗口沿用既有行为。预留只是输入规划，不覆盖供应商默认额度、真实输出上限或实际分词；明确的 length/max_tokens 截断仍记录 `model_output_limit_exceeded`，禁止执行被截断的工具参数，不通过自动放宽额度或重放工具掩盖错误。

标准公开历史从 `GET /agents/{agent_id}/ag-ui/threads/{session_id}` 读取，`messageDetails` 为已授权消息补充 `partial_content/run_state/failure_code`。仅失败、超时或取消轮次返回未完成正文，并只保留最后模型片段：遇到新的模型或工具开始事件会清空此前候选正文，避免将工具前说明拼入最终回答。成功回答来自完成事务保存的助手消息；展示元数据自身不改变终态、检查点、用量和产物，也不创建假的助手消息。主动取消的后续文字上下文单独按上述规则从业务消息与公开正文事件重建。公开思考和活动由 AG-UI 消息独立表达，不包含隐藏推理、原始工具结果或未公开文本。

页面在流式转失败时保留最后模型片段、停止输出光标并标记未完成；历史请求延迟时保留已公开内容。刷新后使用公开历史及关联元数据恢复，复制仅复制正文。下一轮与旧轮独立展示，不重复追加成功消息；没有公开过的历史正文不补造。
