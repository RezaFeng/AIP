# 阶段 1 · 运行生命周期与故障恢复

以 `refactor/major` 为目标。先读阶段 0 的 0B 行为基线，涉及存储时还需要 0C 迁移验证。按 1A、1B、1C、1D 分别提实现 PR。1A 与 1B 可并行设计，二者若都改 `runs/lifecycle.py` 或数据库模型，先约定合并顺序。沿用现有 `runs` 领域及对外状态名。

## 1A · 收口请求身份、撤销及自动化派发键

**起点**　`7944dd0` 增加回退。`app/services/sessions/service.py` 的 `rewind_agent_session` 软删运行和消息，`app/services/sessions/execution.py` 的 `matching_retry` 会命中旧运行。`app/services/automations/dispatcher.py` 的 `_launch_dispatch_run` 裁掉超过 128 字符的后缀，手动派发只剩 79 字符用于区分请求。

- [x] 建立统一的提交查找结果 `New / Replay / Withdrawn / Conflict`。在所有者和租户范围内先查询请求身份，再判断撤销、会话和输入一致性。沿用单人直接提及等已有输入等价规则。唯一约束冲突后的读取复用此判断，禁止返回已撤销 Run。
- [x] 建议撤销后原键返回 HTTP 409 和稳定原因 `REQUEST_WITHDRAWN`，相同活跃请求返回原 ID。保留数据库唯一约束及历史记录。明确 JSON 与 SSE 在开流前返回相同错误。先只读核对南枢重试逻辑；若需要兼容现有错误枚举，沿用现有 409 码并在 `data.reason` 区分。
- [x] 对自动化使用完整、带版本的规范化元组生成固定长度摘要，字段包括租户、自动化 ID、触发来源、原始投递身份。分别派生 slot 和 Run 键，禁止截断。统一手动、空间手动、Webhook、定时入口，保留无投递 ID 时每次为新事件的现有契约。核对 `app/models/automation.py`、`app/models/run.py` 的长度与唯一约束。
- [x] 升级只在旧派发窗口内按完整可证明的旧槽位匹配。无法还原的截断键显式报冲突，不推断等价或重发。明确旧窗口截止条件和删除旧查找的版本。禁止为绕开冲突清除原有幂等记录。

**验收**　按“首次提交 → 完成 → 回退 → 原键重交 → 新键提交”验证 201、成功、200、409、201，最后一个 Run 可读。对 79、80、121、122、128 字符键，覆盖同前缀不同后缀、重送、同键异内容及并发唯一冲突。PG 验证实际列长，SQLite 验证行为。旧记录重送不能触发第二个业务动作。

**回退**　启用新键后旧写入端不能识别新槽位。切换前排空旧派发进程，回滚保留新键识别逻辑并暂停触发直到完成核对。

## 1B · 将执行权集中到 Attempt

**依赖 0B**。从 `app/services/runtime/lifecycle.py` 的 `transition_run_state`、`claim_run`、`resume_interrupted_run` 入手，追踪 `app/services/worker/admission.py`、`app/services/worker/admission.py`、`app/services/worker/monitor.py`、`app/services/runtime/steps.py` 和 `app/services/runtime/attempts.py`。

先以现有 Run 列承载当前执行权。定义不可变的 `AttemptRef(tenant_id, run_id, worker_id, epoch, token)`，认领时一次生成，贯穿步骤提交、工具准入、控制写入、暂停与结束。历史记录先复用状态事件。暂不引入第二份活跃 Attempt 表。

| 命令 | 前置条件 | 成功后的数据库事实 |
|---|---|---|
| claim / resume | 排队可用或本检查点中断已决议，线程与槽位允许 | RUNNING，新的世代和令牌，保留累计预算 |
| commit_step | 当前 Attempt 有效且前驱指针匹配 | 单次更新检查点、用量、输入确认和事件 |
| suspend | 有效 Attempt，等待记录与游标匹配 | INTERRUPTED，释放执行容量，保留线程顺序 |
| release / takeover | 主动排空或最终复核后确认失联 | 原令牌失效，保留安全恢复位置，符合条件才回队 |
| request_cancel | 非终态且满足业务授权 | 排队或等待可直接取消，执行中进入受控清理 |
| finalize | 同一执行权和已验证候选结果 | 唯一终态，释放线程并唤醒排队任务 |

- [x] 将上述写入集中在运行领域。更新同时匹配租户、ID、当前状态、世代、token 及必要的版本或前驱指针。CAS 失败回滚同事务内步骤、计数与事件。取消中只允许关闭在途操作、登记结果与清理，禁止新派发。
- [x] 心跳只描述节点。回收候选扫描不授予接管权。最终接管用短事务重新核对 Worker 归属和最新心跳，确保与心跳更新形成确定顺序。同一 Worker 和 Run 的锁顺序固定，禁止持锁执行远端 I/O。独立执行无 worker_id 时保留有明确期限的兜底租约。
- [x] 梳理 `heartbeat_run`、`heartbeat_runs_batch`、单运行取消观察器的真实调用者，保留必要的独立执行路径，移除主 Worker 的重复续租。单次 claim 的旧对象不得用重新查询出的新 token 继续写入。

**验收**　PG 双会话屏障复现“扫描失联 → 心跳恢复 → 接管”和“接管提交 → 旧 Worker 晚到”。前者不得接管，后者旧写入影响零行。重复排空、审批恢复、取消与正常完成竞争只能选定一个合法结果。回退时排空所有新世代执行者，不降低 epoch。

## 1C · 持久化恢复游标及唯一的步骤提交

**依赖 1B、0C**。`d34fa03` 引入恢复查询。`app/models/run.py` 的普通 JSON 会将 Python 空值写成 JSON null，`recover_expired_runs` 使用 SQL IS NULL。先以真实 `save_step_snapshot` 写入并累计至少一次工具用量复现。

- [x] 将无中断值规范为 SQL NULL。前向迁移对 PG JSON、SQLite 分别识别 JSON null，保留非空对象、SQL NULL 与合法字符串。展示迁移前后分组数量及幂等重跑结果。
- [x] 在 `app/services/harness/context.py` 统一定义带版本游标，优先复用 `state_json`。存储下一动作、待处理动作身份、等待引用、已确认输入水位和预算。不要重复序列化完整历史。旧快照经单一解码器转换，未知版本停止推进并给出可诊断原因。仅在旧快照全部过保或迁移完成后删除旧解码。
- [x] `commit_step` 原子写入分块引用、游标、用量、Steering / Inbox 确认和 Run 指针。区分运行中的 `checkpoint_id` 与会话最后已提交指针。只沿当前合法指针恢复，不以线程最新时间、消息尾部或工具计数作为充分证据。
- [x] 让 `app/services/worker/maintenance.py` 只报告失联观察。把排空、崩溃、人工恢复的选择集中为可单测函数。2C 交付前，无法证明是否已发送的写操作停止自动重试。不得让旧文本补偿分支绕开游标。

| 游标或证据 | 下一动作 |
|---|---|
| 初始或模型请求前 | 重建输入，检查剩余预算 |
| 工具计划已提交 | 按动作身份查记录，按阶段 2 的恢复表决定 |
| 工具结果已确认 | 复用结果，补齐对应模型协议消息 |
| 等待未解决 / 已解决 | 保持等待 / 消费同一决议一次 |
| 候选回答 | 进入 1D 的完成检查，不能直接宣告成功 |
| 已完成 / 已取消 | 返回既有结果或停止，不再派发 |

**验收与回退**　在 SQL 提交前、后及通知前分别中断，验证消息、计数、水位各一次。覆盖同线程多轮、分叉、回退、零工具和非零工具。先部署读新旧游标的版本，再切换写入。新游标存在后只回退到能理解它的版本。

## 1D · 正常执行与故障补偿共享最终结果

**依赖 1C**。`app/services/runtime/execution.py` 的 `finalize_run`、运行域 `complete_run`、`complete_expired_run` 与 Worker `reconcile_and_recover_expired_runs` 目前分别解释终态。`app/services/sessions/delegation.py` 的 `guard_mentioned_agents_delegated` 可用于构造反例。

1. 持久化候选回答与完成检查进度，统一委派守卫、纠正预算、人工拒绝说明和未决操作检查。已消费的纠正轮次必须可恢复。业务守卫不得因故障跳过或无限重试。
2. 在数据库事务外准备交付清单。按 Run、候选检查点和产物逻辑身份重复执行可复用。3C 实施前复用现有发布内核，工作数据不可恢复时记录失败或明确缺失，禁止凭文本伪造完整交付。
3. 短事务内重新核对执行权、候选指针和取消状态，写最终消息、交付引用、终态、会话提交指针和必要领域变更。既有项目、空间、自动化钩子逐一分类。失去执行权时本次结果不得成为正式结果。
4. 提交后唤醒和广播。删除维护任务里从 `model/guard` 快照提取文本直接完成的实现。内部完成阶段先投影为现有 `finishing`，不扩大 HTTP 状态枚举。

**验收**　同一任务分别正常执行、在委派检查前退出、文件准备后退出、终态写入后通知前退出。比较最终消息、拒绝说明、文件身份、线程指针、空间及自动化结果。每项只出现一次。取消赢得竞争后禁止再次成功。回滚时暂停补偿，保留候选和交付证据，禁止恢复旧的文本推断路径。

## 定向验证与交接

运行 `uv run pytest -q -m "not e2e and not slow" tests/runs tests/worker tests/sessions/test_session_rewind.py tests/harness/test_chunked_snapshots.py tests/automations`，另跑标有 slow 的竞争测试、架构和类型检查。提交迁移比对、两种数据库结果、公开状态映射和被删除的旧写入口。向 2C 交接稳定步骤 ID，向 3C 交接完成候选身份，向 4C 交接等待与取消命令。
