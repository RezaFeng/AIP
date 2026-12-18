# Y-Point Agent Runtime 架构重整方案

如果让我重新负责 Y-Point 接下来的架构演进，我会暂停一段时间的功能扩展，将下一阶段的开发目标明确为 Agent Runtime 内核重构。

结合上一轮全仓审计和这次对工具执行、授权、沙箱及运行恢复链路的再次核对，我认为当前工程已经到了一个值得重新定义底层抽象的阶段。

现在有十万行后端代码，已经支持个人会话、协作空间、多 Agent 委派、自动化、长期记忆、MCP、Skill、沙箱、审批、流式恢复等能力。继续在现有结构上增加业务特例，会使每一项新功能都需要考虑越来越多的交叉状态。

我会保留已经被证明有价值的业务能力，同时允许替换底层实现、删除历史抽象、重新定义领域对象及其生命周期。

本方案不以现有代码兼容性为首要约束，以未来三到五年的正确性、可维护性和演进成本为判断依据。

本次仅提出架构设计，没有修改代码。

———

# 一、从第一性原理重新定义 Agent 系统

## 1.1 一个 Agent 系统究竟需要解决什么问题

暂时放下 Pydantic AI、MCP、OpenSandbox、Redis、SSE、Worker、AgentRun 这些具体实现。

一个能够在企业环境中可靠工作的 Agent 系统，本质上需要解决七个问题。

| 基本问题 | 对应的系统责任 |
|---|---|
| 谁在请求执行？ | 身份与委托 |
| 允许做什么？ | 权限与能力 |
| 当前任务是什么？ | 任务定义与目标 |
| 已经执行到了哪里？ | 持久化执行状态 |
| 下一步应该做什么？ | 推理与执行决策 |
| 对现实世界产生了什么影响？ | 外部副作用与交付 |
| 出现故障后如何继续？ | 恢复与监督 |

其余功能都应该建立在这七个问题之上。

个人对话、群助手、自动化、子 Agent、定时唤醒、人工审批，都可以归纳为不同来源、不同身份和不同约束下的任务执行。

这意味着，底层运行内核应该尽可能少地感知上层业务类型。

例如，一个执行内核没有必要理解：

- 这是个人聊天还是群聊。
- 这是项目中的助手还是系统默认助手。
- 这是 Webhook 触发还是用户手动触发。
- 这是某个专职 Agent 还是动态创建的临时 Agent。
- 前端使用什么协议展示当前状态。

它只需要准确掌握当前任务的执行契约。

## 1.2 重新定义 Agent

我建议将 Agent 定义为一个不可变的执行配置模板。

它描述模型、系统指令、能力范围、运行策略和资源预算。

AgentDefinition
    ├── ModelPolicy
    ├── Instructions
    ├── CapabilityBindings
    ├── ExecutionPolicy
    └── ResourceBudget

Agent 自身不持有运行状态，不应该直接拥有正在执行的工具、沙箱实例、数据库事务或者 Worker。

一个 Agent 可以同时参与一百个独立任务。它的定义发生修改，也不应该隐式改变已经开始执行的任务。

真正执行的是某一次具体的任务实例。

## 1.3 重新定义系统的核心对象

我建议将底层模型收敛为以下九个核心概念。

| 核心对象 | 唯一职责 | 生命周期 |
|---|---|---|
| AgentDefinition | 描述 Agent 能力与配置 | 跨任务 |
| Principal | 描述执行身份与委托关系 | 随授权上下文变化 |
| Thread | 承载连续对话及已提交状态 | 跨轮次 |
| Run | 描述一次业务执行目标 | 从提交到终态 |
| Attempt | 描述一次具体执行权 | 从认领到释放 |
| Step | 描述一个可恢复的执行步骤 | 持久化 |
| Invocation | 描述一次工具或外部操作 | 从准备到结果确认 |
| Workspace | 描述持续存在的工作数据 | 跨执行实例 |
| Artifact | 描述正式交付的不可变成果 | 独立保留 |

这里最重要的变化是引入明确的 Attempt 和 Invocation 语义，并彻底分离 Workspace 与 Sandbox。

这些是领域概念，不意味着必须立即新增九张数据库表或九套服务。

———

# 二、当前架构的根本问题

## 2.1 AgentRun 承担了过多不同生命周期的职责

当前 app/models/run.py:16 中的 AgentRun 同时承载了大量不同性质的信息。

包括：

- 用户提交的任务定义。
- Agent 与模型配置快照。
- 会话及父子运行关系。
- 队列状态。
- Worker 归属。
- lease token 与 epoch。
- 心跳及取消期限。
- 中断及恢复信息。
- 模型与工具用量。
- 工作区模式。
- 任务列表。
- 结果及失败信息。
- 自动化、项目、空间业务关联。

这些数据的生命周期及一致性要求完全不同。

任务定义创建后应基本不变，Worker 归属会在故障转移时变化，运行计数频繁变化，交付结果一旦提交就应稳定，权限又需要在执行期间动态收紧。

当前这些职责集中在同一个运行对象上，导致：

- 执行权变更与业务状态更新互相影响。
- 部分操作使用版本号校验，部分操作使用 token 校验。
- 一次状态转换需要携带大量无关字段。
- Worker 的基础设施决策影响业务终态。
- 恢复逻辑必须从多个可空字段反推真实执行位置。

app/services/runs/lifecycle.py:637 开始的状态转换实现，是这种复杂度的典型体现。

我会从领域模型层面拆开这些生命周期。

———

## 2.2 Harness 同时承担推理、调度、持久化与业务编排

当前最大的热点之一是 app/services/harness/loop.py:1171，单个 run_harness_loop() 已达到 451 行。

结合 app/services/harness/engine.py，它实际参与了：

模型准备
    ↓
恢复检查点
    ↓
构造上下文
    ↓
注入记忆
    ↓
构造工具
    ↓
模型请求
    ↓
工具执行
    ↓
审批与中断
    ↓
消息持久化
    ↓
用量累计
    ↓
Steering 确认
    ↓
停滞检测
    ↓
委派约束
    ↓
交付物发布
    ↓
运行终态
    ↓
领域钩子

其中很多职责和 Agent 推理本身没有直接关系。

这导致 SDK 执行节点、数据库事务、工具副作用和业务完成条件相互嵌套。

上一轮已经复现的两个问题正好说明了后果：

- 存在可用检查点的任务被错误判定为无法恢复。
- 尚未通过完成约束的模型回答被故障补偿直接标记为成功。

后续架构的核心目标，是让 Harness 的决策和 Runtime 的执行成为两个可以独立理解、独立验证的部分。

———

## 2.3 权限系统目前由多个局部判断共同决定结果

当前权限相关逻辑分布于：

- app/core/security.py
- app/services/auth/grants.py
- app/services/auth/approvals.py
- app/services/tools/registry.py
- app/services/tools/call_runner.py
- app/services/tools/approval.py
- app/services/mcp/bindings.py
- app/services/mcp/tool_source.py
- app/services/skills/bindings.py
- app/services/spaces/hooks.py
- app/services/sandbox/sessions.py

以 app/services/tools/registry.py:294 的 ToolSpec 为例，它已经包含接近 30 个字段，混合了工具能力、权限、运行状态、展示、恢复、并发和注册策略。

requires_approval
effect
recovery
staged
policy_verified
write_blocked
respects_access_tier
require_active_on_resolve
is_available
authorize_call
consumes_tool_budget
uses_execution_slot
control_plane
exclusive_scope
...

这些字段中有些表达工具固有属性，有些表达当前运行策略，还有一些表达历史实现过程中的特殊情况。

字段之间的组合语义已经很难从类型定义直接看出。

例如 app/services/tools/call_runner.py:276 开始的执行判断，需要同时考虑工具类型、是否写操作、是否 staged、是否尊重 access tier、是否 MCP、是否空间任务和实时授权回调。

当一个系统需要依靠越来越多的布尔字段表达权限例外时，就应该重新定义权限模型。

———

## 2.4 业务执行权、机器资源所有权和文件所有权混在了一起

当前工程至少存在以下几种不同的所有权。

| 类型 | 解决的问题 |
|---|---|
| 业务所有者 | 谁拥有任务和数据 |
| 请求身份 | 谁发起本次操作 |
| 委托身份 | 谁授权 Agent 代表自己执行 |
| Worker 执行权 | 当前哪个执行器有权推进任务 |
| Sandbox 使用权 | 当前哪个执行实例可以操作计算资源 |
| Workspace 访问权 | 哪些任务能够读写工作数据 |
| Artifact 访问权 | 谁能够读取已交付成果 |

这些所有权没有理由共享相同的生命周期。

例如，Worker 丢失执行权后，用户仍然拥有 Workspace 和已交付文件。Agent 配置被删除后，历史成果也可能需要继续保留。用户取消任务后，外部已经完成的业务操作不会自动消失。

底层架构需要能够清楚表达这些差异。

———

# 三、建议的目标架构

我会继续采用模块化单体，保留当前 API 和 Worker 独立进程的部署形式，集中建设可复用的执行内核。

┌─────────────────────────────────────────────────────────────┐
│                    Application / Products                   │
│                                                             │
│  Personal Chat   Projects   Spaces   Automations   Admin    │
└──────────────────────────────┬──────────────────────────────┘
                               │
                     Submit / Cancel / Resume
                               │
┌──────────────────────────────▼──────────────────────────────┐
│                       Runtime Kernel                        │
│                                                             │
│  Run Lifecycle    Execution State    Supervision            │
│  Step Commit      Recovery           Finalization           │
└──────────────┬─────────────────┬─────────────────┬──────────┘
               │                 │                 │
       ┌───────▼───────┐ ┌──────▼────────┐ ┌──────▼─────────┐
       │    Harness    │ │   Authority   │ │  Effect Engine │
       │               │ │               │ │                │
       │ Context       │ │ Identity      │ │ Invocation     │
       │ Model         │ │ Delegation    │ │ Approval       │
       │ Reasoning     │ │ Policy        │ │ Execution      │
       │ Decision      │ │ Capability    │ │ Reconciliation │
       └───────────────┘ └───────────────┘ └──────┬─────────┘
                                                   │
                         ┌─────────────────────────┼──────────┐
                         │                         │          │
                    Workspace                    MCP      Builtins
                         │
                    Sandbox Compute
                         │
                    Artifact Store

┌─────────────────────────────────────────────────────────────┐
│                     Execution Infrastructure                 │
│                                                             │
│  Worker   Scheduler   PostgreSQL   Redis   S3   Telemetry   │
└─────────────────────────────────────────────────────────────┘

这里的模块代表明确的职责边界。它们可以继续运行在同一个 Python 进程中，使用同一个数据库和当前已有的外部基础设施。

核心原则有五条。

1. 业务域负责描述任务目的。
2. Runtime 负责决定执行状态如何合法变化。
3. Harness 负责模型推理与下一步决策。
4. 权限系统负责判断某个具体动作是否允许执行。
5. Worker 负责提供执行资源和执行时机。

所有业务功能必须通过这些已有边界实现。

———

# 四、重构 Run 生命周期

这是我认为最应该优先开展的工作。

## 4.1 将 Run 与 Attempt 分离

一个 Run 可以经历多次执行尝试。

Run #1001
    │
    ├── Attempt 1
    │       Worker A
    │       Step 1 ~ 5
    │       Worker 意外退出
    │
    ├── Attempt 2
    │       Worker B
    │       Step 6 ~ 8
    │       等待人工审批
    │
    └── Attempt 3
            Worker C
            Step 9 ~ 12
            完成

Run 表达稳定的业务任务身份。

Attempt 表达暂时有效的执行身份。

| 属性 | Run | Attempt |
|---|---|---|
| 任务 ID | 有 | 引用 |
| 提交身份 | 有 | 引用 |
| 输入与目标 | 有 | 无 |
| Worker ID | 无 | 有 |
| 执行世代 | 当前世代指针 | 固定世代 |
| 执行起止时间 | 整体生命周期 | 本次执行 |
| 心跳与执行租约 | 无 | 有 |
| 故障原因 | 最终失败原因 | 本次结束原因 |
| 业务结果 | 有 | 无 |

数据库物理实现可以先保留部分当前字段作为运行中 Attempt 的投影。

只有确实需要持久化历史尝试记录时，再单独建立 Attempt 表。

重点是代码层面不再混淆这两种身份。

———

## 4.2 收敛 Run 主状态

当前的状态、阶段、活动中断类型、取消截止时间和检查点字段共同表达执行过程。

我建议将其拆分为三个正交维度。

### 业务状态

                 SUBMITTED
                     │
                     ▼
                   READY ◄───────────────┐
                     │                   │
                     ▼                   │
                 EXECUTING ─────────► WAITING
                     │
                     ▼
                 FINALIZING
                     │
          ┌──────────┼──────────┐
          ▼          ▼          ▼
      SUCCEEDED    FAILED    CANCELLED

这里简化了部分转换，所有非终态都需要明确合法的取消及失败出口。

### 等待原因

HUMAN_APPROVAL
USER_INPUT
CHILDREN
TIMER
EXTERNAL_EVENT
UNCERTAIN_EFFECT

### 执行阶段

PREPARING
MODEL_INFERENCE
TOOL_EXECUTION
CHECKPOINTING
DELIVERING

执行阶段可以作为观察信息，用于 SSE 和运行详情展示。

恢复决策依据持久化业务状态、检查点及外部操作记录，不依赖展示阶段。

超时可以统一表达为失败或取消的具体原因，是否继续保留外部 timed_out 状态由 API 契约决定。

———

## 4.3 每一次状态变化都经过唯一写入口

建议将当前散落的运行更新收敛为少量明确命令。

submit_run()
claim_attempt()
commit_step()
suspend_run()
resume_run()
request_cancel()
release_attempt()
finalize_run()

禁止一般业务模块直接更新：

AgentRun.state
AgentRun.worker_id
AgentRun.checkpoint_id
AgentRun.lease_epoch
AgentRun.active_thread_id
AgentRun.finished_at

每个命令内部负责：

- 校验合法状态转换。
- 校验当前执行权。
- 修改业务状态。
- 保存必要的执行记录。
- 维护同一事务内必须一致的数据。
- 登记提交后通知。

这不需要引入通用状态机框架。

在有限状态下，一份显式转换规则和几个领域函数比通用框架更容易维护。

———

## 4.4 将终态提交独立为核心领域操作

当前 complete_run()、complete_expired_run()、finalize_run() 之间的职责应该重新划分。

建议定义明确的最终结果。

FinalResult
    ├── answer
    ├── final_checkpoint
    ├── resolved_actions
    ├── deliverables
    ├── unresolved_effects
    ├── completion_evidence
    └── usage

一份最终结果需要经过以下过程。

生成候选回答
      ↓
完成条件检查
      ↓
确认工具调用状态
      ↓
准备正式交付物
      ↓
构建 FinalResult
      ↓
原子提交最终结果
      ↓
提交后通知与派生处理

Worker 故障恢复也必须遵守这套流程。

对于已经生成模型回答、尚未完成交付的任务，恢复时继续完成交付。对于审批结果尚未确认的任务，恢复时继续等待。

任何一段模型输出都不能单独充当任务已经完成的证据。

———

# 五、重构 Harness

## 5.1 Harness 应该表达什么

我倾向于把 Harness 收敛为一个具有明确输入与输出的执行决策组件。

ExecutionContext
        +
Checkpoint
        +
ExternalObservations
        │
        ▼
     Harness
        │
        ▼
    StepDecision

它需要回答的核心问题，是基于当前状态和已获得的观察结果，接下来应该做什么。

允许的决策类型可以收敛为：

RequestModel
InvokeTools
WaitForInput
WaitForChildren
ProposeCompletion
Abort

实际模型请求可以继续由 Pydantic AI 驱动，原生 Agent Loop 和工具 Schema 也可以继续保留。

但 SDK 的内部执行节点不宜继续承担系统持久化协议。

目前 app/services/harness/loop.py:1570 已经直接访问 SDK 的 _next_node。这种连接使应用执行语义容易受到 SDK 内部升级影响。

建议将这些 SDK 相关细节限定在一个明确的适配边界中。

———

## 5.2 Harness 内部只保留四类核心职责

| 组件 | 责任 |
|---|---|
| ContextBuilder | 从明确的数据来源构造模型输入 |
| AgentDriver | 驱动 Pydantic AI，统一模型交互 |
| DecisionPolicy | 判断预算、停滞、委派及完成条件 |
| StateCodec | 序列化与恢复必要的推理状态 |

模型网关、工具执行、审批事务、Worker 认领、沙箱创建和 API 通知交给对应模块。

Harness 内部应避免直接依赖：

FastAPI Request
StreamingResponse
Redis Client
SandboxLease
WorkerHeartbeat
AutomationDispatch
CollabSpace
ProjectFile

即使底层实现依然通过 SQLAlchemy 加载必要信息，也应该先转换为有限的运行输入。

———

## 5.3 上下文构建应当建立严格的数据来源层级

当前项目已经具备许多上下文来源。

- 系统指令。
- Agent 配置。
- 历史消息。
- 会话摘要。
- 项目说明。
- 空间黑板。
- 长期记忆。
- Skill。
- 工具描述。
- 文件索引。
- 子 Agent 汇报。
- Steering。
- Inbox。

继续依靠不同模块往 Prompt 中拼接文本，会使上下文预算、优先级、来源真实性和恢复一致性越来越难控制。

建议建立分层的 Context Envelope。

| 层级 | 内容 | 特性 |
|---|---|---|
| L0 | 系统约束、运行权限、能力限制 | 不可由普通上下文覆盖 |
| L1 | 当前任务、用户明确要求 | 当前目标权威来源 |
| L2 | 必要历史及执行结果 | 确保协议连续 |
| L3 | 项目、空间、当前工作状态 | 动态刷新 |
| L4 | Skill、记忆、检索结果 | 按需召回 |
| L5 | 可选参考材料 | 可裁剪 |

每个上下文片段携带来源、优先级、可信类别、预算、版本及有效范围。

最终由一个统一的 ContextBuilder 完成预算分配和模型请求构造。

尤其需要明确区分：

- 领域事实与模型生成摘要。
- 已提交的历史与正在执行的消息。
- 用户指令与外部文件中的文字内容。
- 可用于推理的信息与真正授予的执行权限。

记忆、Skill 和 MCP 返回的文本都不具备修改运行权限的能力。

———

## 5.4 重新定义 Checkpoint

检查点应该保存恢复执行所需的最小充分状态。

建议包括：

Checkpoint
    ├── execution_cursor
    ├── message_references
    ├── pending_invocations
    ├── pending_wait
    ├── accepted_input_cursor
    ├── runtime_state
    ├── budget_state
    └── schema_version

必须能根据检查点确定下一项合法动作。

例如：

| 执行位置 | 恢复行为 |
|---|---|
| 模型调用前 | 重新准备模型请求 |
| 模型返回工具调用后 | 查询工具 Invocation 状态 |
| 工具已执行并确认 | 复用结果 |
| 工具执行结果未知 | 进行核对或等待人工确认 |
| 等待审批 | 保持等待 |
| 候选终态 | 继续完成条件校验 |
| 已提交终态 | 返回现有结果 |

当前通过最后一条消息类型、node_name 字符串、pending_interrupt_json 空值及工具调用计数进行推断的逻辑，应逐步退出。

这样也能减少 reconcile_checkpoint() 中不断增加的特殊分支。

———

# 六、权限架构需要从根本上重新设计

我认为这是整个系统中第二重要的重构方向。

## 6.1 先区分六个容易混淆的概念

| 概念 | 回答的问题 |
|---|---|
| Authentication | 当前是谁 |
| Authorization | 这个身份具备哪些权限 |
| Delegation | Agent 能够代表谁执行 |
| Capability | 当前可以使用什么能力 |
| Approval | 特定动作是否得到确认 |
| Isolation | 底层环境实际允许什么操作 |

当前很多系统都会将这些概念压缩成一个访问等级。

例如：

read_only
controlled_write
full_access

这类标记适合产品层展示，也适合作为策略模板，但难以完整表达企业 Agent 的实际能力边界。

一个用户可能同时拥有：

- 读取项目文档的能力。
- 在临时沙箱执行 Python 的能力。
- 修改本轮工作区文件的能力。
- 生成正式交付物的能力。
- 查询企业 MCP 数据的能力。
- 提交企业业务变更前必须人工审批的限制。
- 完全禁止访问外部网络的限制。

这些能力天然具有多个维度。

———

## 6.2 引入明确的执行身份

建议统一定义 ExecutionPrincipal。

ExecutionPrincipal
    ├── tenant_id
    ├── initiating_actor
    ├── effective_subject
    ├── agent_identity
    ├── delegation_chain
    ├── execution_origin
    └── resource_scope

例如，用户 A 在空间中触发由用户 B 配置的群助手，该助手又委派给用户 C 发布的专职 Agent。

此时至少存在四种不同的身份：

请求发起人      A
助手配置所有者  B
子 Agent 发布者 C
实际业务执行者  当前委托关系确定的主体

不应该默认使用某一个 owner_id 替代所有角色。

每一次执行应该能够解释：

- 谁发起。
- 谁授权。
- 使用谁的凭据。
- 操作什么资源。
- 最终由谁承担审计责任。

———

## 6.3 从访问等级转向具体能力

建议将权限表示为资源、操作和约束。

Capability
    ├── resource
    ├── operation
    └── constraints

举例：

| 资源 | 操作 | 约束 |
|---|---|---|
| Workspace | Read | 当前项目 |
| Workspace | Write | 当前运行专属目录 |
| Sandbox | Execute | 禁止网络、限制 CPU |
| Artifact | Publish | 单文件大小、总配额 |
| MCP | Invoke | 指定连接及已授权工具 |
| Agent | Delegate | 指定目标及预算 |
| Memory | Read | 指定租户和范围 |
| Automation | Create | 需要人工确认 |

这样，一个有权执行 Python 的 Agent 并不天然拥有修改项目文件、访问外部网络或调用所有 MCP 工具的能力。

### 权限生效原则

有效能力
    =
平台安全上限
    ∩
租户策略
    ∩
执行主体授权
    ∩
Agent 可用能力
    ∩
当前任务约束
    ∩
委托范围
    ∩
当前资源状态

这里的交集是权限约束的概念表达，实际实现可以使用明确的规则与资源过滤。

子代理只能获得父任务允许委托的能力子集。明确配置的独立服务身份需要独立的授权来源及审计记录。

———

## 6.4 统一为一个权限决策入口

建议将散落在工具执行路径上的策略判断收口。

authorize(
    principal,
    action,
    resource,
    execution_context,
    approval_evidence
)

返回有限且明确的决策。

ALLOW
DENY
REQUIRE_APPROVAL

同时附带：

Decision
    ├── reason
    ├── effective_constraints
    ├── policy_revision
    ├── credential_reference
    └── audit_context

各领域依然负责自己资源的事实。

例如：

- MCP 域负责解析连接和凭据状态。
- 项目域负责判断项目有效性。
- 空间域负责成员与授权关系。
- Sandbox 域负责实际资源能力。

最终由统一入口组合这些事实并做决策。

不建议引入通用权限 DSL，也不建议开发一套动态规则编排平台。优先使用明确的 Python 强类型规则。

———

## 6.5 区分权限快照和实时权限

这一点对于长任务尤其重要。

| 信息 | 建议策略 |
|---|---|
| 用户原始输入 | 固化 |
| Agent 系统提示词 | 固化 |
| 模型及运行配置 | 固化或显式版本切换 |
| Skill 内容版本 | 固化 |
| 工具定义及 Schema | 固化 |
| 用户是否仍有效 | 实时复核 |
| 租户成员是否仍有效 | 实时复核 |
| 资源授权是否撤销 | 实时复核 |
| 凭据是否有效 | 使用前复核 |
| 人工批准的动作 | 绑定具体操作身份 |

我建议采用一个明确的规则。

当前任务的权限在执行期间允许收紧，扩大权限需要显式重新授权。

这既保证执行计划的稳定性，也能使权限撤销尽快生效。

———

## 6.6 人工审批不能替代资源授权

当前 app/services/tools/approval.py 中同时存在会话授权、自动化自动批准、工具批准等机制。

建议将审批严格定义为对一个原本允许、但需要确认的动作进行确认。

资源权限不足
    → DENY

资源权限允许，需要人工确认
    → REQUIRE_APPROVAL

资源权限允许，审批证据有效
    → ALLOW

审批证据应绑定：

- 执行主体。
- 目标资源。
- 操作类型。
- 规范化参数摘要。
- 工具定义版本。
- 授权范围。
- 有效期。

恢复执行时再次判断资源授权是否仍然成立。

这样可以显著简化 approved_call_ids、工具名称授权、会话授权、自动审批之间容易产生的歧义。

———

# 七、工具系统应当成为具有明确外部副作用语义的执行层

这是当前系统中一个非常重要、此前容易被低估的抽象缺口。

## 7.1 工具调用具有不同的可靠性要求

当前已有：

class ToolEffect:
    READ
    WRITE

以及：

class RecoveryPolicy:
    SAFE
    IDEMPOTENT
    COMPENSATED
    MANUAL

定义见 app/core/enums/tool.py:9 和 app/core/enums/tool.py:65。

这些概念方向正确，但仍然需要贯穿整个执行周期。

例如：

| 操作 | 实际副作用 | 恢复要求 |
|---|---|---|
| 查询数据库 | 无持久外部写入 | 可以重新执行 |
| 读取文件 | 无持久外部写入 | 可以重新执行 |
| 写入临时工作区 | 受控本地写入 | 可通过工作区版本恢复 |
| 发布文件 | 持久化成果 | 需要幂等身份 |
| 创建子任务 | 改变系统执行结构 | 需要唯一操作身份 |
| 提交业务审批 | 外部持久操作 | 需要结果核对 |
| 发送消息 | 可能不可逆 | 需要谨慎重试 |
| 执行任意代码 | 副作用取决于运行环境 | 需要隔离与明确约束 |

仅划分 READ/WRITE 无法表达全部恢复语义。

建议把工具的固有能力、当前权限要求和恢复策略分别定义。

———

## 7.2 引入 Invocation 作为外部操作的权威记录

这是我会优先考虑增加的持久化抽象。

当前 app/models/run.py:208 已有事件和 tool_call_id，能够记录工具执行过程。但事件更多承担观察、展示和回放职责。

系统还需要准确回答某一次具体外部操作是否已执行以及结果是否可以确定。

Invocation
    ├── invocation_id
    ├── run_id
    ├── step_id
    ├── operation_identity
    ├── argument_digest
    ├── effect
    ├── recovery_policy
    ├── authorization_evidence
    ├── state
    └── result_reference

生命周期如下。

PREPARED
    │
    ├── REJECTED
    │
    ├── WAITING_APPROVAL
    │
    ▼
AUTHORIZED
    │
    ▼
DISPATCHING
    │
    ├── SUCCEEDED
    ├── FAILED
    └── UNKNOWN

其中最重要的是 UNKNOWN。

一个工具请求已经发送，远端可能已经执行成功，但 Worker 在接收结果之前崩溃。

系统此时无法证明成功，也无法证明失败。

这种不确定性必须被真实记录。

———

## 7.3 明确系统可以提供怎样的执行保证

我不会要求所有外部工具都具备 Exactly Once 语义。

对于不存在事务协议、幂等支持或结果查询能力的第三方系统，这个承诺无法可靠兑现。

可以提供的保证如下。

| 操作类型 | 执行保证 |
|---|---|
| 纯计算、无副作用读取 | 允许安全重放 |
| 本地数据库操作 | 事务与唯一约束 |
| 支持幂等键的外部操作 | 稳定操作身份与重复请求收敛 |
| 支持查询结果的外部操作 | 优先核对，再决定重试 |
| 无法确定结果的不可逆操作 | 保持 UNKNOWN，等待处理 |

这套定义可以取代当前部分根据最后一条工具消息、调用次数和异常类型推断恢复策略的逻辑。

———

## 7.4 重新拆解 ToolSpec

建议将目前接近 30 个字段的 ToolSpec 拆成三个概念。

ToolDefinition
    name
    schema
    description
    operation
    effect
    recovery

ToolBinding
    definition
    resource
    credential_reference
    constraints

AuthorizedInvocation
    invocation_id
    principal
    action
    verified_binding
    execution_budget

工具实现获得已验证的执行上下文。

工具自身不必反复理解租户、空间、会话、审批、Agent 发布、委派来源等上层概念。

这样可以逐步删除大量 policy_verified、write_blocked、respects_access_tier 一类将策略结果传递到各层的组合标志。

———

# 八、重新设计 Sandbox 与 Workspace

## 8.1 工作数据和计算实例必须彻底分离

当前项目已经在 d380d0e 中开始拆分存储与计算，这是正确方向。

但现有 app/services/sandbox/contract.py:201 的 SandboxInstance 仍然包含执行、文件读写、输入挂载、Skill 管理、快照导入导出和资源续期等大量职责。

我建议进一步拆分为四个独立对象。

| 对象 | 责任 |
|---|---|
| Workspace | 持久工作数据及版本 |
| ComputeInstance | 计算资源与进程 |
| MountPlan | 当前执行实际可见的数据 |
| ArtifactStore | 正式成果存储 |

目标结构如下。

                     Workspace
                         │
                 Workspace Revision
                         │
                 ┌───────▼────────┐
                 │   Mount Plan   │
                 └───────┬────────┘
                         │
          ┌──────────────▼──────────────┐
          │       Compute Instance      │
          │                             │
          │  /input       只读输入       │
          │  /skills      只读技能       │
          │  /workspace   工作数据       │
          │  /tmp         临时数据       │
          └──────────────┬──────────────┘
                         │
                  Publish / Commit
                         │
                  Artifact Store

一个计算实例随时可以销毁。

用户持久数据不应以存活容器为唯一载体。

———

## 8.2 将计算实例视为可替换资源

建议 Sandbox Compute 只暴露少量接口。

provision()
execute()
cancel()
inspect()
destroy()

容器复用、预热池、TTL、连接重建、环境初始化都属于计算后端内部优化。

Harness 不需要感知：

- 当前用的是 bwrap 还是 OpenSandbox。
- 容器是否刚刚创建。
- 是否来自预热池。
- 处于休眠恢复还是重新连接。
- 远端资源 ID 是多少。

上层只获取受约束的计算能力。

如果一次任务只读取 Workspace 中已有文件，便不必为了文件读取启动计算实例。

———

## 8.3 重新定义共享工作区的默认行为

这是我会主动挑战近期已有设计的地方。

fd61e71 引入默认共享工作区，在多个 Agent 需要共同处理文件时有明显使用价值。

但共享可写工作区也引入了以下问题。

- 多个子代理修改同一个文件。
- 父任务读取子任务尚未完成的内容。
- 任务取消后留下部分修改。
- 故障恢复无法确认哪个实例写入了最终内容。
- 并发工具调用产生相互覆盖。
- 沙箱外部文件操作与沙箱内部代码写入无法共享相同的 Python 路径锁。

我更倾向于以下默认策略。

| Agent 类型 | 默认工作区模式 |
|---|---|
| 主 Agent | 本任务可写工作区 |
| 分析型子 Agent | 父工作区只读视图 |
| 生成型子 Agent | 独立可写目录或工作区 |
| 批处理子 Agent | 每项独立输出范围 |
| 明确需要协作写入的任务 | 显式共享写入范围 |

子 Agent 通过明确的文件提交动作向父任务交付结果。

Parent Workspace
      │
      ├── Readonly View ── Agent A
      │
      ├── Private Output ─ Agent B ──┐
      │                              │
      └── Private Output ─ Agent C ──┤
                                     ▼
                              Validate / Merge
                                     │
                              Parent Workspace

第一阶段可以使用独立目录和明确输出清单实现，不需要立即开发复杂的写时复制文件系统。

———

## 8.4 取消任务与回退工作区需要不同的语义

用户停止执行和撤销历史对话，是两个不同的操作。

建议明确提供以下内部语义。

| 操作 | 执行影响 | 数据影响 |
|---|---|---|
| Cancel | 停止后续执行 | 已完成的修改保留并记录 |
| Rewind | 回退会话历史 | 根据明确的数据策略处理 |
| Discard | 放弃未提交工作区修改 | 删除对应临时修改 |
| Publish | 发布正式成果 | 创建不可变 Artifact |
| Restore | 恢复已保存工作区版本 | 创建新的可写版本 |

当前 app/services/sessions/service.py:1465 已明确回退保留 S3 产物和工作区。

这一行为可以作为当前产品契约继续保留，但应将其建模为显式的历史回退策略，避免未来开发人员误认为对话状态与工作区状态具有天然一致性。

———

## 8.5 限制最终必须由底层环境执行

权限决策决定允许哪些能力。

实际 Sandbox 后端负责强制执行相应约束。

例如：

- 只读挂载。
- 可写目录范围。
- 网络策略。
- CPU 与内存限制。
- 执行时间。
- 临时存储容量。
- 进程及后台任务生命周期。

后端如果无法提供所要求的隔离保证，应拒绝对应计算任务，或者选择能够满足要求的后端。

db7cfa8 对只读工作区与后台 Shell 的修正说明，这一方向已经开始落地。接下来应将不同后端的能力完整描述为可验证的资源契约。

———

# 九、重新设计 Worker 与调度机制

## 9.1 Worker 应当只负责执行资源管理

建议将 Worker 收敛为以下循环。

获取可执行任务
       ↓
申请执行容量
       ↓
认领 Attempt
       ↓
加载 Runtime
       ↓
执行至一个合法让出点
       ↓
提交进度
       ↓
释放容量

合法让出点包括：

- 任务完成。
- 等待人工批准。
- 等待子任务。
- 等待定时器。
- 等待外部事件。
- 进入排空过程。
- 遇到可恢复故障。
- 收到取消请求。

Worker 不应该自行判断模型回答是否完整，也不应该根据业务消息内容决定某个任务是否成功。

执行器只需要向 Runtime 报告执行条件和基础设施观察结果。

———

## 9.2 分离三个不同层次的存活状态

当前的 Worker 心跳、Run 心跳、lease epoch、取消轮询和 sandbox lease 有不同作用，需要进一步明确。

| 层级 | 权威判断 | 目的 |
|---|---|---|
| Worker 存活 | Worker heartbeat | 判断执行节点是否仍然可用 |
| Attempt 执行权 | 当前执行世代 | 判断谁有权推进 Run |
| Sandbox 存活 | 计算资源租约 | 判断资源是否需要回收 |

Worker 存活不能证明某个任务正在取得进展。

某个任务长时间没有进展，也不能直接证明 Worker 已经失联。

建议分别处理。

Worker 失联
    → Attempt 接管

任务停滞
    → Task watchdog / 预算策略

模型调用超时
    → Provider 调用策略

工具结果不确定
    → Invocation 恢复策略

Sandbox 失联
    → Compute 重新创建

用户取消
    → Supervisor 传播取消

这些故障应该保留不同的业务原因及处理策略。

———

## 9.3 将故障恢复变成显式决策

建议增加纯领域层的恢复决策函数。

RecoveryDecision = decide_recovery(
    run_state,
    checkpoint,
    invocation_states,
    execution_ownership,
    cancellation_state,
    retry_budget
)

返回有限动作。

RESUME
RETRY_STEP
RECONCILE_EFFECT
WAIT_FOR_APPROVAL
CONTINUE_FINALIZATION
CANCEL
FAIL

Worker 不是恢复策略的定义者，只是负责执行已经确定的恢复动作。

这样可以将目前分散在以下位置的逻辑统一起来：

- app/services/worker/maintenance.py:95
- app/services/runs/lifecycle.py:1545
- app/services/harness/engine.py:593
- app/services/harness/engine.py:677
- app/services/harness/context.py:649

建议将恢复规则做成可独立测试的决策矩阵。绝大部分组合不需要启动 Worker 或模型服务即可验证。

———

## 9.4 统一资源预算

目前存在多层资源限制。

- Worker 最大并发。
- 租户并发。
- 用户并发。
- 模型并发。
- Provider 并发。
- 工具并发。
- 子代理并发。
- 沙箱容量。
- 自动化并发。
- Token 和执行时间上限。

所有限制都具有实际价值，但不应该各自形成独立的排队体系。

建议将其归纳为两类。

### Admission Budget

决定任务是否可以进入当前执行阶段。

Worker slots
Tenant slots
Agent slots
Sandbox slots
Provider slots

### Consumption Budget

决定一个业务任务累计允许消耗多少资源。

Total model calls
Total tool calls
Total tokens
Total elapsed time
Total child tasks
Total artifact bytes

并发容量在等待期间可以释放，累计预算则需要跟随整个 Run 及其子任务持续存在，故障重试不能自动重置。

特别需要避免以下资源依赖。

父任务占据 Worker 槽位等待子任务
子任务等待 Worker 槽位
所有 Worker 槽位均被父任务占用

父任务等待子任务时，应转换为明确的等待状态并释放执行容量。

———

# 十、多 Agent 架构应统一为任务监督树

## 10.1 子 Agent 就是具有父子关系的 Run

当前已经存在：

- delegate_to_agent
- map_subagents
- await_subagents
- 追问子任务。
- 前台与后台委派。
- Handoff。
- Inbox。
- Blackboard。
- DAG。
- 会话级取消。

这些业务能力应共享相同的底层执行语义。

Root Run
    │
    ├── Child Run A
    │       ├── Child Run A1
    │       └── Child Run A2
    │
    ├── Child Run B
    │
    └── Child Run C

每一个节点都是正常的 Run，拥有同一套执行、授权、审批、恢复和交付机制。

额外需要描述的是节点之间的关系。

RunRelationship
    parent
    child
    completion_dependency
    cancellation_propagation
    delegated_capabilities
    allocated_budget
    workspace_access

其中关系类型决定父任务是否需要等待、取消是否传播以及结果如何交付。

———

## 10.2 将多 Agent 编排语义收敛

| 当前能力 | 建议的底层语义 |
|---|---|
| Delegate | 创建受监督子 Run |
| Map | 按并发窗口创建子 Run |
| Await | 等待指定子 Run 满足条件 |
| Background | 父任务完成不依赖子 Run |
| Handoff | 将后续执行责任转移到新的 Run |
| Follow-up | 在已有子线程创建下一轮 Run |
| DAG | 子任务创建与完成依赖 |
| Inbox | 持久化输入或结果事件 |
| Blackboard | 多个业务事实形成的只读投影 |

这样可以避免不同编排工具分别维护自己的取消、重试、预算和状态判断逻辑。

尤其是 DAG 和批处理，它们应该负责描述依赖及分批策略，实际执行复用同一个 Run 生命周期。

———

## 10.3 取消语义按世代传播

当前项目已经引入 cancel_epoch，但部分实际判断仍主要依赖 cancelled_at 和运行创建时间。

相关位置包括：

- app/services/sessions/service.py:1175
- app/services/sessions/inbox.py:123
- app/services/sessions/delegation.py:1238
- app/services/sessions/delegation.py:1627

建议将世代作为取消一致性的权威依据。

会话当前监督世代 = 8

子任务创建于世代 8
异步回调创建于世代 8
待处理唤醒创建于世代 8

用户执行停止
监督世代变成 9

世代 8 的迟到唤醒不再推进新任务
世代 9 的用户新输入正常执行

时间戳继续承担审计和展示作用。

取消命令应持久化，Worker 取消通知可以丢失后重新发现，迟到的后台结果不能重新激活已经取消的执行链。

———

# 十一、重新梳理数据权威来源

当前项目最容易继续膨胀的另一个原因，是同一个业务事实会出现在多个位置。

建议建立以下权威来源。

| 数据 | 权威来源 | 派生数据 |
|---|---|---|
| 运行状态 | Run | SSE、运行列表、黑板 |
| 执行归属 | Attempt | Worker 活跃数、监控 |
| 推理进度 | Checkpoint | 回放、调试视图 |
| 工具执行事实 | Invocation | 工具活动事件、摘要 |
| 正式回答 | FinalResult | 消息列表、预览 |
| 当前会话历史 | Thread 提交指针 | 会话消息页、摘要 |
| 共享工作数据 | Workspace | Sandbox 挂载 |
| 文件交付 | Artifact | 项目文件、群文件索引 |
| 记忆条目 | MemoryItem | 向量与全文投影 |
| 授权 | ResourceGrant 与资源策略 | UI 可用状态、工具列表 |

一个派生数据的基本判断标准，是删除它后能否由权威来源重新构建。

如果不能重新构建，它就可能实际承担了未声明的权威职责。

———

## 11.1 明确三类数据

### 强一致业务状态

必须在数据库事务内保持一致。

例如：

- Run 状态。
- Attempt 归属。
- 检查点引用。
- 审批决议。
- 工具调用执行记录。
- 正式结果。

### 可重建派生状态

允许最终一致。

例如：

- 黑板。
- 会话摘要。
- 记忆索引。
- 运行预览。
- 文件变更摘要。
- 统计指标。

### 短暂输送状态

允许丢失，并由前两类数据恢复。

例如：

- Redis 唤醒。
- 流式 token。
- SSE 连接。
- 本地通知。
- 运行时缓存。

### 对 SSE 的具体建议

将 SSE 定义为权威状态及增量事件的传输适配器。

它不应该参与运行生命周期决策，也不应该在自身的订阅状态中隐藏必须持久化的业务事实。

———

# 十二、现阶段应该主动删除和收缩的架构

既然本轮目标是底层整理，我会明确要求每一次重构都说明能够删除哪些已有复杂度。

| 当前结构 | 处理建议 |
|---|---|
| 正常完成与故障补偿双轨 | 合并为唯一终态提交内核 |
| 旧逐 Run 心跳接口 | 明确独立执行场景后清理 |
| 依赖消息尾部特征推断恢复位置 | 替换为显式执行游标 |
| 按工具类型分散的权限判断 | 收敛到统一授权决策 |
| 不断扩展的 ToolSpec 布尔标志 | 分离定义、绑定、授权结果 |
| 多处子代理槽位键与预算计算 | 提取唯一计算规则 |
| API、Worker 重复插件注册 | 统一装配入口 |
| 大量进程级可变全局注册表 | 优先显式构造、启动后冻结 |
| 领域函数直接触发 Redis 通知 | 收口到提交后发送 |
| 沙箱实例同时承担持久化工作空间 | 拆分工作数据与计算资源 |
| 多种运行耗尽及失败推断 | 统一失败分类和恢复决策 |
| 业务域直接更新 Run 状态 | 统一生命周期命令 |
| 重复的上下文拼接及手工预算 | 统一 ContextBuilder |

我也会暂时避免以下方向：

- 微服务拆分。
- 新增消息队列基础设施。
- 引入通用工作流编排引擎。
- 全量事件溯源。
- 通用策略 DSL。
- 为每个领域增加 Repository、Manager、Facade 多层包装。
- 同时长期维护新旧两套运行内核。
- 单纯为满足文件行数指标拆出大量辅助文件。

这些手段都可能继续增加当前阶段的横向复杂度。

———

# 十三、建议的代码结构

以下是建议的目标职责划分，具体目录可以结合现有依赖边界调整。

app/
├── api/
│   └── v2/
│
├── core/
│   ├── config.py
│   ├── tenant.py
│   ├── security.py
│   └── ...
│
├── db/
├── models/
├── schemas/
│
├── services/
│   │
│   ├── runtime/
│   │   ├── contracts.py
│   │   ├── lifecycle.py
│   │   ├── attempts.py
│   │   ├── steps.py
│   │   ├── recovery.py
│   │   ├── supervision.py
│   │   └── finalization.py
│   │
│   ├── harness/
│   │   ├── driver.py
│   │   ├── context.py
│   │   ├── decisions.py
│   │   ├── state.py
│   │   └── prompts.py
│   │
│   ├── auth/
│   │   ├── identity.py
│   │   ├── grants.py
│   │   ├── delegation.py
│   │   ├── authorization.py
│   │   └── approvals.py
│   │
│   ├── tools/
│   │   ├── definitions.py
│   │   ├── bindings.py
│   │   ├── invocation.py
│   │   ├── execution.py
│   │   └── builtin/
│   │
│   ├── sandbox/
│   │   ├── workspace.py
│   │   ├── storage.py
│   │   ├── compute.py
│   │   ├── mounts.py
│   │   ├── lifecycle.py
│   │   └── backends/
│   │
│   ├── worker/
│   │   ├── scheduler.py
│   │   ├── admission.py
│   │   ├── executor.py
│   │   ├── monitor.py
│   │   └── maintenance.py
│   │
│   ├── sessions/
│   ├── spaces/
│   ├── projects/
│   ├── automations/
│   ├── agents/
│   ├── providers/
│   ├── skills/
│   ├── mcp/
│   ├── artifacts/
│   └── memory/
│
├── composition.py
├── main.py
└── worker.py

其中 runtime/ 可以由现有 runs/ 演进而来，无需额外保留一套功能重叠的包。

建议建立单向依赖关系。

业务领域 ────────────► Runtime 契约
                         ▲
                         │
Worker ──────────────► Runtime
                         │
             ┌───────────┼───────────┐
             ▼           ▼           ▼
          Harness    Authorization   Tools
                                      │
                             ┌────────┼────────┐
                             ▼        ▼        ▼
                            MCP    Sandbox   Artifact

Runtime 不直接理解个人会话、空间和项目的特殊业务。

领域差异通过有限、明确的任务输入和完成结果处理表达。对于必须同步参与执行的扩展，采用明确的强类型接口，并由统一组合入口装配。

———

# 十四、怎样实施这次重构

我不建议先进行目录大搬迁，也不建议长期启动一套与现有系统并行运行的 V3 内核。

更可靠的推进方式是按照业务不变量逐个替换核心机制。每完成一个阶段，就删除对应的旧逻辑，保证当前系统始终只有一个权威实现。

## 阶段 0　冻结行为，建立可信基线

目标是确保后续重构有可靠的判断依据。

- 修复当前测试收集错误和两个失败测试。
- 固化关键 API、SSE、工具及审批契约。
- 补齐已复现的六个异常场景。
- 建立真实 PostgreSQL 的关键事务验证。
- 记录现有执行延迟、SQL 数量、快照增长和并发基线。

这一阶段不进行大规模架构调整。

———

## 阶段 1　重建运行生命周期与恢复语义

我建议将这一阶段作为整个架构重构的起点。

主要工作：

1. 分离 Run、Attempt 和 Checkpoint 职责。
2. 收口执行权和状态转换。
3. 定义显式执行游标。
4. 修复快照空值语义。
5. 统一正常完成与故障补偿。
6. 将 Worker 的恢复推断移交 Runtime。
7. 明确取消与执行世代关系。

验收标准包括：

- 任一有效执行节点发生故障都存在确定的恢复行为。
- 旧执行世代无法推进新状态。
- 正常完成和恢复完成产生一致的业务结果。
- 已取消任务不会被旧唤醒重新激活。
- 不依赖模型消息尾部猜测执行阶段。

———

## 阶段 2　重建权限与工具副作用模型

主要工作：

1. 引入明确的执行身份和委托关系。
2. 统一权限决策入口。
3. 收敛 ToolSpec。
4. 建立 Invocation 状态与稳定操作身份。
5. 统一审批证据。
6. 将无法确认的外部操作状态持久化。
7. 收口工具重试与恢复判断。

验收标准包括：

- 每一次敏感操作都能够解释其授权来源。
- 子代理无法超出明确委托的能力范围。
- 已撤销授权在恢复执行时重新判断。
- 不确定的不可逆操作不会被盲目重复。
- 同一操作的正常执行与恢复执行复用同一身份。

———

## 阶段 3　重建 Workspace 与沙箱生命周期

主要工作：

1. 工作数据与计算实例完全分离。
2. 增加明确的 MountPlan。
3. 统一只读、独立写入和共享写入策略。
4. 沙箱创建世代贯穿账本和远端实例。
5. 文件暂存、正式交付及工作区引用分离。
6. 统一过期回收和资源清理。
7. 补齐多副本临时数据隔离。

验收标准包括：

- 删除计算实例不会丢失已经提交的工作数据。
- 旧创建尝试无法清理新实例。
- 不同子任务默认不会产生未声明的写入冲突。
- 已交付 Artifact 具有稳定、可验证的内容身份。

———

## 阶段 4　收口 Harness 与多 Agent 编排

主要工作：

- 将 Harness 收敛为模型驱动和执行决策。
- 分离 ContextBuilder、推理状态和运行决策。
- 保留 Pydantic AI 适配边界。
- 将委派、批处理、等待和转交统一到监督树。
- 统一任务预算与容量准入。
- 拆解长函数中的事务、I/O 和决策职责。

这一阶段应以实际删除旧逻辑为验收条件。

———

## 阶段 5　收缩派生系统与维护成本

完成以下收尾工作：

- SSE 回放与传输分离。
- 黑板提交后更新。
- 记忆索引目标状态修复。
- 快照 GC 持续推进。
- Agent 和 Skill 数据库分页。
- Provider 安全排空。
- 插件集中装配与冻结。
- 历史 API 和重复实现清理。
- 迁移与运维文档重新对齐。

这些工作可以在核心契约稳定后开展，减少重复返工。

———

# 十五、如何判断这次架构整理是否真正成功

我会使用以下十条不变量作为最终验收标准。

| 编号 | 必须长期成立的不变量 |
|---|---|
| 1 | 一个 Run 同一时刻最多存在一个合法的执行世代 |
| 2 | 任意检查点都能够明确指出下一项合法动作 |
| 3 | 任务成功必须经过唯一的业务完成流程 |
| 4 | 每次外部副作用都拥有明确的操作身份和结果状态 |
| 5 | 权限撤销能够影响尚未执行的后续敏感操作 |
| 6 | 子任务不会获得超出合法委托范围的执行能力 |
| 7 | 取消后的旧事件不能重新激活已经停止的执行链 |
| 8 | 计算实例丢失不会导致已提交工作数据丢失 |
| 9 | 可删除的派生数据能够由权威数据重新构建 |
| 10 | 所有后台维护任务都能够在异常对象存在时继续推进 |

还应当满足几个工程层面的目标：

- 新增一种业务触发方式无需修改 Harness 主循环。
- 新增一个 MCP 工具无需修改 Worker。
- 新增一种沙箱后端无需修改权限判断主流程。
- 新增一种审批范围无需增加新的 Run 主状态。
- 新增一种前端事件无需修改任务完成语义。
- 删除某个普通业务扩展不会破坏运行内核。

这些目标比单纯统计代码行数减少了多少更有意义。

———