# -*- coding: utf-8 -*-
"""Run 生命周期、审批、调度、调用审计与事件协议枚举。"""

from enum import StrEnum


class RunState(StrEnum):
    """运行任务的持久化状态。"""

    QUEUED = "queued"
    RUNNING = "running"
    INTERRUPTED = "interrupted"
    CANCEL_REQUESTED = "cancel_requested"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMED_OUT = "timed_out"


class RunExecutionPhase(StrEnum):
    """运行任务的细粒度执行阶段投影。"""

    QUEUED = "queued"
    PREPARING = "preparing"
    THINKING = "thinking"
    TOOL_EXECUTING = "tool_executing"
    COMPACTING = "compacting"
    WAITING_HUMAN = "waiting_human"
    WAITING_SUBAGENTS = "waiting_subagents"
    SLEEPING = "sleeping"
    FINISHING = "finishing"
    TERMINAL = "terminal"


class RunTriggerSource(StrEnum):
    """运行发起源：主会话用户输入、主控委派、用户直聊子代理、协作空间主动观察、专职智能体受控转交或收件箱响应式唤醒。"""

    USER = "user"
    DELEGATION = "delegation"
    USER_DIRECT = "user_direct"
    AMBIENT = "ambient"
    HANDOFF = "handoff"
    REACTIVE_WAKEUP = "reactive_wakeup"


class RunExecutionMode(StrEnum):
    """子代理执行编排模式：随父轮次同步或独立后台异步。"""

    SYNC = "sync"
    BACKGROUND = "background"


class RunTimeoutReason(StrEnum):
    """运行超时的机器可读原因，区分上游请求与执行预算。"""

    MODEL = "model_execution_timeout"
    EXECUTION = "execution_timeout"
    PROVIDER = "provider_timeout"
    TOOL = "tool_execution_timeout"


class RunRuntimeFailureReason(StrEnum):
    """运行编排失败的机器可读原因。"""

    GRAPH_STEP_LIMIT = "graph_step_limit_exceeded"
    TOOL_CAPACITY = "tool_capacity_exceeded"
    TOOL = "tool_error"
    MCP_SESSION_LOST = "mcp_session_lost"
    DELEGATION_UNAVAILABLE = "delegation_unavailable"
    DOOM_LOOP = "doom_loop_detected"
    ROOT_ACTION_BUDGET_EXHAUSTED = "root_budget_exceeded"
    WORKER_RESTARTED = "worker_restarted"


class RunModelFailureReason(StrEnum):
    """模型生成失败的机器可读原因。"""

    UPSTREAM = "model_error"
    NOT_FOUND = "model_not_found"
    AUTHENTICATION = "model_authentication"
    ACCESS_DENIED = "model_access_denied"
    CONTEXT = "context_window_exceeded"
    EMPTY = "empty_response"
    SUMMARY = "summary_error"
    OUTPUT_LIMIT = "model_output_limit_exceeded"


class RunCallKind(StrEnum):
    """公开调用摘要的资源类型。"""

    SKILL = "skill"
    TOOL = "tool"
    MCP = "mcp"
    PLAN = "plan"


class RunCallFailure(StrEnum):
    """调用公开失败原因，只允许受控类别进入事件与会话页面。"""

    TIMEOUT = "tool_timeout"
    INVALID_ARGUMENTS = "invalid_tool_arguments"
    INPUT_REJECTED = "script_input_rejected"
    ARTIFACT_UNAVAILABLE = "generated_artifact_unavailable"
    PERMISSION_DENIED = "permission_denied"
    CONNECTION_FAILED = "connection_failed"
    AUTHENTICATION_FAILED = "authentication_failed"
    RATE_LIMITED = "rate_limited"
    REMOTE_ERROR = "remote_error"
    CONFIGURATION_ERROR = "configuration_error"
    SCRIPT_FAILED = "script_failed"
    MEMORY_LIMIT = "sandbox_memory_limit"
    INVALID_OUTPUT = "invalid_output"
    RESPONSE_LIMIT = "response_limit"
    USER_REJECTED = "user_rejected"
    TOOL_CHANGED = "tool_changed"
    EXECUTION_ERROR = "execution_error"
    INTERRUPTED = "execution_interrupted"


FAILURE_MESSAGES: dict[RunCallFailure, str] = {
    RunCallFailure.USER_REJECTED: "用户拒绝了本次操作，工具未执行；已完成的操作不会回滚。",
    RunCallFailure.TIMEOUT: "调用超过单次执行时限，请检查工具或 MCP 的响应时间与超时设置。",
    RunCallFailure.INVALID_ARGUMENTS: "调用参数不符合工具输入规范，工具未执行；模型可修正参数后再次调用。",
    RunCallFailure.INPUT_REJECTED: "脚本已运行，但主动拒绝了本次输入，请检查输入资料是否完整且符合要求。",
    RunCallFailure.ARTIFACT_UNAVAILABLE: "需要读取的生成文件不可用，可能尚未发布、已过期或已无访问权限。",
    RunCallFailure.PERMISSION_DENIED: "调用被拒绝，请检查当前用户对工具、Skill 或文件的访问权限。",
    RunCallFailure.CONNECTION_FAILED: "无法连接工具服务，请检查服务状态和网络连接。",
    RunCallFailure.AUTHENTICATION_FAILED: "工具服务认证失败或拒绝访问，请检查工具连接配置与凭据。",
    RunCallFailure.RATE_LIMITED: "工具服务触发请求频率限制，请稍后重新提交。",
    RunCallFailure.REMOTE_ERROR: "远端工具服务返回错误，请检查调用参数、工具版本与服务状态。",
    RunCallFailure.CONFIGURATION_ERROR: "脚本依赖环境或沙箱镜像不可用，请检查工具配置并重新准备环境。",
    RunCallFailure.MEMORY_LIMIT: "脚本超过沙箱内存上限，请减少数据量或联系管理员调整额度。",
    RunCallFailure.SCRIPT_FAILED: "脚本进程执行失败，请检查脚本逻辑及所需依赖。",
    RunCallFailure.INVALID_OUTPUT: "脚本返回内容不是有效 JSON，请检查脚本的标准输出格式。",
    RunCallFailure.RESPONSE_LIMIT: "工具返回内容超过允许的大小，请缩小查询范围或减少输出。",
    RunCallFailure.TOOL_CHANGED: "远端 MCP 工具已移除或定义发生变化，请同步发布并确认 Agent 工具版本更新后重新提交。",
    RunCallFailure.EXECUTION_ERROR: "工具执行失败，未提供可安全展示的具体原因，请检查工具配置或联系维护者。",
    RunCallFailure.INTERRUPTED: "调用执行被中断，无法确认最终执行结果，请核实后再决定是否重新提交。",
}


def call_failure_message(code: str | None) -> str:
    return FAILURE_MESSAGES.get(code, "本次调用失败，历史记录未保存具体原因。")


RUN_FAILURE_MESSAGES: dict[str, str] = {
    "runtime_error": "任务执行环境或工具初始化异常，请稍后重试",
    "agent_access_revoked": "目标智能体当前不可用或已失去在当前空间的执行权限",
    "lease_expired": "运行被中断（执行进程失联且超过自动恢复上限），请重新发送",
    "lease_monitor_error": "执行租约监护异常，请稍后重试",
    "cancel_timeout": "任务取消清理超时，已由系统安全终止",
    "user_cancelled": "任务已由用户主动取消",
    "queue_timeout": "任务排队等待超时，请稍后重试",
    "interrupt_expired": "等待人工确认超时已过期，请重新发起请求",
    "interrupt_cancelled": "人工确认已取消，本轮运行已结束",
    "checkpoint_mismatch": "检查点状态不一致，请重新发起任务",
    "checkpoint_error": "检查点读写异常，请重新发起任务",
    "token_usage_unavailable": "模型未返回有效的用量统计，请联系管理员检查配置",
    "attachment_unavailable": "本轮引用的附件不可用或模型不支持该类型附件",
    RunTimeoutReason.PROVIDER.value: "模型供应商响应超时，可稍后重试或切换模型",
    RunTimeoutReason.MODEL.value: "本次模型调用超时，可稍后重试或切换模型",
    RunTimeoutReason.EXECUTION.value: "运行超过执行时限保护，可稍后重试",
    RunTimeoutReason.TOOL.value: "工具调用超时，请稍后重试",
    RunRuntimeFailureReason.GRAPH_STEP_LIMIT.value: "执行步数已达上限，模型可能在重复调用工具",
    RunRuntimeFailureReason.DOOM_LOOP.value: "检测到连续重复调用循环，已自动中止",
    RunRuntimeFailureReason.WORKER_RESTARTED.value: "服务升级或重启导致本次运行中断，已保存中断前进度，请发送「继续」或重新提交",
    RunRuntimeFailureReason.TOOL_CAPACITY.value: "工具并发资源繁忙，排队等待超时",
    RunRuntimeFailureReason.TOOL.value: "工具执行失败，请查看任务过程明细",
    RunRuntimeFailureReason.MCP_SESSION_LOST.value: "与外部连接器的会话已中断，请重试",
    RunRuntimeFailureReason.DELEGATION_UNAVAILABLE.value: "子代理协作上下文不可用，请重试",
    RunModelFailureReason.UPSTREAM.value: "模型请求失败，请稍后重试或切换模型",
    RunModelFailureReason.NOT_FOUND.value: "供应商未找到该模型（404），请联系管理员检查配置",
    RunModelFailureReason.AUTHENTICATION.value: "模型供应商认证失败（401），请联系管理员更新凭据",
    RunModelFailureReason.ACCESS_DENIED.value: "当前凭据无权调用该模型（403），请联系管理员检查授权",
    RunModelFailureReason.CONTEXT.value: "超出模型上下文窗口限制，请精简输入后重试",
    RunModelFailureReason.EMPTY.value: "模型未返回有效正文，请重试或切换模型",
    RunModelFailureReason.SUMMARY.value: "上下文摘要失败，请稍后重试",
    RunModelFailureReason.OUTPUT_LIMIT.value: "模型已达单次输出长度上限，回答可能未完整",
}


def describe_run_failure(failure_code: str | None) -> str:
    """将运行级故障码映射为可安全向终端用户展示的中文说明（SSOT）。"""
    return RUN_FAILURE_MESSAGES.get(failure_code or "", "运行过程中发生未预期异常，请稍后重试")


class RunEventType(StrEnum):
    """平台公开运行事件类型。"""

    APPROVAL_POLICY_CHANGED = "approval_policy_changed"
    MCP_APPROVAL_ALLOWED = "mcp_approval_allowed"
    STATE = "state"
    TEXT_DELTA = "text_delta"
    REASONING_DELTA = "reasoning_delta"
    MODEL_STARTED = "model_started"
    MODEL_FINISHED = "model_finished"
    DELIVERY_COMPLETED = "delivery_completed"
    TOOL_STARTED = "tool_started"
    TOOL_PROGRESS = "tool_progress"
    TOOL_FAILED = "tool_failed"
    TASK_LIST_UPDATED = "task_list_updated"
    ARTIFACT_PUBLISHED = "artifact_published"
    USER_STEERING = "user_steering"


class InterruptKind(StrEnum):
    TOOL_APPROVAL = "tool_approval"
    TOOL_RECONCILIATION = "tool_reconciliation"
    USER_QUESTION = "user_question"
    DELEGATION = "delegation"
    TIMER = "timer"
    EXTERNAL_EVENT = "external_event"
    STAGNATION_ALERT = "stagnation_alert"


class InterruptState(StrEnum):
    """运行中断请求的状态。"""

    PENDING = "pending"
    RESOLVED = "resolved"
    CANCELLED = "cancelled"
    EXPIRED = "expired"


class InterruptDecision(StrEnum):
    """用户提交的中断处置决定。"""

    APPROVE = "approve"
    REJECT = "reject"
    REJECT_CONTINUE = "reject_continue"
    STOP = "stop"
    RESOLVE = "resolve"
    ANSWER = "answer"


class SessionSubmissionReason(StrEnum):
    """会话提交在幂等校验和并发写入时的冲突原因。"""

    REQUEST_CONFLICT = "request_conflict"
    REQUEST_WITHDRAWN = "request_withdrawn"
    SUBMISSION_CONFLICT = "submission_conflict"


class TaskIntentKind(StrEnum):
    """会话提交任务操作意图的规范化类别（唯一派生源）。"""

    CONTINUE = "continue"
    START_NEW = "start_new"
    RESUME = "resume"


class AgUiConflictReason(StrEnum):
    """AG-UI 协议输入与服务器公开历史的冲突原因。"""

    PROTOCOL_INPUT = "protocol_input"
    HISTORY_MISMATCH = "history_mismatch"
    MESSAGE_ID_CONFLICT = "message_id_conflict"


class SessionModelReason(StrEnum):
    """会话模型选择失败的机器可读原因。"""

    UNAVAILABLE = "model_unavailable"
    CAPABILITY = "model_capability_mismatch"
    CONTEXT = "model_context_insufficient"
    BUSY = "session_busy"
    ARCHIVED = "session_archived"
    VERSION = "session_version_changed"
    SELECTION = "session_model_changed"
    THINKING = "model_thinking_mode_unsupported"
    OUTPUT = "model_output_limit_required"


class TaskItemStatus(StrEnum):
    """运行期动态任务清单项状态。"""

    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"
    CANCELLED = "cancelled"


class ToolActionState(StrEnum):
    """有副作用工具操作记录的五边界状态机。"""

    PREPARED = "prepared"
    WAITING_APPROVAL = "waiting_approval"
    AUTHORIZED = "authorized"
    REJECTED = "rejected"
    DISPATCHING = "dispatching"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    UNKNOWN = "unknown"


class ToolFailureDisposition(StrEnum):
    """工具执行失败或异常的副作用归因分类。"""

    NOT_SENT = "not_sent"
    REMOTE_PERSISTENT_FAILURE = "remote_persistent_failure"
    UNCERTAIN = "uncertain"


class CursorPhase(StrEnum):
    """步骤恢复游标阶段，持久化在 RunStepSnapshot.state_json["cursor"] 中。"""

    BEFORE_MODEL = "before_model"
    TOOL_PLANNED = "tool_planned"
    WAITING = "waiting"
    CANDIDATE_OUTPUT = "candidate_output"
    COMPLETED = "completed"
    TERMINAL = "terminal"
