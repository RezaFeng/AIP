from enum import StrEnum


class RunState(StrEnum):
    QUEUED, RUNNING, INTERRUPTED, CANCEL_REQUESTED = "queued", "running", "interrupted", "cancel_requested"
    COMPLETED, FAILED, CANCELLED, TIMED_OUT = "completed", "failed", "cancelled", "timed_out"


class RunExecutionPhase(StrEnum):
    QUEUED, PREPARING, THINKING, TOOL_EXECUTING, COMPACTING = "queued", "preparing", "thinking", "tool_executing", "compacting"
    WAITING_HUMAN, WAITING_SUBAGENTS, SLEEPING, FINISHING, TERMINAL = "waiting_human", "waiting_subagents", "sleeping", "finishing", "terminal"


class RunTriggerSource(StrEnum):
    USER, DELEGATION, USER_DIRECT = "user", "delegation", "user_direct"
    AMBIENT, HANDOFF, REACTIVE_WAKEUP = "ambient", "handoff", "reactive_wakeup"


class RunExecutionMode(StrEnum):
    SYNC, BACKGROUND = "sync", "background"


class RunTimeoutReason(StrEnum):
    MODEL, EXECUTION, PROVIDER, TOOL = "model_execution_timeout", "execution_timeout", "provider_timeout", "tool_execution_timeout"


class RunRuntimeFailureReason(StrEnum):
    GRAPH_STEP_LIMIT, TOOL_CAPACITY, TOOL = "graph_step_limit_exceeded", "tool_capacity_exceeded", "tool_error"
    MCP_SESSION_LOST, DELEGATION_UNAVAILABLE, DOOM_LOOP = "mcp_session_lost", "delegation_unavailable", "doom_loop_detected"
    ROOT_ACTION_BUDGET_EXHAUSTED, WORKER_RESTARTED = "root_budget_exceeded", "worker_restarted"


class RunModelFailureReason(StrEnum):
    UPSTREAM, NOT_FOUND, AUTHENTICATION, ACCESS_DENIED = "model_error", "model_not_found", "model_authentication", "model_access_denied"
    CONTEXT, EMPTY, SUMMARY, OUTPUT_LIMIT = "context_window_exceeded", "empty_response", "summary_error", "model_output_limit_exceeded"


class RunCallKind(StrEnum):
    SKILL, TOOL, MCP, PLAN = "skill", "tool", "mcp", "plan"


class RunCallFailure(StrEnum):
    TIMEOUT, INVALID_ARGUMENTS, INPUT_REJECTED = "tool_timeout", "invalid_tool_arguments", "script_input_rejected"
    ARTIFACT_UNAVAILABLE, PERMISSION_DENIED, CONNECTION_FAILED = "generated_artifact_unavailable", "permission_denied", "connection_failed"
    AUTHENTICATION_FAILED, RATE_LIMITED, REMOTE_ERROR = "authentication_failed", "rate_limited", "remote_error"
    CONFIGURATION_ERROR, SCRIPT_FAILED, MEMORY_LIMIT = "configuration_error", "script_failed", "sandbox_memory_limit"
    INVALID_OUTPUT, RESPONSE_LIMIT, USER_REJECTED = "invalid_output", "response_limit", "user_rejected"
    TOOL_CHANGED, EXECUTION_ERROR, INTERRUPTED = "tool_changed", "execution_error", "execution_interrupted"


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
    return RUN_FAILURE_MESSAGES.get(failure_code or "", "运行过程中发生未预期异常，请稍后重试")


class RunEventType(StrEnum):
    APPROVAL_POLICY_CHANGED, MCP_APPROVAL_ALLOWED, STATE = "approval_policy_changed", "mcp_approval_allowed", "state"
    TEXT_DELTA, REASONING_DELTA, MODEL_STARTED, MODEL_FINISHED = "text_delta", "reasoning_delta", "model_started", "model_finished"
    DELIVERY_COMPLETED, TOOL_STARTED, TOOL_PROGRESS, TOOL_FAILED = "delivery_completed", "tool_started", "tool_progress", "tool_failed"
    TASK_LIST_UPDATED, ARTIFACT_PUBLISHED, USER_STEERING = "task_list_updated", "artifact_published", "user_steering"


class InterruptKind(StrEnum):
    TOOL_APPROVAL, TOOL_RECONCILIATION, USER_QUESTION = "tool_approval", "tool_reconciliation", "user_question"
    DELEGATION, TIMER, EXTERNAL_EVENT, STAGNATION_ALERT = "delegation", "timer", "external_event", "stagnation_alert"


class InterruptState(StrEnum):
    PENDING, RESOLVED, CANCELLED, EXPIRED = "pending", "resolved", "cancelled", "expired"


class InterruptDecision(StrEnum):
    APPROVE, REJECT, REJECT_CONTINUE, STOP, RESOLVE, ANSWER = "approve", "reject", "reject_continue", "stop", "resolve", "answer"


class SessionSubmissionReason(StrEnum):
    REQUEST_CONFLICT, REQUEST_WITHDRAWN, SUBMISSION_CONFLICT = "request_conflict", "request_withdrawn", "submission_conflict"


class TaskIntentKind(StrEnum):
    CONTINUE, START_NEW, RESUME = "continue", "start_new", "resume"


class AgUiConflictReason(StrEnum):
    PROTOCOL_INPUT, HISTORY_MISMATCH, MESSAGE_ID_CONFLICT = "protocol_input", "history_mismatch", "message_id_conflict"


class SessionModelReason(StrEnum):
    UNAVAILABLE, CAPABILITY, CONTEXT = "model_unavailable", "model_capability_mismatch", "model_context_insufficient"
    BUSY, ARCHIVED, VERSION = "session_busy", "session_archived", "session_version_changed"
    SELECTION, THINKING, OUTPUT = "session_model_changed", "model_thinking_mode_unsupported", "model_output_limit_required"


class TaskItemStatus(StrEnum):
    PENDING, IN_PROGRESS, COMPLETED, FAILED, SKIPPED, CANCELLED = "pending", "in_progress", "completed", "failed", "skipped", "cancelled"


class ToolActionState(StrEnum):
    PREPARED, WAITING_APPROVAL, AUTHORIZED, REJECTED = "prepared", "waiting_approval", "authorized", "rejected"
    DISPATCHING, SUCCEEDED, FAILED, UNKNOWN = "dispatching", "succeeded", "failed", "unknown"


class ToolFailureDisposition(StrEnum):
    NOT_SENT, REMOTE_PERSISTENT_FAILURE, UNCERTAIN = "not_sent", "remote_persistent_failure", "uncertain"


class CursorPhase(StrEnum):
    BEFORE_MODEL, TOOL_PLANNED, WAITING, CANDIDATE_OUTPUT, COMPLETED, TERMINAL = (
        "before_model", "tool_planned", "waiting", "candidate_output", "completed", "terminal",
    )
