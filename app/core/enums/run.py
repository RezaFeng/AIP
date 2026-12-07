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


class PlatformRunWindow(StrEnum):
    """平台运行历史支持的统计窗口。"""

    DAY = "24h"
    WEEK = "7d"


class RunModelAttemptStatus(StrEnum):
    """单次模型请求尝试的状态，兼容未记录结果的历史事件。"""

    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"
    UNKNOWN = "unknown"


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
    WORKSPACE_DEPENDENCY_FAILED = "workspace_dependency_failed"
    WORKSPACE_HANDOFF_UNAVAILABLE = "workspace_handoff_unavailable"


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
    KNOWLEDGE = "knowledge"
    MEMORY = "memory"
    MCP = "mcp"
    PLAN = "plan"


class RunCallStatus(StrEnum):
    """调用事件确认的执行状态，终态缺失时不推断执行结果。"""

    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    INTERRUPTED = "interrupted"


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
    RESULT_UNKNOWN = "external_result_unknown"
    INTERRUPTED = "execution_interrupted"


class RunEventType(StrEnum):
    """平台公开运行事件类型。"""

    APPROVAL_POLICY_CHANGED = "approval_policy_changed"
    MCP_APPROVAL_ALLOWED = "mcp_approval_allowed"
    STATE = "state"
    TEXT_DELTA = "text_delta"
    REASONING_DELTA = "reasoning_delta"
    MODEL_STARTED = "model_started"
    MODEL_FINISHED = "model_finished"
    MODEL_ATTEMPT_STARTED = "model_attempt_started"
    MODEL_ATTEMPT_RESPONDING = "model_attempt_responding"
    MODEL_ATTEMPT_FINISHED = "model_attempt_finished"
    DELIVERY_COMPLETED = "delivery_completed"
    TOOL_STARTED = "tool_started"
    TOOL_PROGRESS = "tool_progress"
    TOOL_COMPLETED = "tool_completed"
    TOOL_FAILED = "tool_failed"
    TASK_LIST_UPDATED = "task_list_updated"
    MEMORY_RETRIEVED = "memory_retrieved"
    MEMORY_CONTEXT_PREPARED = "memory_context_prepared"
    MEMORY_AUTO_INJECTED = "memory_auto_injected"
    ARTIFACT_PUBLISHED = "artifact_published"


class RunDiagnosticPhase(StrEnum):
    """从运行状态和当前执行证据推导的公开阶段。"""

    QUEUED = "queued"
    INTERRUPTED = "interrupted"
    WAITING_FOR_MODEL = "waiting_for_model"
    MODEL_RESPONDING = "model_responding"
    EXECUTING_TOOL = "executing_tool"
    CANCELLING = "cancelling"
    EXECUTOR_LEASE_EXPIRED = "executor_lease_expired"
    TERMINAL = "terminal"
    UNKNOWN = "unknown"


class RunDiagnosticReason(StrEnum):
    """首批诊断可以确认的原因。"""

    QUEUE_DEADLINE_REACHED = "queue_deadline_reached"
    LEASE_EXPIRED = "lease_expired"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"


class InterruptKind(StrEnum):
    TOOL_APPROVAL = "tool_approval"
    USER_QUESTION = "user_question"
    DELEGATION = "delegation"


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
    SUBMISSION_CONFLICT = "submission_conflict"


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
