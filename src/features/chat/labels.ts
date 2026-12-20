import type { CallKind, RunState } from '@/api/chat';

export const runStateLabels: Record<RunState, string> = {
  queued: '等待回复',
  running: '思考中',
  interrupted: '等待你的确认',
  cancel_requested: '正在停止',
  completed: '已完成',
  failed: '运行失败',
  cancelled: '已停止',
  timed_out: '已超时',
};

/** 文案与 y-point 自带前端保持一致。 */
const failureLabels: Record<string, string> = {
  runtime_error: '任务执行环境或工具初始化异常，请稍后重试',
  agent_access_revoked: '目标 AI员工当前不可用或已失去在当前空间的执行权限',
  lease_expired: '运行被中断（执行进程失联且超过自动恢复上限），请重新发送',
  lease_monitor_error: '执行租约监护异常，请稍后重试',
  cancel_timeout: '任务取消清理超时，已由系统安全终止',
  user_cancelled: '任务已由用户主动取消',
  queue_timeout: '任务排队等待超时，请稍后重试',
  interrupt_expired: '等待人工确认超时已过期，请重新发起请求',
  interrupt_cancelled: '人工确认已取消，本轮运行已结束',
  request_withdrawn: '该请求已撤回，请重新发起',
  approval_rejected: '你已拒绝本次工具调用，本轮运行已取消',
  approval_expired: '工具审批已过期，请重新发起请求',
  queue_wait_timeout: '任务排队等待超时，请稍后重试',
  provider_timeout: '模型供应商响应超时，可稍后重新发送或切换模型',
  model_execution_timeout: '本次模型调用超时，可稍后重试或切换模型',
  execution_timeout: '运行被时限保护中断，可稍后重试',
  tool_execution_timeout: '工具调用超时，请稍后重试',
  graph_step_limit_exceeded: '执行步数已达上限，模型可能在重复调用工具',
  doom_loop_detected: '检测到连续重复调用循环，已自动中止',
  worker_restarted: '服务升级或重启导致本次运行中断，已保存中断前进度，请发送「继续」或重新提交',
  tool_capacity_exceeded: '单轮工具调用次数超过上限',
  model_output_limit_exceeded: '模型已达到本次输出额度，回答可能未完成',
  empty_response: '模型未返回可展示的正文，请重新发送或切换模型',
  model_error: '模型请求失败，可重新发送或切换模型',
  model_not_found: '供应商未找到该模型（404），请联系管理员修复后重试，或切换模型',
  model_authentication: '模型供应商认证失败（401），请联系管理员更新凭据后重试，或切换模型',
  model_access_denied: '当前凭据无权调用该模型（403），请联系管理员检查授权后重试，或切换模型',
  mcp_session_lost: '与连接器的连接已中断，请重新发送',
  delegation_unavailable: '协作成员上下文不可用，请重试',
  tool_error: '工具执行失败，请展开查看失败的调用',
  summary_error: '上下文摘要失败',
  checkpoint_mismatch: '上一轮中断后，这段对话暂时无法继续，请新建对话',
  attachment_unavailable: '附件不可用',
  artifact_required: '需要文件',
  context_window_exceeded: '超出模型上下文窗口，请精简内容或新建对话',
};

export const failureLabel = (code: string | null | undefined) =>
  (code && failureLabels[code]) || '运行失败';

/** 优先展示标准中文故障说明；若 RUN_ERROR.message 含补充详情则一并返回。 */
export function failureDisplay(
  code: string | null | undefined,
  rawMessage?: string | null,
): { title: string; detail?: string } {
  const mapped = code ? failureLabels[code] : undefined;
  const trimmed = rawMessage?.trim() || undefined;
  if (mapped) {
    return {
      title: mapped,
      detail: trimmed && trimmed !== mapped && trimmed !== code ? trimmed : undefined,
    };
  }
  if (trimmed) return { title: trimmed };
  return { title: '运行失败' };
}

export const callKindLabels: Record<CallKind, string> = {
  skill: '技能',
  tool: '工具',
  plan: '任务规划',
  mcp: '连接器',
};

const builtinToolLabels: Record<string, string> = {
  list_text_artifacts: '查看可读文件',
  read_text_artifact: '读取文件内容',
  list_session_artifacts: '查看会话文件',
  read_generated_artifact: '读取生成的文件',
  create_text_artifact: '生成文本文件',
  create_document_artifact: '生成 Word 文档',
  create_spreadsheet_artifact: '生成 Excel 表格',
  delegate_to_agent: '委派AI员工',
  delegate_subagent: '委派AI员工',
  read_delivery: '读取交付结果',
  load_skill: '加载技能',
  search_skills: '检索技能',
  read_skill_file: '读取技能文件',
  list_skills: '查看技能列表',
  write_todos: '更新任务清单',
  read_todos: '读取任务清单',
  update_task_list: '更新任务清单',
  write_plan: '规划任务清单',
  read_plan: '读取任务清单',
  add_task: '添加任务步骤',
  update_task_status: '更新任务进度',
  update_task_statuses: '批量更新任务进度',
  remove_task: '移除任务步骤',
  ask_user: '向用户确认',
  read_tool_result: '读取工具结果',
  tool_search: '检索工具',
  update_project_instructions: '更新项目指令',
  pin_project_file: '添加到项目共享文件',
  list_workspace_tasks: '查看工作区任务',
  dispatch_workspace_task: '派发工作区任务',
  update_queued_workspace_task: '修改排队任务',
  cancel_workspace_task: '取消工作区任务',
  handoff_to_agent: '转交AI员工',
  list_space_tasks: '查看群任务',
  dispatch_space_task: '派发群任务',
  update_queued_space_task: '修改排队任务',
  cancel_space_task: '取消群任务',
  save_memory: '保存记忆',
  search_memory: '检索记忆',
  sleep_execution: '休眠等待',
  map_subagents: '批量并行委派',
};

/** 内置工具的中文名称；连接器工具的名称由连接目录提供（见 useCallLabel）。 */
export const builtinCallLabel = (name: string): string | undefined => builtinToolLabels[name];
