# -*- coding: utf-8 -*-
"""Stage 4B 验收测试：请求边界单遍 L0-L5 上下文预算装配、权限与摘要复核、冻结输入与步骤提交原子确认。"""

from __future__ import annotations

import json
from pathlib import Path

from pydantic_ai.messages import (
    BinaryContent,
    CompactionPart,
    ModelRequest,
    ModelResponse,
    SystemPromptPart,
    TextPart,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.tools import ToolDefinition
import pytest
from sqlalchemy import select

from app.core.context_budget import (
    ContextBudgetExceededError,
    ContextFragment,
    ContextLayer,
    ContextVisibilityScope,
)
from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.services.harness.context import assemble_model_request_context
from app.services.runtime.execution import execute_text_run
from app.services.runtime.lifecycle import create_run, enqueue_run_steering
from tests.support.models import ScriptedChatModel, extract_all_text
from tests.support.v2 import TestUserSpec, v2_test_env


def test_stage4b_small_window_layer_trim_order_protocol_order_and_no_system_promotion() -> None:
    """小窗口严格按 L5 -> L4 -> 最旧完整 L3 轮次裁剪，保持协议时间顺序且绝不将外部文本升格为系统指令。"""
    base_messages = [
        ModelRequest(parts=[UserPromptPart(content="历史第一轮提问：" + ("旧背景" * 60))]),
        ModelResponse(parts=[TextPart(content="历史第一轮回答：" + ("旧回复" * 60))]),
        ModelRequest(parts=[UserPromptPart(content="历史第二轮提问：" + ("近期背景" * 30))]),
        ModelResponse(parts=[TextPart(content="历史第二轮回答：" + ("近期回复" * 30))]),
        ModelRequest(parts=[UserPromptPart(content="当前核心用户目标：输出执行摘要")]),
        ModelResponse(parts=[ToolCallPart(tool_name="read_doc", args={"id": "doc-1"}, tool_call_id="tc-l2")]),
        ModelRequest(parts=[ToolReturnPart(tool_name="read_doc", content="关键工具结果内容", tool_call_id="tc-l2")]),
    ]
    l4_frag = ContextFragment(
        fragment_id="project:p1:files",
        layer=ContextLayer.L4,
        source_type="project_files",
        content="项目文件列表：spec.md (v3)",
        visibility_scope="project:p1",
        source_version="v3",
    )
    l5_frag = ContextFragment(
        fragment_id="memory:m1",
        layer=ContextLayer.L5,
        source_type="memory",
        content="- (memory_id=m1, r2, user) 偏好详细清单 " + ("补充记忆" * 120),
        visibility_scope="tenant:1",
        source_version="r2",
        source_id="m1",
    )
    dup_l4 = ContextFragment(
        fragment_id="project:p1:files",
        layer=ContextLayer.L4,
        source_type="project_files",
        content="重复片段内容不应再次装入",
        visibility_scope="project:p1",
        source_version="v2",
    )
    assembled = assemble_model_request_context(
        base_messages=base_messages,
        system_prompt="你是严谨助手。",
        tool_definitions=[ToolDefinition(name="read_doc", description="读取文档", parameters_json_schema={"type": "object"})],
        extra_fragments=[l4_frag, dup_l4, l5_frag],
        context_window=900,
        max_output_tokens=200,
        visibility_scope=ContextVisibilityScope(tenant_id=1, project_id="p1"),
        run_id="run-4b-small",
        enforce_window=True,
    )
    # 去重统计精确捕获重复片段
    assert assembled.report.duplicate_count == 1
    dropped_map = {d.fragment_id: d.reason for d in assembled.report.dropped}
    assert dropped_map.get("memory:m1") in ("budget_exceeded", "final_reestimate_exceeded")
    assert dropped_map.get("project:p1:files") == "duplicate"

    # 外部片段绝不升格为 SystemPromptPart
    for msg in assembled.messages:
        if isinstance(msg, ModelRequest):
            assert not any(isinstance(p, SystemPromptPart) for p in msg.parts)

    # L1 当前目标与 L2 完整工具调用/返回对必须完整保留且按协议顺序排列
    full_text = extract_all_text(assembled.messages)
    assert "当前核心用户目标：输出执行摘要" in full_text
    assert "关键工具结果内容" in full_text
    tool_calls = [p.tool_call_id for m in assembled.messages if isinstance(m, ModelResponse) for p in m.parts if isinstance(p, ToolCallPart)]
    tool_returns = [p.tool_call_id for m in assembled.messages if isinstance(m, ModelRequest) for p in m.parts if isinstance(p, ToolReturnPart)]
    assert tool_calls == ["tc-l2"] and tool_returns == ["tc-l2"]

    # 审计日志仅包含层级与脱敏 ID，绝不含原文或敏感文本
    log_json = json.dumps(assembled.report.to_log_dict(), ensure_ascii=False)
    assert "当前核心用户目标" not in log_json
    assert "关键工具结果内容" not in log_json
    assert "project:p1:files" in log_json


def test_stage4b_tool_schema_saturation_large_attachments_and_no_half_tool_call() -> None:
    """覆盖工具 Schema 占满窗口、大附件/多模态图片重估裁剪、以及禁止截断半个工具调用对。"""
    # 1) 工具 Schema 占满窗口 -> 可解释失败
    huge_tools = [
        ToolDefinition(
            name=f"tool_{idx}",
            description="工具详细说明 " + ("参数规范说明" * 40),
            parameters_json_schema={"type": "object", "properties": {f"arg_{j}": {"type": "string"} for j in range(25)}},
        )
        for idx in range(12)
    ]
    with pytest.raises(ContextBudgetExceededError) as exc_tools:
        assemble_model_request_context(
            base_messages=[ModelRequest(parts=[UserPromptPart(content="你好")])],
            system_prompt="系统约束",
            tool_definitions=huge_tools,
            context_window=1024,
            max_output_tokens=256,
            enforce_window=True,
        )
    assert exc_tools.value.report.tool_schema_tokens > 0

    # 2) 大附件（L5）与图片多模态重估：保留主目标和图片估算，裁剪超大 L5 附件
    img_msg = ModelRequest(
        parts=[
            UserPromptPart(
                content=[
                    "请分析这张图表",
                    BinaryContent(data=b"\x89PNG" + (b"0" * 1500), media_type="image/png"),
                ]
            )
        ]
    )
    large_att = ContextFragment(
        fragment_id="attachment:big-1",
        layer=ContextLayer.L5,
        source_type="uploaded_attachment",
        content="超大附件正文：" + ("详细表格数据行" * 500),
        visibility_scope="tenant:1",
        source_version="v1",
    )
    res_img = assemble_model_request_context(
        base_messages=[img_msg],
        system_prompt="简洁分析。",
        extra_fragments=[large_att],
        context_window=2048,
        max_output_tokens=256,
        enforce_window=True,
    )
    assert res_img.report.image_tokens >= 512
    assert any(d.fragment_id == "attachment:big-1" for d in res_img.report.dropped)

    # 3) 超大原子 L2 工具调用对不可拆半 -> 抛出 ContextBudgetExceededError 而非留下半截工具调用
    oversized_l2 = [
        ModelRequest(parts=[UserPromptPart(content="执行查询")]),
        ModelResponse(parts=[ToolCallPart(tool_name="big_tool", args={"q": "x"}, tool_call_id="tc-big")]),
        ModelRequest(parts=[ToolReturnPart(tool_name="big_tool", content="超大结果" * 600, tool_call_id="tc-big")]),
    ]
    with pytest.raises(ContextBudgetExceededError) as exc_l2:
        assemble_model_request_context(
            base_messages=oversized_l2,
            system_prompt="系统约束",
            context_window=1024,
            max_output_tokens=256,
            enforce_window=True,
        )
    assert any(d.reason == "atomic_tool_pair_exceeds_window" for d in exc_l2.value.report.dropped)


def test_stage4b_post_compaction_summary_visibility_recheck_and_mid_run_revocation() -> None:
    """覆盖历史压缩后恢复的摘要权限复核，以及运行中撤权后过滤 L4/L5 片段。"""
    summary_msg = ModelRequest(
        parts=[CompactionPart(content="已压缩历史摘要：涉密项目 Alpha 讨论")],
        metadata={
            "is_summary": True,
            "fragment_id": "summary:alpha-1",
            "visibility_scope": "project:alpha",
            "source_id": "alpha-summary-1",
            "source_version": "c1",
        },
    )
    base_messages = [
        summary_msg,
        ModelRequest(parts=[UserPromptPart(content="继续推进当前任务")]),
    ]
    l4_revoked = ContextFragment(
        fragment_id="project:alpha:files",
        layer=ContextLayer.L4,
        source_type="project_files",
        content="项目 Alpha 机密文件列表",
        visibility_scope="project:alpha",
        source_id="proj-alpha",
    )
    l5_revoked = ContextFragment(
        fragment_id="memory:revoked-1",
        layer=ContextLayer.L5,
        source_type="memory",
        content="- (memory_id=revoked-1, r1, space) 已撤权记忆",
        visibility_scope="tenant:1",
        source_id="revoked-1",
    )
    l5_allowed = ContextFragment(
        fragment_id="memory:ok-2",
        layer=ContextLayer.L5,
        source_type="memory",
        content="- (memory_id=ok-2, r1, user) 仍有效记忆",
        visibility_scope="tenant:1",
        source_id="ok-2",
    )
    revoked_scope = ContextVisibilityScope(
        tenant_id=1,
        user_id=7,
        project_id="beta",
        revoked_source_ids=frozenset({"revoked-1"}),
        revoked_scopes=frozenset({"project:alpha"}),
    )
    assembled = assemble_model_request_context(
        base_messages=base_messages,
        system_prompt="系统约束",
        extra_fragments=[l4_revoked, l5_revoked, l5_allowed],
        context_window=4096,
        visibility_scope=revoked_scope,
        enforce_window=True,
    )
    sent = extract_all_text(assembled.messages)
    assert "涉密项目 Alpha" not in sent
    assert "项目 Alpha 机密文件列表" not in sent
    assert "已撤权记忆" not in sent
    assert "仍有效记忆" in sent
    dropped_reasons = {d.fragment_id: d.reason for d in assembled.report.dropped}
    assert dropped_reasons["summary:alpha-1"] == "visibility_revoked"
    assert dropped_reasons["project:alpha:files"] == "revoked_or_unauthorized"
    assert dropped_reasons["memory:revoked-1"] == "revoked_or_unauthorized"


def test_stage4b_budget_only_acks_actually_delivered_steering_and_inbox() -> None:
    """仅实际装入模型的 steering/inbox ID 进入 delivered_* 集合，受预算裁剪的输入绝不提前确认。"""
    s1 = ContextFragment(
        fragment_id="steer:s1",
        layer=ContextLayer.L1,
        source_type="user_steering",
        content="第一条简短修正",
        source_id="s1",
    )
    s2 = ContextFragment(
        fragment_id="steer:s2",
        layer=ContextLayer.L1,
        source_type="user_steering",
        content="第二条超长修正：" + ("补充要求详情" * 300),
        source_id="s2",
    )
    assembled = assemble_model_request_context(
        base_messages=[ModelRequest(parts=[UserPromptPart(content="主目标")])],
        system_prompt="系统约束",
        steering_fragments=[s1, s2],
        context_window=600,
        max_output_tokens=150,
        enforce_window=True,
    )
    assert assembled.delivered_steer_ids == ["s1"]
    assert any(d.fragment_id == "steer:s2" and d.reason == "budget_exceeded" for d in assembled.report.dropped)


@pytest.mark.anyio
async def test_stage4b_simultaneous_steering_additions_frozen_per_step_and_acked_on_commit(tmp_path: Path) -> None:
    """同时追加两条引导修正：同一步冻结按序注入并在 1C 步骤提交时原子确认，不重复拼入。"""
    async with v2_test_env(tmp_path, users=(TestUserSpec(1, "u-4b", UserRole.USER),)) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="分析报告")
            await enqueue_run_steering(db, run.id, 1, "修正1：优先突出风险项")
            await enqueue_run_steering(db, run.id, 1, "修正2：附带结论摘要")

        model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="已按两条修正完成报告")])])
        finished = await execute_text_run(
            env.sessions,
            run.id,
            model,
            settings=AppSettings(),
        )
        assert finished.state == RunState.COMPLETED
        assert len(model.seen_messages) == 1
        sent = extract_all_text(model.seen_messages[0])
        pos1 = sent.find("修正1：优先突出风险项")
        pos2 = sent.find("修正2：附带结论摘要")
        assert 0 <= pos1 < pos2

        async with env.sessions() as db:
            refreshed = await db.scalar(select(AgentRun).where(AgentRun.id == run.id))
            assert refreshed is not None
            assert list(refreshed.pending_steering_messages or []) == []


def test_stage4b_final_reestimate_shedding_keeps_report_layers_consistent() -> None:
    """最终重估阶段触发 L5/L4 收缩时，report.layers 的 kept_count 与 used_tokens 必须按存活集合重算。"""
    # 故意设置较小的 estimated_tokens，让初始 L4/L5 分配阶段放行，而最终 _build_wire() 重估（含外部上下文包装与真实正文）触发裁剪
    l4_frag = ContextFragment(
        fragment_id="project:oversize:brief",
        layer=ContextLayer.L4,
        source_type="project_context",
        content="项目详情片段：" + ("工程规范与架构约束内容" * 80),
        estimated_tokens=1,
    )
    l5_frag = ContextFragment(
        fragment_id="memory:oversize:1",
        layer=ContextLayer.L5,
        source_type="memory",
        content="补充记忆片段：" + ("历史背景资料" * 80),
        estimated_tokens=1,
    )
    assembled = assemble_model_request_context(
        base_messages=[ModelRequest(parts=[UserPromptPart(content="请给出简短结论")])],
        system_prompt="系统约束",
        extra_fragments=[l4_frag, l5_frag],
        context_window=650,
        max_output_tokens=150,
        enforce_window=True,
    )
    report = assembled.report
    shed_records = [d for d in report.dropped if d.reason == "final_reestimate_exceeded"]
    assert shed_records, f"应触发最终重估收缩，实际 dropped={report.dropped}"
    assert "memory:oversize:1" not in report.kept_fragment_ids
    assert "project:oversize:brief" not in report.kept_fragment_ids
    assert report.layers["L5"].kept_count == 0
    assert report.layers["L5"].used_tokens == 0
    assert report.layers["L5"].dropped_count == 1
    assert report.layers["L4"].kept_count == 0
    assert report.layers["L4"].used_tokens == 0
    assert report.layers["L4"].dropped_count == 1
    assert sum(report.layers[layer].kept_count for layer in ("L1", "L2", "L3", "L4", "L5")) == len(report.kept_fragment_ids)


def test_default_context_window_is_32k_and_strict_protection_enabled_for_unknown_window() -> None:
    """未知窗口模型统一回退保守 32K 基线并默认开启严格窗口保护；充裕时 L4/L5 完整保留，超出 32K 时确定性裁剪。"""
    from app.core.context_budget import DEFAULT_CONTEXT_WINDOW

    assert DEFAULT_CONTEXT_WINDOW == 32_768

    # 构造远超旧 5%/8%/12% 比例上限的 L4（约 6000 tokens）与 L5（约 6000 tokens）片段
    l4_content = "项目架构规范与协作时间线全量记录：" + ("架构约束详情与决策依据。" * 450)
    l5_content = "长期记忆与历史事实全量召回：" + ("历史关键事实与经验结论。" * 450)
    l4_frag = ContextFragment(
        fragment_id="space:s1:timeline:full",
        layer=ContextLayer.L4,
        source_type="collab_space_timeline",
        content=l4_content,
        visibility_scope="space:s1",
        source_version="v1",
    )
    l5_frag = ContextFragment(
        fragment_id="memory:m-full",
        layer=ContextLayer.L5,
        source_type="memory",
        content=l5_content,
        visibility_scope="tenant:1",
        source_version="v1",
        source_id="m-full",
    )

    # 1) 充裕 64k 窗口与未知窗口（统一保守基线 32k，可用输入 ~28.5k > 12k）：L4 与 L5 均应 100% 完整保留，零提前丢弃
    for window in (64_000, None):
        assembled = assemble_model_request_context(
            base_messages=[ModelRequest(parts=[UserPromptPart(content="请综合分析项目历史并输出完整方案")])],
            system_prompt="你是严谨的工程助手。",
            extra_fragments=[l4_frag, l5_frag],
            context_window=window,
            max_output_tokens=4096,
            visibility_scope=ContextVisibilityScope(tenant_id=1, space_id="s1"),
            run_id="run-long-ctx",
        )
        assert assembled.report.dropped == ()
        assert "space:s1:timeline:full" in assembled.report.kept_fragment_ids
        assert "memory:m-full" in assembled.report.kept_fragment_ids
        sent_text = extract_all_text(assembled.messages)
        assert l4_content in sent_text
        assert l5_content in sent_text

    # 1b) 未知窗口（context_window=None）下若 L5 超过 32k 保守基线，默认严格窗口保护必须自动裁剪 L5
    oversized_l5 = ContextFragment(
        fragment_id="memory:m-over-32k",
        layer=ContextLayer.L5,
        source_type="memory",
        content="超长记忆" * 8000,
        visibility_scope="tenant:1",
        source_version="v1",
        source_id="m-over-32k",
    )
    unknown_capped = assemble_model_request_context(
        base_messages=[ModelRequest(parts=[UserPromptPart(content="总结要点")])],
        system_prompt="系统约束",
        extra_fragments=[l4_frag, oversized_l5],
        context_window=None,
        visibility_scope=ContextVisibilityScope(tenant_id=1, space_id="s1"),
        run_id="run-unknown-strict",
    )
    assert "memory:m-over-32k" in {d.fragment_id for d in unknown_capped.report.dropped}
    assert unknown_capped.report.final_estimated_tokens <= unknown_capped.report.effective_window - unknown_capped.report.output_reserve_tokens

    # 2) 真正受限的小窗口（context_window=7000, max_output_tokens=1000 -> available_input ~ 5872）：
    #    仅可容纳 L4 或更低，L5 必须优先被确定性裁剪且最终总估算不超可用输入窗口
    tight = assemble_model_request_context(
        base_messages=[ModelRequest(parts=[UserPromptPart(content="给出简明结论")])],
        system_prompt="系统约束",
        extra_fragments=[l4_frag, l5_frag],
        context_window=7000,
        max_output_tokens=1000,
        visibility_scope=ContextVisibilityScope(tenant_id=1, space_id="s1"),
        run_id="run-tight-ctx",
        enforce_window=True,
    )
    dropped_ids = {d.fragment_id for d in tight.report.dropped}
    assert "memory:m-full" in dropped_ids
    assert tight.report.final_estimated_tokens <= tight.report.effective_window - tight.report.output_reserve_tokens
