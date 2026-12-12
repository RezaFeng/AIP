# -*- coding: utf-8 -*-
"""Pydantic ValidationError 工具入参校验分类、安全脱敏与可重试反馈测试。"""

import json
from pathlib import Path
from uuid import uuid4

from langchain_core.messages import AIMessage
import pytest
from pydantic import ValidationError
from sqlalchemy import select

from app.core.enums.common import UserRole
from app.core.enums.run import RunCallFailure, RunEventType, RunState
from app.models.run import AgentRunEvent
from app.services.harness.engine import execute_text_run
from app.services.sessions.delegation import DelegateToAgentIn
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.call_runner import tool_error_message
from app.services.tools.execution import (
    format_pydantic_validation_error,
    is_tool_argument_error,
    tool_exception_failure,
)
from tests.support.models import ResilientScriptedChatModel, seed_model
from tests.support.v2 import TestUserSpec, v2_test_env


def test_pydantic_validation_error_classified_as_retryable_invalid_arguments() -> None:
    secret_marker = "TOP_SECRET_USER_DATA_999"
    with pytest.raises(ValidationError) as exc_info:
        DelegateToAgentIn.model_validate(
            {
                "agent_id": 5,
                "tasks": [{"task": "审核施工方案", "instruction": secret_marker}],
            }
        )
    exc = exc_info.value

    assert tool_exception_failure(exc) == RunCallFailure.INVALID_ARGUMENTS

    formatted = format_pydantic_validation_error(exc)
    assert secret_marker not in formatted
    assert is_tool_argument_error(formatted) is True

    msg = tool_error_message(exc, RunCallFailure.INVALID_ARGUMENTS, tool_call_id="call-1", tool_name="delegate_to_agent")
    assert msg.status == "error"
    payload = json.loads(str(msg.content))
    assert payload["error"] == "invalid_tool_arguments"
    assert payload["retryable"] is True
    paths = {item["path"] for item in payload["issues"]}
    assert "/agent_id" in paths
    assert any(p.startswith("/tasks/0") for p in paths)
    assert secret_marker not in str(msg.content)


@pytest.mark.anyio
async def test_delegate_to_agent_misplaced_agent_id_returns_structured_self_heal_feedback(tmp_path: Path) -> None:
    users = (
        TestUserSpec(id=1, username="val-admin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="val-owner", role=UserRole.USER),
    )

    def _seed(db) -> None:
        seed_model(
            db,
            model_id=1,
            provider_id=1,
            provider_name="openai-local",
            external_id="qwen3:8b",
            display_name="Primary Chat",
            creator_id=1,
        )

    async with v2_test_env(
        tmp_path,
        db_name="tool-validation-feedback.db",
        users=users,
        seed=_seed,
        seed_default_agent=True,
    ) as env:
        headers = env.auth("val-owner")
        created = await env.client.post("/api/v2/sessions", headers=headers, json={"title": "工具参数自纠测试"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        run_resp = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "请委派子代理"},
        )
        assert run_resp.status_code == 201
        run_id = run_resp.json()["id"]

        model = ResilientScriptedChatModel(
            responses=[
                AIMessage(
                    content="",
                    tool_calls=[
                        {
                            "id": "call-bad-delegate",
                            "name": "delegate_to_agent",
                            "args": {
                                "agent_id": 5,
                                "tasks": [{"task": "审核施工方案", "instruction": "请审核"}],
                            },
                        }
                    ],
                ),
                AIMessage(content="已看到具体字段校验错误，准备修正参数。"),
            ],
            seen_messages=[],
        )
        res = await execute_text_run(
            env.sessions,
            run_id,
            model,
            tmp_path / "checkpoints.db",
            resolve_tools=make_worker_tool_resolver(env.sessions),
        )
        assert res.state == RunState.COMPLETED, res.failure_code
        assert len(model.seen_messages) == 2

        # 模型第二次调用应收到结构化的 invalid_tool_arguments 与 /agent_id 提示，而非黑盒 execution_error
        second_turn_text = "\n".join(str(m.content) for m in model.seen_messages[1])
        assert "invalid_tool_arguments" in second_turn_text
        assert "/agent_id" in second_turn_text
        assert '"retryable": true' in second_turn_text

        async with env.sessions() as db:
            failed_event = await db.scalar(
                select(AgentRunEvent).where(
                    AgentRunEvent.run_id == run_id,
                    AgentRunEvent.event_type == RunEventType.TOOL_FAILED,
                    AgentRunEvent.tool_name == "delegate_to_agent",
                )
            )
            assert failed_event is not None
            assert failed_event.failure_code == RunCallFailure.INVALID_ARGUMENTS
            assert "/agent_id" in str((failed_event.details or {}).get("output_preview") or "")
