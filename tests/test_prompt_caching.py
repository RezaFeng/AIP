from langchain_core.messages import HumanMessage, SystemMessage

from app.services.harness.context import estimate_context_budget
from app.services.harness.graph import RuntimeRunConfig
from app.services.harness.prompts import build_system_prompt


def test_build_system_prompt_keeps_static_prefix_invariant() -> None:
    base = RuntimeRunConfig(
        run_id="r1",
        owner_id=1,
        thread_id="t1",
        model_id=1,
        tool_names=("a", "b"),
        system_prompt="你是企业财务助手。",
        model_name="Model A",
        model_external_id="claude-sonnet",
        tool_prompt_fragments=("规则A。", "规则B。"),
    )
    second = RuntimeRunConfig(
        run_id="r2",
        owner_id=1,
        thread_id="t1",
        model_id=1,
        tool_names=("b", "a"),
        system_prompt="你是企业财务助手。",
        model_name="Model A",
        model_external_id="claude-sonnet",
        tool_prompt_fragments=("规则A。", "规则B。"),
    )
    prompt_a = build_system_prompt(
        agent_instructions=base.system_prompt,
        tool_names=base.tool_names,
        tool_prompt_fragments=base.tool_prompt_fragments,
        model_id=base.model_id,
        model_name=base.model_name,
        model_external_id=base.model_external_id,
    )
    prompt_b = build_system_prompt(
        agent_instructions=second.system_prompt,
        tool_names=second.tool_names,
        tool_prompt_fragments=second.tool_prompt_fragments,
        model_id=second.model_id,
        model_name=second.model_name,
        model_external_id=second.model_external_id,
    )
    assert prompt_a == prompt_b
    assert "你是企业财务助手。" in prompt_a
    assert "规则A。" in prompt_a
    assert "规则B。" in prompt_a


def test_context_budget_ignores_cache_control_metadata_on_system_blocks() -> None:
    plain = SystemMessage(content="静态系统提示，hello world")
    cached = SystemMessage(content=[{"type": "text", "text": "静态系统提示，hello world", "cache_control": {"type": "ephemeral"}}])
    plain_budget = estimate_context_budget([HumanMessage(content="hi")], plain, [], context_window=8192, output_reserve=1024, input_limit=6000)
    cached_budget = estimate_context_budget([HumanMessage(content="hi")], cached, [], context_window=8192, output_reserve=1024, input_limit=6000)
    assert plain_budget["components"]["system"] == cached_budget["components"]["system"]
