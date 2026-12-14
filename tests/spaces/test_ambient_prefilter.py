import pytest

from app.services.spaces.router import should_skip_ambient_prefilter


@pytest.mark.parametrize("text", ["收到", "好的！", "+1", "👍", "？？？", "ok", "辛苦了", "哈哈哈", "嗯嗯"])
def test_skip_chatter_between_users(text: str) -> None:
    assert should_skip_ambient_prefilter(text, prev_sender_type="user") is True


@pytest.mark.parametrize("text", ["👍", "？？？"])
def test_skip_symbols_even_after_agent_message(text: str) -> None:
    assert should_skip_ambient_prefilter(text, prev_sender_type="agent") is True


@pytest.mark.parametrize("text", ["好的", "可以", "行", "1", "ok"])
def test_route_short_answers_to_agent(text: str) -> None:
    assert should_skip_ambient_prefilter(text, prev_sender_type="agent") is False


def test_route_acknowledgement_with_attachment() -> None:
    assert should_skip_ambient_prefilter("好的", has_artifacts=True, prev_sender_type="user") is False


@pytest.mark.parametrize("text", ["@Bob 午饭去哪吃", "@Bob 你今天下午为什么没来参加三楼周会？"])
def test_skip_questions_addressed_to_another_user(text: str) -> None:
    assert should_skip_ambient_prefilter(text, mention_user_ids=[2]) is True


@pytest.mark.parametrize(
    "text",
    ["出个初版方案", "帮我总结一下刚才的华东负荷讨论", "这个告警怎么排查？", "请生成今天的保电日报", "对比一下两份预算表差异"],
)
def test_route_natural_language_requests(text: str) -> None:
    assert should_skip_ambient_prefilter(text) is False
