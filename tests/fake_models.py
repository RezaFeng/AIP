from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage

from app.services.runtime.executor import execute_text_run
from tests.ag_ui_helpers import submit_agent_run


class ScriptedChatModel(FakeMessagesListChatModel):
    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        return self


async def complete_turn(client, headers, sessions, checkpoint, path, text, model=None, **options) -> str:
    response = await submit_agent_run(client, path, headers=headers, json=dict(input_text=text))
    assert response.status_code == 201
    run_id = response.json()["data"]["id"]
    run = await execute_text_run(
        sessions,
        run_id,
        model or ScriptedChatModel(responses=[AIMessage(content="收到。")]),
        checkpoint,
        **options,
    )
    assert run.state == "completed", run.failure_code
    return run_id
