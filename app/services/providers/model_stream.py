import json

from langchain_core.messages import AIMessage, AIMessageChunk
from langchain_core.outputs import ChatGenerationChunk, ChatResult
from langchain_openai import ChatOpenAI


def completion_response_json(body: str) -> dict:
    text = body.strip()
    if text.startswith("data:"):
        lines = text.splitlines()
        if lines and lines[-1].strip() == "data: [DONE]":
            lines.pop()
        text = "\n".join(lines).strip()[5:].strip()
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("模型响应必须为 JSON 对象")
    if body.strip().startswith("data:"):
        choices = data.get("choices")
        if not isinstance(choices, list) or not choices or not all(isinstance(item, dict) and isinstance(item.get("message"), dict) for item in choices):
            raise ValueError("非流式兼容响应必须包含完整消息")
    return data


def _public_reasoning(fields: dict) -> str:
    for name in ("reasoning_content", "reasoning"):
        value = fields.get(name)
        if isinstance(value, str) and value:
            return value
    return ""


class ReasoningChatOpenAI(ChatOpenAI):

    def _fallback_chat_result(self, error: json.JSONDecodeError, messages: list, stop: list[str] | None, kwargs: dict) -> ChatResult:
        payload = self._get_request_payload(messages, stop=stop, **kwargs)
        if self._use_responses_api(payload) or "response_format" in payload or not error.doc.strip().startswith("data:"):
            raise error
        result = self._create_chat_result(completion_response_json(error.doc), getattr(error, "generation_info", None))
        response = getattr(error, "response", None)
        if self.include_response_headers and response is not None:
            for generation in result.generations:
                generation.generation_info = generation.generation_info or {}
                generation.generation_info["headers"] = dict(response.headers)
        return result

    async def _agenerate(self, messages: list, stop: list[str] | None = None, run_manager=None, **kwargs) -> ChatResult:
        try:
            return await super()._agenerate(messages, stop=stop, run_manager=run_manager, **kwargs)
        except json.JSONDecodeError as error:
            return self._fallback_chat_result(error, messages, stop, kwargs)

    def _generate(self, messages: list, stop: list[str] | None = None, run_manager=None, **kwargs) -> ChatResult:
        try:
            return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)
        except json.JSONDecodeError as error:
            return self._fallback_chat_result(error, messages, stop, kwargs)

    def _create_chat_result(self, response, generation_info: dict | None = None) -> ChatResult:
        if isinstance(response, str) and response.strip().startswith("data:"):
            error = json.JSONDecodeError("非流式响应使用 data 封装", response, 0)
            error.generation_info = generation_info
            raise error
        result = super()._create_chat_result(response, generation_info)
        choices = (response.get("choices") if isinstance(response, dict) else getattr(response, "choices", None)) or []
        for generation, choice in zip(result.generations, choices):
            message = choice.get("message") if isinstance(choice, dict) else choice.message
            fields = (
                message
                if isinstance(message, dict)
                else {
                    "reasoning_content": getattr(message, "reasoning_content", None),
                    "reasoning": getattr(message, "reasoning", None),
                }
            )
            reasoning = _public_reasoning(fields or {})
            if reasoning:
                generation.message.additional_kwargs["reasoning_content"] = reasoning
        return result

    def _convert_chunk_to_generation_chunk(self, chunk: dict, default_chunk_class: type, base_generation_info: dict | None) -> ChatGenerationChunk | None:
        generation = super()._convert_chunk_to_generation_chunk(chunk, default_chunk_class, base_generation_info)
        choices = chunk.get("choices") or []
        if generation is not None and isinstance(generation.message, AIMessageChunk) and choices:
            delta = choices[0].get("delta") or {}
            reasoning = _public_reasoning(delta)
            if reasoning:
                generation.message.additional_kwargs["reasoning_content"] = reasoning
        return generation


def public_reasoning_text(message: AIMessage) -> str:
    reasoning = _public_reasoning(message.additional_kwargs)
    if reasoning:
        return reasoning
    if isinstance(message.content, list):
        thinking = "".join(
            block["thinking"]
            for block in message.content
            if isinstance(block, dict) and block.get("type") == "thinking" and isinstance(block.get("thinking"), str)
        )
        if thinking:
            return thinking
    parts = []
    for block in message.content_blocks:
        if block.get("type") == "reasoning" and isinstance(block.get("reasoning"), str):
            parts.append(block["reasoning"])
    return "".join(parts)
