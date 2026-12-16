# -*- coding: utf-8 -*-
"""验证 B2B 有界并发排队等待、Redis ZSET 租约、模型半开熔断自愈与 Runtime Fallback 链切换。"""

import asyncio
import json
import time

import httpx
import pytest
from pydantic_ai.direct import model_request, model_request_stream
from pydantic_ai.exceptions import ModelContextWindowExceededError, ModelHTTPError, ModelTimeoutError, UnexpectedModelBehavior
from pydantic_ai.messages import ModelResponse, PartDeltaEvent, PartStartEvent, TextPart, TextPartDelta
from pydantic_ai.usage import RequestUsage
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.model import ProviderKind
from app.core.enums.run import RunModelFailureReason
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.dialects import (
    ModelCircuitOpenError,
    ProviderConnectionError,
    ProviderContextOverflowError,
    ProviderStatusError,
    ProviderTimeoutError,
    classify_model_failure,
)
from app.services.providers.gateway import (
    ModelTarget,
    build_chat_model,
    invoke_with_provider_retry,
    model_retry_hint,
    reported_detailed_usage,
)
from app.services.providers.resilience import get_resilience_registry, reset_resilience_state
from tests.support.models import user_msg


def _target(model_id: int, provider_id: int, base_url: str, *, context_window: int | None = None, max_concurrency: int | None = None) -> ModelTarget:
    return ModelTarget(
        model_id=model_id,
        provider_id=provider_id,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url=base_url,
        external_id=f"model-{model_id}",
        auth_type="none",
        context_window=context_window,
        max_concurrency=max_concurrency,
    )


def test_bounded_concurrency_queues_waiters_instead_of_instant_429() -> None:
    async def scenario() -> None:
        reset_resilience_state()
        registry = get_resilience_registry()

        token1 = await registry.acquire_concurrency_slot(1, max_concurrency=1, wait_timeout_seconds=1.0)

        async def release_soon() -> None:
            await asyncio.sleep(0.05)
            await registry.release_concurrency_slot(1, token1)

        asyncio.create_task(release_soon())
        # 不会立刻 429，而是等待直到 slot 1 释放后拿到 slot 2
        token2 = await registry.acquire_concurrency_slot(1, max_concurrency=1, wait_timeout_seconds=1.0)
        assert token2 is not None

        # 槽位持续占满超出等待窗口时抛出 ModelCircuitOpenError(429)
        with pytest.raises(ModelCircuitOpenError) as exc_info:
            await registry.acquire_concurrency_slot(1, max_concurrency=1, wait_timeout_seconds=0.05)
        assert exc_info.value.status_code == 429
        await registry.release_concurrency_slot(1, token2)

    asyncio.run(scenario())


def test_redis_zset_lease_concurrency_acquire_and_release(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()
        registry = get_resilience_registry()
        zsets: dict[str, dict[str, float]] = {}

        class _FakeRedis:
            async def eval(self, _script: str, numkeys: int, *args: object) -> int:
                assert numkeys == 1
                key = str(args[0])
                now_f = float(args[1])
                limit = int(args[2])
                ttl_f = float(args[3])
                member = str(args[4])
                bucket = zsets.setdefault(key, {})
                for k, v in list(bucket.items()):
                    if v <= now_f:
                        del bucket[k]
                if len(bucket) >= limit:
                    return 0
                bucket[member] = now_f + ttl_f
                return 1

            async def zrem(self, key: str, member: str) -> int:
                return 1 if zsets.get(key, {}).pop(member, None) is not None else 0

        import app.services.providers.resilience as resilience_mod

        async def _fake_pool() -> _FakeRedis:
            return _FakeRedis()

        monkeypatch.setattr(resilience_mod, "get_redis_pool", _fake_pool)

        t1 = await registry.acquire_concurrency_slot(88, max_concurrency=1, wait_timeout_seconds=0.5, redis_enabled=True, lease_ttl_seconds=5.0)
        assert t1 is not None and len(zsets["ypoint:provider:conc:88"]) == 1

        with pytest.raises(ModelCircuitOpenError):
            await registry.acquire_concurrency_slot(88, max_concurrency=1, wait_timeout_seconds=0.08, redis_enabled=True, lease_ttl_seconds=5.0)

        await registry.release_concurrency_slot(88, t1, redis_enabled=True)
        assert zsets["ypoint:provider:conc:88"] == {}

    asyncio.run(scenario())


def test_model_circuit_breaker_trips_and_recovers_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()
        registry = get_resilience_registry()
        now = [1000.0]
        monkeypatch.setattr(time, "monotonic", lambda: now[0])

        # 连续 3 次网络/超时故障触发 30 秒冷却
        await registry.record_failure(7, is_connection_or_timeout=True)
        await registry.record_failure(7, is_connection_or_timeout=True)
        assert registry.is_cooling(7) is False
        await registry.record_failure(7, is_connection_or_timeout=True)
        assert registry.is_cooling(7) is True
        assert registry.cooldown_remaining(7) == pytest.approx(30.0)

        with pytest.raises(ModelCircuitOpenError):
            await registry.check_circuit(7)

        # 冷却到期后进入半开状态：仅放行 1 个探活请求
        now[0] += 31.0
        assert await registry.check_circuit(7) is True
        with pytest.raises(ModelCircuitOpenError):
            await registry.check_circuit(7)

        # 探活失败重新延长冷却
        await registry.record_failure(7, status_code=503, is_probe=True)
        assert registry.is_cooling(7) is True

        # 再次到期并探活成功，立即彻底清除冷却
        now[0] += 40.0
        assert await registry.check_circuit(7) is True
        await registry.record_success(7, is_probe=True, ttft_ms=25.0)
        assert registry.is_cooling(7) is False
        assert await registry.check_circuit(7) is False

    asyncio.run(scenario())


def test_runtime_fallback_chain_failover_cooldown_skip_and_context_window(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()
        calls: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(str(request.url))
            if "10.0.0.1" in str(request.url):
                return httpx.Response(503, json={"error": {"message": "overloaded"}})
            if "10.0.0.3" in str(request.url):
                return httpx.Response(
                    400,
                    json={"error": {"message": "This model's maximum context length is 32768 tokens. You requested 50000."}},
                )
            return httpx.Response(
                200,
                json={
                    "id": "ok-fallback",
                    "choices": [{"message": {"role": "assistant", "content": "来自备选模型"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
                },
            )

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        prov = ProviderConnection(
            id=31, name="p", name_key="p", kind=ProviderKind.OPENAI_CHAT, base_url="http://10.0.0.1/v1", auth_type="none", status=1, is_deleted=0
        )
        m_primary = ModelCatalog(id=301, provider_id=31, external_id="m1", display_name="M1", status=1, is_deleted=0)

        # 1. 主模型 301 返回 503，自动切换到备选模型 302（recorded served_model_id=302）
        chat = build_chat_model(
            m_primary,
            prov,
            targets=[
                _target(301, 31, "http://10.0.0.1/v1", context_window=32768),
                _target(302, 32, "http://10.0.0.2/v1", context_window=131072),
            ],
        )
        reply = await model_request(chat, [user_msg("hello")])
        assert reply.text == "来自备选模型"
        details = reported_detailed_usage(reply)
        assert details["served_model_id"] == 302
        assert details["served_provider_id"] == 32
        assert get_resilience_registry().is_cooling(301) is True

        # 2. 主模型 301 已冷却时，第二次请求以 0ms 直接跳过 301 命中 302
        calls.clear()
        reply2 = await model_request(chat, [user_msg("hello again")])
        assert reply2.text == "来自备选模型"
        assert len(calls) == 1 and "10.0.0.2" in calls[0]

        # 3. ContextOverflowError：只有后继备选模型 context_window 更大时才切换，否则立即抛出
        calls.clear()
        overflow_chat_expand = build_chat_model(
            m_primary,
            prov,
            targets=[
                _target(303, 33, "http://10.0.0.3/v1", context_window=32768),
                _target(304, 34, "http://10.0.0.4/v1", context_window=131072),
            ],
        )
        reply3 = await model_request(overflow_chat_expand, [user_msg("long")])
        assert reply3.text == "来自备选模型"
        assert reported_detailed_usage(reply3)["served_model_id"] == 304

        overflow_chat_same = build_chat_model(
            m_primary,
            prov,
            targets=[
                _target(305, 35, "http://10.0.0.3/v1", context_window=32768),
                _target(306, 36, "http://10.0.0.4/v1", context_window=32768),
            ],
        )
        with pytest.raises((ProviderContextOverflowError, ModelContextWindowExceededError)):
            await model_request(overflow_chat_same, [user_msg("still too long")])

        await mock_client.aclose()

    asyncio.run(scenario())


def test_no_failover_after_first_stream_chunk_emitted(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()
        calls: list[str] = []

        class _MidStreamFailStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'data: {"id":"s1","choices":[{"delta":{"content":"partial"}}]}\n\n'
                raise httpx.ReadTimeout("stream stalled mid-way")

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(str(request.url))
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, stream=_MidStreamFailStream())

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        provider = ProviderConnection(
            id=32, name="p2", name_key="p2", kind=ProviderKind.OPENAI_CHAT, base_url="http://10.0.0.1/v1", auth_type="none", status=1, is_deleted=0
        )
        model = ModelCatalog(id=302, provider_id=32, external_id="Qwen3-32B", display_name="Qwen3", status=1, is_deleted=0)
        chat = build_chat_model(
            model,
            provider,
            targets=[_target(302, 32, "http://10.0.0.1/v1"), _target(309, 39, "http://10.0.0.2/v1")],
        )

        chunks: list[str] = []
        with pytest.raises((ProviderTimeoutError, ModelTimeoutError)):
            async with model_request_stream(chat, [user_msg("hi")]) as stream:
                async for event in stream:
                    if isinstance(event, PartStartEvent) and isinstance(event.part, TextPart) and event.part.content:
                        chunks.append(event.part.content)
                    elif isinstance(event, PartDeltaEvent) and isinstance(event.delta, TextPartDelta) and event.delta.content_delta:
                        chunks.append(event.delta.content_delta)
        await mock_client.aclose()

        assert "".join(chunks) == "partial"
        assert len(calls) == 1

    asyncio.run(scenario())


def test_invoke_with_provider_retry_and_detailed_usage(tmp_path) -> None:
    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'retry.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        attempts = 0

        async def flaky_invoke(mark_data_received) -> ModelResponse:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ProviderStatusError(503, headers={"Retry-After": "0.01"})
            mark_data_received()
            return ModelResponse(
                parts=[TextPart(content="done")],
                usage=RequestUsage(
                    input_tokens=200,
                    output_tokens=50,
                    cache_read_tokens=150,
                    output_reasoning_tokens=20,
                ),
                provider_details={"ttft_ms": 88, "served_model_id": 77, "served_provider_id": 9, "usage_reported": True},
            )

        result = await invoke_with_provider_retry(
            flaky_invoke,
            sessions,
            max_retries=2,
            retry_delay_seconds=0.01,
        )
        await engine.dispose()

        assert result.text == "done"
        assert attempts == 2
        details = reported_detailed_usage(result)
        assert details["ttft_ms"] == 88
        assert details["cached_input_tokens"] == 150
        assert details["reasoning_tokens"] == 20
        assert details["served_model_id"] == 77
        assert details["served_provider_id"] == 9

    asyncio.run(scenario())


def test_classify_model_failure_and_retry_hint() -> None:
    assert classify_model_failure(ProviderStatusError(401)) == (RunModelFailureReason.AUTHENTICATION, 401)
    assert classify_model_failure(ProviderStatusError(403)) == (RunModelFailureReason.ACCESS_DENIED, 403)
    assert classify_model_failure(ProviderStatusError(404)) == (RunModelFailureReason.NOT_FOUND, 404)
    assert classify_model_failure(ProviderStatusError(500)) == (RunModelFailureReason.UPSTREAM, 500)
    assert classify_model_failure(ProviderConnectionError("conn")) == (RunModelFailureReason.UPSTREAM, None)
    assert classify_model_failure(UnexpectedModelBehavior("bad payload")) == (RunModelFailureReason.UPSTREAM, None)
    assert classify_model_failure(httpx.ConnectError("refused")) == (RunModelFailureReason.UPSTREAM, None)
    assert classify_model_failure(ProviderContextOverflowError("overflow")) == (RunModelFailureReason.CONTEXT, None)
    assert classify_model_failure(TypeError("string indices must be integers, not 'str'")) == ("runtime_error", None)
    assert classify_model_failure(KeyError("missing")) == ("runtime_error", None)
    assert classify_model_failure(ValueError("bad")) == ("runtime_error", None)

    assert model_retry_hint(ProviderTimeoutError("timeout")) is None
    assert model_retry_hint(ProviderConnectionError("conn")) == (0.0, None)
    assert model_retry_hint(ProviderStatusError(429, headers={"retry-after": "2"})) == (2.0, 429)
    assert model_retry_hint(ProviderStatusError(429, headers={"x-should-retry": "false"})) is None
    assert model_retry_hint(ProviderStatusError(400)) is None
    assert json.dumps({"ok": True}) == '{"ok": true}'


def test_strict_4xx_failover_401_403_404_cooldown_and_no_double_retry(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 400/422 绝不切换备选模型；401/403/404 切换时立即对故障模型施加 30s 冷却；无双倍重试放大。"""

    async def scenario() -> None:
        reset_resilience_state()
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'failover_4xx.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        calls: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(str(request.url))
            if "10.0.1.1" in str(request.url):
                return httpx.Response(400, json={"error": {"message": "invalid tool schema"}})
            if "10.0.1.2" in str(request.url):
                return httpx.Response(401, json={"error": {"message": "bad key"}})
            if "10.0.1.3" in str(request.url):
                return httpx.Response(503, json={"error": {"message": "down"}})
            return httpx.Response(200, json={"id": "ok", "choices": [{"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]})

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        prov = ProviderConnection(
            id=51, name="p", name_key="p", kind=ProviderKind.OPENAI_CHAT, base_url="http://10.0.1.1/v1", auth_type="none", status=1, is_deleted=0
        )
        m1 = ModelCatalog(id=501, provider_id=51, external_id="m1", display_name="M1", status=1, is_deleted=0)

        # 1. 非超窗 400/422 直接抛出，绝不切换备选模型
        bad_req_chat = build_chat_model(
            m1,
            prov,
            targets=[_target(501, 51, "http://10.0.1.1/v1"), _target(504, 54, "http://10.0.1.4/v1")],
        )
        with pytest.raises((ProviderStatusError, ModelHTTPError)) as exc_400:
            await model_request(bad_req_chat, [user_msg("bad")])
        assert exc_400.value.status_code == 400
        assert calls == ["http://10.0.1.1/v1/chat/completions"]

        # 2. 401/403/404 切换备选模型成功，且对主模型开启 30s 短冷却以便后续请求 0ms 跳过
        calls.clear()
        auth_fail_chat = build_chat_model(
            m1,
            prov,
            targets=[_target(502, 52, "http://10.0.1.2/v1"), _target(504, 54, "http://10.0.1.4/v1")],
        )
        res = await model_request(auth_fail_chat, [user_msg("auth")])
        assert res.text == "ok"
        assert get_resilience_registry().is_cooling(502) is True
        assert get_resilience_registry().cooldown_remaining(502) > 25.0

        calls.clear()
        res2 = await model_request(auth_fail_chat, [user_msg("auth again")])
        assert res2.text == "ok"
        assert calls == ["http://10.0.1.4/v1/chat/completions"]

        # 3. 备选链全败时，invoke_with_provider_retry 不二次重放整条备选链（总调用次数仅等于链路长度，无 2x2 放大）
        calls.clear()
        chain_all_fail = build_chat_model(
            m1,
            prov,
            targets=[_target(503, 53, "http://10.0.1.3/v1"), _target(505, 55, "http://10.0.1.3/v1")],
        )
        with pytest.raises((ProviderStatusError, ModelHTTPError)):
            await invoke_with_provider_retry(
                lambda _mark: model_request(chain_all_fail, [user_msg("double-retry-check")]),
                sessions,
                max_retries=2,
                retry_delay_seconds=0.01,
            )
        assert len(calls) == 2

        await mock_client.aclose()
        await engine.dispose()

    asyncio.run(scenario())


def test_aborted_half_open_probe_restores_window_and_redis_mget_sync(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证半开探活因取消/400/排队超时中止时不锁定 20s，且 Redis MGET + register_script 批量路径生效。"""

    async def scenario() -> None:
        reset_resilience_state()
        registry = get_resilience_registry()
        now = [2000.0]
        monkeypatch.setattr(time, "monotonic", lambda: now[0])

        await registry.open_cooldown(77, 503, 10.0)
        assert registry.is_cooling(77) is True
        now[0] += 11.0
        assert await registry.check_circuit(77) is True
        # 探活未得出上游健康结论即中止，释放后不应留下 20s 冷却锁
        await registry.release_probe(77)
        assert registry.is_cooling(77) is False
        assert await registry.check_circuit(77) is True
        await registry.record_success(77, is_probe=True)
        assert registry.is_cooling(77) is False

        # 测试 Redis register_script (EVALSHA) 与 MGET 批量同步路径
        reset_resilience_state()
        registry = get_resilience_registry()
        mget_calls: list[list[str]] = []
        registered_scripts = 0
        zsets: dict[str, dict[str, float]] = {}

        class _FakeScriptRedis:
            def register_script(self, _source: str):
                nonlocal registered_scripts
                registered_scripts += 1

                async def _exec(*, keys: list[str], args: list[str]) -> int:
                    key = keys[0]
                    now_f = float(args[0])
                    limit = int(args[1])
                    ttl_f = float(args[2])
                    member = str(args[3])
                    bucket = zsets.setdefault(key, {})
                    for k, v in list(bucket.items()):
                        if v <= now_f:
                            del bucket[k]
                    if len(bucket) >= limit:
                        return 0
                    bucket[member] = now_f + ttl_f
                    return 1

                return _exec

            async def mget(self, keys: list[str]) -> list[str | None]:
                mget_calls.append(list(keys))
                future = f"{time.time() + 45.0:.3f}"
                return [f"503:{future}" if k.endswith(":901") else None for k in keys]

            async def zrem(self, key: str, member: str) -> int:
                return 1 if zsets.get(key, {}).pop(member, None) is not None else 0

        import app.services.providers.resilience as resilience_mod

        fake_redis = _FakeScriptRedis()

        async def _fake_pool() -> _FakeScriptRedis:
            return fake_redis

        monkeypatch.setattr(resilience_mod, "get_redis_pool", _fake_pool)

        await registry.sync_cooldowns_from_redis([901, 902, 901], redis_enabled=True)
        assert len(mget_calls) == 1
        assert mget_calls[0] == ["ypoint:model:cooldown:901", "ypoint:model:cooldown:902"]
        assert registry.is_cooling(901) is True
        assert registry.is_cooling(902) is False

        tok = await registry.acquire_concurrency_slot(700, max_concurrency=2, redis_enabled=True)
        assert tok is not None
        assert registered_scripts == 1
        await registry.release_concurrency_slot(700, tok, redis_enabled=True)

    asyncio.run(scenario())


def test_redis_half_open_probe_mutex_across_workers(monkeypatch: pytest.MonkeyPatch) -> None:
    """[Audit P1] 验证多 Worker Redis SET NX EX 半开互斥、Lua compare-and-delete 防误删与抢锁失败本地退避。"""
    import app.services.providers.resilience as resilience_mod
    from app.services.providers.resilience import PROBE_RACE_BACKOFF_SECONDS, ModelResilienceRegistry

    async def scenario() -> None:
        now = [3000.0]
        monkeypatch.setattr(time, "monotonic", lambda: now[0])
        kv: dict[str, str] = {}
        set_calls: list[tuple[str, bool, int | None]] = []
        lua_evals: list[tuple[str, str]] = []

        class _FakeProbeRedis:
            async def mget(self, keys: list[str]) -> list[str | None]:
                return [kv.get(k) for k in keys]

            async def setex(self, key: str, _ttl: int, value: str) -> bool:
                kv[key] = value
                return True

            async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
                set_calls.append((key, nx, ex))
                if nx and key in kv:
                    return False
                kv[key] = value
                return True

            async def eval(self, _script: str, numkeys: int, key: str, token: str) -> int:
                assert numkeys == 1
                lua_evals.append((key, token))
                if kv.get(key) == token:
                    del kv[key]
                    return 1
                return 0

            async def delete(self, key: str) -> int:
                return 1 if kv.pop(key, None) is not None else 0

        fake_redis = _FakeProbeRedis()

        async def _fake_pool() -> _FakeProbeRedis:
            return fake_redis

        monkeypatch.setattr(resilience_mod, "get_redis_pool", _fake_pool)

        worker_a = ModelResilienceRegistry()
        worker_b = ModelResilienceRegistry()

        # 两个 Worker 均感知模型 42 进入 10s 冷却
        await worker_a.open_cooldown(42, 503, 10.0, redis_enabled=True)
        await worker_b.open_cooldown(42, 503, 10.0, redis_enabled=True)

        # 冷却到期，清除冷却键模拟 TTL 到期
        now[0] += 11.0
        kv.pop("ypoint:model:cooldown:42", None)

        # Worker A 抢到 Redis SET NX EX 半开探活互斥锁
        assert await worker_a.check_circuit(42, redis_enabled=True) is True
        assert "ypoint:model:probe:42" in kv
        assert set_calls[-1][0] == "ypoint:model:probe:42"
        assert set_calls[-1][1] is True
        assert (set_calls[-1][2] or 0) >= 1

        # Worker B 抢锁失败时触发本地短退避，防止同进程惊群打爆 Redis
        with pytest.raises(ModelCircuitOpenError):
            await worker_b.check_circuit(42, redis_enabled=True)
        assert worker_b.is_cooling(42) is True

        # 伪造锁被他人接管：Worker A 持旧 token 调用 Lua compare-and-delete 绝不能误删他人锁
        kv["ypoint:model:probe:42"] = "other-worker-token"
        await worker_a.release_probe(42, redis_enabled=True)
        assert kv["ypoint:model:probe:42"] == "other-worker-token"
        assert len(lua_evals) == 1

        # 清除他人锁并等 Worker B 本地退避结束后，Worker B 正常接棒探活
        kv.pop("ypoint:model:probe:42", None)
        now[0] += PROBE_RACE_BACKOFF_SECONDS + 0.1
        assert await worker_b.check_circuit(42, redis_enabled=True) is True
        assert "ypoint:model:probe:42" in kv

        # Worker B 探活成功，清理 probe 与 cooldown 键
        await worker_b.record_success(42, is_probe=True, redis_enabled=True)
        assert "ypoint:model:probe:42" not in kv
        assert worker_b.is_cooling(42) is False

    asyncio.run(scenario())


def test_half_stream_failure_trips_breaker_and_http_408_402_classification() -> None:
    """[Audit P0 #3] 验证半流中断仍记账熔断（但不切备选）、HTTP 408 归类超时、HTTP 402/无状态 ModelAPIError 准确分类。"""
    from pydantic_ai.exceptions import ModelAPIError, ModelQuotaExceededError, ModelRequestRejectedError
    from app.services.providers.resilience import handle_target_failure

    async def scenario() -> None:
        reset_resilience_state()
        registry = get_resilience_registry()

        # 1. emitted_to_caller=True 遇 503 时仍记录故障触发熔断，但返回 False 禁止切换备选
        should_failover = await handle_target_failure(
            ModelHTTPError(status_code=503, model_name="m", body="overloaded"),
            model_id=801,
            current_context_window=32768,
            remaining_context_windows=(32768,),
            is_probe=False,
            redis_enabled=False,
            emitted_to_caller=True,
        )
        assert should_failover is False
        assert registry.is_cooling(801) is True

        # 2. HTTP 408 / ModelTimeoutError 优先于通用 ModelHTTPError 按超时分类，model_retry_hint 返回 None
        assert model_retry_hint(ProviderStatusError(408)) is None
        assert model_retry_hint(ModelTimeoutError(model_name="m", message="408 timeout")) is None
        for _ in range(3):
            assert (
                await handle_target_failure(
                    ProviderStatusError(408),
                    model_id=803,
                    current_context_window=32768,
                    remaining_context_windows=(32768,),
                    is_probe=False,
                    redis_enabled=False,
                    emitted_to_caller=True,
                )
                is False
            )
        assert registry.is_cooling(803) is True

        # 3. HTTP 402 / ModelQuotaExceededError 触发熔断并允许切换备选；ModelRequestRejectedError 不熔断不切换
        assert (
            await handle_target_failure(
                ModelQuotaExceededError(model_name="m", message="quota exceeded"),
                model_id=804,
                current_context_window=32768,
                remaining_context_windows=(32768,),
                is_probe=False,
                redis_enabled=False,
            )
            is True
        )
        assert registry.is_cooling(804) is True

        assert (
            await handle_target_failure(
                ModelHTTPError(status_code=402, model_name="m", body="payment required"),
                model_id=807,
                current_context_window=32768,
                remaining_context_windows=(32768,),
                is_probe=False,
                redis_enabled=False,
            )
            is True
        )
        assert registry.is_cooling(807) is True

        assert (
            await handle_target_failure(
                ModelRequestRejectedError(model_name="m", message="bad schema"),
                model_id=805,
                current_context_window=32768,
                remaining_context_windows=(32768,),
                is_probe=False,
                redis_enabled=False,
            )
            is False
        )
        assert registry.is_cooling(805) is False

        # 无状态码 ModelAPIError 允许切换备选
        assert (
            await handle_target_failure(
                ModelAPIError(model_name="m", message="transport reset"),
                model_id=806,
                current_context_window=32768,
                remaining_context_windows=(32768,),
                is_probe=False,
                redis_enabled=False,
            )
            is True
        )

    asyncio.run(scenario())


def test_gateway_stream_cancel_propagates_to_inner_and_never_trips_cooldown_or_failover(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[Audit P1-1] 验证 GatewayStreamedResponse.cancel() 透传 cancel() 给内层流，且调用方取消绝不触发熔断冷却或切换备选目标。"""
    from collections.abc import AsyncIterator
    from contextlib import asynccontextmanager
    from dataclasses import dataclass, field
    from datetime import datetime, timezone

    from pydantic_ai.messages import ModelResponseStreamEvent
    from pydantic_ai.models import ModelRequestParameters, StreamedResponse

    @dataclass
    class _CancellableInnerStream(StreamedResponse):
        _model_name_val: str = "model-901"
        _timestamp_val: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
        emit_before_wait: bool = False
        error_on_cancel: Exception | None = None
        started: asyncio.Event = field(default_factory=asyncio.Event)
        closed: asyncio.Event = field(default_factory=asyncio.Event)
        close_calls: int = 0

        @property
        def model_name(self) -> str:
            return self._model_name_val

        @property
        def provider_name(self) -> str:
            return "openai_chat"

        @property
        def provider_url(self) -> str:
            return "https://primary.example/v1"

        @property
        def timestamp(self) -> datetime:
            return self._timestamp_val

        async def close_stream(self) -> None:
            self.close_calls += 1
            self.closed.set()

        async def _get_event_iterator(self) -> AsyncIterator[ModelResponseStreamEvent]:
            self.started.set()
            if self.emit_before_wait:
                for event in self._parts_manager.handle_text_delta(vendor_part_id="p0", content="partial "):
                    yield event
            await self.closed.wait()
            if self.error_on_cancel is not None:
                raise self.error_on_cancel

    async def scenario() -> None:
        reset_resilience_state()
        registry = get_resilience_registry()
        primary = _target(901, 90, "https://primary.example/v1")
        fallback = _target(902, 91, "https://fallback.example/v1")

        # 场景 1：首字前调用方取消且内层抛出可故障转移异常 -> 透传 cancel()、不冷却、不切备选、不记成功
        gateway1 = build_chat_model(targets=[primary, fallback])
        inner1 = _CancellableInnerStream(
            model_request_parameters=ModelRequestParameters(),
            emit_before_wait=False,
            error_on_cancel=httpx.ReadError("cancelled socket closed"),
        )
        attempted_ids_1: list[int] = []

        class _Delegate:
            def __init__(self, target_id: int, inner: _CancellableInnerStream | None) -> None:
                self._target_id = target_id
                self._inner = inner

            @asynccontextmanager
            async def request_stream(self, _messages, _settings, _params):
                attempted_ids_1.append(self._target_id)
                assert self._inner is not None
                yield self._inner

        monkeypatch.setattr(
            gateway1,
            "build_delegate_model",
            lambda t: _Delegate(t.model_id, inner1 if t.model_id == 901 else None),
        )

        async with model_request_stream(gateway1, [user_msg("cancel before first token")]) as stream:
            async def _cancel_once_started() -> None:
                await inner1.started.wait()
                await stream.cancel()

            canceller = asyncio.create_task(_cancel_once_started())
            # 取消导致的底层 httpx.ReadError 被 StreamedResponse cancel guard 优雅收口，且不触发熔断或备选切换
            async for _event in stream:
                pass
            await canceller

        assert stream.cancelled is True
        assert inner1.cancelled is True
        assert inner1.close_calls == 1
        assert attempted_ids_1 == [901]
        assert registry.is_cooling(901) is False
        assert registry.is_cooling(902) is False
        assert gateway1.last_served_model_id is None

        # 场景 2：已吐出部分文本后调用方取消（且内层抛 503） -> 同样透传 cancel()、不触发半流熔断、不切备选、不记成功
        gateway2 = build_chat_model(targets=[primary, fallback])
        inner2 = _CancellableInnerStream(
            model_request_parameters=ModelRequestParameters(),
            emit_before_wait=True,
            error_on_cancel=ModelHTTPError(status_code=503, model_name="model-901", body="aborted"),
        )
        attempted_ids_2: list[int] = []

        class _Delegate2:
            def __init__(self, target_id: int, inner: _CancellableInnerStream | None) -> None:
                self._target_id = target_id
                self._inner = inner

            @asynccontextmanager
            async def request_stream(self, _messages, _settings, _params):
                attempted_ids_2.append(self._target_id)
                assert self._inner is not None
                yield self._inner

        monkeypatch.setattr(
            gateway2,
            "build_delegate_model",
            lambda t: _Delegate2(t.model_id, inner2 if t.model_id == 901 else None),
        )

        received_events: list[ModelResponseStreamEvent] = []
        async with model_request_stream(gateway2, [user_msg("cancel mid-stream")]) as stream2:
            with pytest.raises((ProviderStatusError, ModelHTTPError)):
                async for event in stream2:
                    received_events.append(event)
                    await stream2.cancel()

        assert len(received_events) >= 1
        assert inner2.cancelled is True
        assert inner2.close_calls == 1
        assert attempted_ids_2 == [901]
        assert registry.is_cooling(901) is False
        assert gateway2.last_served_model_id is None

    asyncio.run(scenario())
