# -*- coding: utf-8 -*-
"""验证三车道 QoS 映射、DistributedRateGovernor (RPM/TPM+AIMD)、75% 背压与 P0 预留、httpx 限流头钩子及强类型用量提取。"""

import asyncio
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from pydantic_ai.direct import model_request, model_request_stream
from pydantic_ai.messages import ModelResponse, TextPart
from pydantic_ai.usage import RequestUsage
from redis.exceptions import RedisError

from app.core.concurrency import (
    DistributedRateGovernor,
    QoSLane,
    RateBucketSpec,
    qos_lane_for_run,
)
from app.core.enums.model import ProviderKind
from app.core.enums.run import RunExecutionMode, RunTriggerSource
from app.services.providers.auth import RequestContext, apply_passthrough_headers
from app.services.providers.client_pool import ProviderClientPool, TransportProfile, get_provider_client_pool
from app.services.providers.dialects import ModelCircuitOpenError
from app.services.providers.gateway import (
    DetailedModelUsage,
    ModelTarget,
    build_chat_model,
    embed_texts,
    reported_detailed_usage,
    rerank_documents,
)
from app.services.providers.resilience import (
    effective_lane_concurrency_limit,
    get_resilience_registry,
    guarded_target_slot,
    p0_reserved_slots,
    parse_rate_limit_headers,
    parse_reset_seconds,
    reset_resilience_state,
)
from tests.support.models import user_msg


def _target(
    model_id: int,
    provider_id: int,
    base_url: str = "http://10.10.0.1/v1",
    *,
    max_concurrency: int | None = None,
) -> ModelTarget:
    return ModelTarget(
        model_id=model_id,
        provider_id=provider_id,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url=base_url,
        external_id=f"model-{model_id}",
        auth_type="none",
        max_concurrency=max_concurrency,
    )


def test_qos_lane_for_run_ssot_classification() -> None:
    """验证三车道 SSOT 映射覆盖交互主对话、显式空间路由、同步子代理、后台子代理、ambient、自动化与记忆提炼。"""
    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id=None,
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.USER.value,
            automation_id=None,
        )
    ) == QoSLane.P0_INTERACTIVE

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id=None,
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.HANDOFF.value,
            automation_id=None,
        )
    ) == QoSLane.P0_INTERACTIVE

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id="parent-1",
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.USER_DIRECT.value,
            automation_id=None,
        )
    ) == QoSLane.P0_INTERACTIVE

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id="parent-1",
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.DELEGATION.value,
            automation_id=None,
        )
    ) == QoSLane.P1_SYNC_SUBAGENT

    # 无人值守收件箱唤醒（REACTIVE_WAKEUP）归入 P1_SYNC_SUBAGENT，不再挤占真人 P0 保底槽位
    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id=None,
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.REACTIVE_WAKEUP.value,
            automation_id=None,
        )
    ) == QoSLane.P1_SYNC_SUBAGENT

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id="parent-1",
            execution_mode=RunExecutionMode.BACKGROUND.value,
            trigger_source=RunTriggerSource.DELEGATION.value,
            automation_id=None,
        )
    ) == QoSLane.P2_BACKGROUND

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id=None,
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.AMBIENT.value,
            automation_id=None,
        )
    ) == QoSLane.P2_BACKGROUND

    assert qos_lane_for_run(
        SimpleNamespace(
            parent_run_id=None,
            execution_mode=RunExecutionMode.SYNC.value,
            trigger_source=RunTriggerSource.USER.value,
            automation_id="auto-001",
        )
    ) == QoSLane.P2_BACKGROUND

    assert qos_lane_for_run(trigger_source="memory_distill") == QoSLane.P2_BACKGROUND

    # RequestContext 透传头支持 qos_lane 字段
    headers = apply_passthrough_headers(
        {},
        {"passthrough_headers": {"X-QoS-Lane": "qos_lane", "X-Tenant-Id": "tenant_id"}},
        RequestContext(tenant_id=42, qos_lane=QoSLane.P2_BACKGROUND),
    )
    assert headers == {"X-QoS-Lane": "p2_background", "X-Tenant-Id": "42"}


@pytest.mark.anyio
async def test_rate_governor_and_resilience_registry_bounded_ttl_eviction() -> None:
    """验证 DistributedRateGovernor 与 ModelResilienceRegistry 具备空闲 TTL 与容量上限惰性淘汰，根除内存泄漏。"""
    from app.services.providers.resilience import ModelResilienceRegistry

    gov = DistributedRateGovernor(idle_ttl_seconds=0.05, max_scopes=3, max_local_buckets=3)
    for idx in range(6):
        gov.record_success(f"scope:{idx}")
        await gov.consume_many([RateBucketSpec(key=f"bkt:{idx}", limit=10, window_seconds=60.0, cost=1.0)])
    assert len(gov._aimd_states) <= 3
    assert len(gov._local_buckets) <= 3

    await asyncio.sleep(0.06)
    gov.record_success("scope:fresh")
    await gov.consume_many([RateBucketSpec(key="bkt:fresh", limit=10, window_seconds=60.0, cost=1.0)])
    assert list(gov._aimd_states.keys()) == ["scope:fresh"]
    assert list(gov._local_buckets.keys()) == ["bkt:fresh"]

    reg = ModelResilienceRegistry(idle_ttl_seconds=0.05, max_models=3, max_providers=2)
    for mid in range(1, 7):
        reg.get_state(mid)
    for pid in range(1, 6):
        reg.get_provider_state(pid)
    assert len(reg._states) <= 3
    assert len(reg._provider_states) <= 2

    await asyncio.sleep(0.06)
    reg.get_state(999)
    reg.get_provider_state(888)
    assert list(reg._states.keys()) == [999]
    assert list(reg._provider_states.keys()) == [888]


@pytest.mark.anyio
async def test_distributed_rate_governor_rpm_tpm_aimd_local_and_redis_fallback() -> None:
    """验证 DistributedRateGovernor 的 RPM/TPM 原子联合准入、P0 预留、AIMD 乘性收缩/加性恢复与 Redis 优雅降级。"""
    governor = DistributedRateGovernor(min_scale=0.25, max_scale=1.0, additive_increase=0.1, multiplicative_decrease=0.5)
    try:
        # 1. 本地模式：P2 必须保留 >= 25% 余量（RPM=4 时 P2 最多消耗 3 次，第 4 次被拒，但 P0 仍可使用第 4 次）
        for _ in range(3):
            dec = await governor.check_rpm_tpm("p:1", rpm_limit=4, tpm_limit=1000, estimated_tokens=100, lane=QoSLane.P2_BACKGROUND)
            assert dec.allowed is True
            assert dec.backend == "local"

        p2_blocked = await governor.check_rpm_tpm("p:1", rpm_limit=4, tpm_limit=1000, estimated_tokens=100, lane=QoSLane.P2_BACKGROUND)
        assert p2_blocked.allowed is False
        assert p2_blocked.retry_after_seconds > 0

        p0_reserved = await governor.check_rpm_tpm("p:1", rpm_limit=4, tpm_limit=1000, estimated_tokens=100, lane=QoSLane.P0_INTERACTIVE)
        assert p0_reserved.allowed is True

        # 2. 原子性验证：TPM 不足拒绝时不得漏扣 RPM 令牌
        governor.reset()
        tpm_denied = await governor.check_rpm_tpm("p:atomic", rpm_limit=2, tpm_limit=100, estimated_tokens=80, lane=QoSLane.P2_BACKGROUND)
        assert tpm_denied.allowed is False
        # RPM 桶依然满额（2 个），因此消耗 2 次低 token 请求应全部成功
        d1 = await governor.check_rpm_tpm("p:atomic", rpm_limit=2, tpm_limit=100, estimated_tokens=10, lane=QoSLane.P0_INTERACTIVE)
        d2 = await governor.check_rpm_tpm("p:atomic", rpm_limit=2, tpm_limit=100, estimated_tokens=10, lane=QoSLane.P0_INTERACTIVE)
        assert d1.allowed is True and d2.allowed is True

        # 3. AIMD 乘性收缩与加性恢复
        assert governor.aimd_scale("p:aimd") == pytest.approx(1.0)
        assert governor.effective_limit("p:aimd", 100) == 100
        assert governor.record_congestion("p:aimd", retry_after_seconds=2.0) == pytest.approx(0.5)
        assert governor.effective_limit("p:aimd", 100) == 50
        assert governor.is_congested("p:aimd") is True
        assert governor.record_success("p:aimd") == pytest.approx(0.6)

        # 4. Redis Lua 路径与 Redis 故障本地优雅降级
        redis_buckets: dict[str, tuple[float, float]] = {}

        class _FakeRedis:
            def __init__(self, *, fail: bool = False) -> None:
                self.fail = fail
                self.eval_calls = 0

            async def eval(self, _script: str, numkeys: int, *keys_and_args: Any) -> list[Any]:
                self.eval_calls += 1
                if self.fail:
                    raise RedisError("redis unreachable")
                keys = list(keys_and_args[:numkeys])
                args = list(keys_and_args[numkeys:])
                now_ms = float(args[0])
                updated: list[tuple[str, float, float]] = []
                for idx, key in enumerate(keys):
                    offset = 1 + idx * 5
                    cap = float(args[offset])
                    refill_per_ms = float(args[offset + 1])
                    cost = float(args[offset + 2])
                    min_after = float(args[offset + 3])
                    prev = redis_buckets.get(key)
                    tokens = cap if prev is None else min(cap, prev[0] + max(0.0, now_ms - prev[1]) * refill_per_ms)
                    if tokens - cost < min_after - 1e-4:
                        deficit = (cost + min_after) - tokens
                        wait_ms = int((deficit / refill_per_ms) if refill_per_ms > 0 else 1000)
                        return [0, str(tokens), max(1, wait_ms)]
                    updated.append((key, tokens - cost, now_ms))
                for key, rem, ts in updated:
                    redis_buckets[key] = (rem, ts)
                return [1, str(min(item[1] for item in updated)), 0]

        fake_ok = _FakeRedis()
        r_ok = await governor.consume_many(
            [RateBucketSpec(key="k:rpm", limit=2, window_seconds=60.0, cost=1.0)],
            scope_key="p:redis",
            lane=QoSLane.P0_INTERACTIVE,
            redis_enabled=True,
            redis_factory=lambda: asyncio.sleep(0, result=fake_ok),
        )
        assert r_ok.allowed is True and r_ok.backend == "redis" and fake_ok.eval_calls == 1

        fake_down = _FakeRedis(fail=True)
        r_fallback = await governor.consume_many(
            [RateBucketSpec(key="k:fallback", limit=2, window_seconds=60.0, cost=1.0)],
            scope_key="p:redis",
            lane=QoSLane.P0_INTERACTIVE,
            redis_enabled=True,
            redis_factory=lambda: asyncio.sleep(0, result=fake_down),
        )
        assert r_fallback.allowed is True and r_fallback.backend == "local"
    finally:
        governor.reset()


@pytest.mark.anyio
async def test_resilience_p0_reservation_and_75_percent_p2_backoff() -> None:
    """验证通道利用率 >= 75% 时 P2 自动让路，始终为 P0 保底预留 >= 25% 且 >= 1 个槽位，且等待唤醒优先 P0。"""
    reset_resilience_state()
    registry = get_resilience_registry()

    assert p0_reserved_slots(1) == 1
    assert p0_reserved_slots(2) == 1
    assert p0_reserved_slots(4) == 1
    assert p0_reserved_slots(8) == 2
    assert p0_reserved_slots(10) == 3

    assert effective_lane_concurrency_limit(4, QoSLane.P0_INTERACTIVE) == 4
    assert effective_lane_concurrency_limit(4, QoSLane.P1_SYNC_SUBAGENT) == 3
    assert effective_lane_concurrency_limit(4, QoSLane.P2_BACKGROUND) == 3
    assert effective_lane_concurrency_limit(1, QoSLane.P0_INTERACTIVE) == 1
    assert effective_lane_concurrency_limit(1, QoSLane.P2_BACKGROUND) == 0

    # 1. max_concurrency=4：占用 3 槽（利用率 75%）后，P2 被拒绝让路，P0 立即可占第 4 槽
    held: list[str | None] = []
    try:
        for _ in range(3):
            held.append(
                await registry.acquire_concurrency_slot(
                    10,
                    max_concurrency=4,
                    wait_timeout_seconds=0.1,
                    qos_lane=QoSLane.P2_BACKGROUND,
                )
            )
        assert registry.provider_utilization(10, 4) == pytest.approx(0.75)

        with pytest.raises(ModelCircuitOpenError) as exc_info:
            await registry.acquire_concurrency_slot(
                10,
                max_concurrency=4,
                wait_timeout_seconds=0.05,
                qos_lane=QoSLane.P2_BACKGROUND,
            )
        assert exc_info.value.status_code == 429

        p0_token = await registry.acquire_concurrency_slot(
            10,
            max_concurrency=4,
            wait_timeout_seconds=0.1,
            qos_lane=QoSLane.P0_INTERACTIVE,
        )
        assert p0_token is not None
        assert registry.provider_utilization(10, 4) == pytest.approx(1.0)

        # 2. 满槽 4/4 时，同时排队等待的 P0 与 P2，在释放 1 个槽位后仅 P0 获得第 4 个保底槽位
        order: list[str] = []

        async def _wait_p2() -> None:
            try:
                tok = await registry.acquire_concurrency_slot(
                    10, max_concurrency=4, wait_timeout_seconds=0.15, qos_lane=QoSLane.P2_BACKGROUND
                )
                order.append("p2")
                await registry.release_concurrency_slot(10, tok)
            except ModelCircuitOpenError:
                order.append("p2_backed_off")

        async def _wait_p0() -> None:
            tok = await registry.acquire_concurrency_slot(
                10, max_concurrency=4, wait_timeout_seconds=0.5, qos_lane=QoSLane.P0_INTERACTIVE
            )
            order.append("p0")
            await registry.release_concurrency_slot(10, tok)

        t_p2 = asyncio.create_task(_wait_p2())
        await asyncio.sleep(0.01)
        t_p0 = asyncio.create_task(_wait_p0())
        await asyncio.sleep(0.01)

        await registry.release_concurrency_slot(10, p0_token)
        await asyncio.gather(t_p0, t_p2)
        assert order[0] == "p0"
        assert "p2_backed_off" in order
    finally:
        for tok in held:
            await registry.release_concurrency_slot(10, tok)


@pytest.mark.anyio
async def test_client_pool_httpx_response_hook_observes_success_and_error_ratelimit_headers() -> None:
    """验证 client_pool 注册的 httpx 响应钩子观测成功 200 与失败 429 响应的限流头并联动 P2 自动退避与恢复。"""
    reset_resilience_state()
    registry = get_resilience_registry()

    assert parse_reset_seconds("250ms") == pytest.approx(0.25)
    assert parse_reset_seconds("1m30s") == pytest.approx(90.0)
    assert parse_reset_seconds("12") == pytest.approx(12.0)

    snap = parse_rate_limit_headers(
        {
            "x-ratelimit-limit-requests": "100",
            "x-ratelimit-remaining-requests": "15",
            "x-ratelimit-reset-requests": "10s",
            "x-ratelimit-limit-tokens": "100000",
            "x-ratelimit-remaining-tokens": "80000",
        }
    )
    assert snap.requests_limit == 100 and snap.requests_remaining == 15 and snap.requests_reset_seconds == pytest.approx(10.0)

    mode = ["low_200"]

    def handler(_request: httpx.Request) -> httpx.Response:
        if mode[0] == "low_200":
            return httpx.Response(
                200,
                headers={
                    "x-ratelimit-limit-requests": "100",
                    "x-ratelimit-remaining-requests": "10",
                    "x-ratelimit-reset-requests": "12s",
                },
                json={"ok": True},
            )
        if mode[0] == "err_429":
            return httpx.Response(
                429,
                headers={
                    "Retry-After": "9",
                    "x-ratelimit-limit-tokens": "50000",
                    "x-ratelimit-remaining-tokens": "0",
                    "x-ratelimit-reset-tokens": "15s",
                },
                json={"error": {"message": "rate limited"}},
            )
        return httpx.Response(
            200,
            headers={
                "x-ratelimit-limit-requests": "100",
                "x-ratelimit-remaining-requests": "90",
                "x-ratelimit-reset-requests": "1s",
            },
            json={"ok": True},
        )

    pool = ProviderClientPool()
    profile = TransportProfile(provider_id=55, base_url="http://10.20.0.1/v1")
    client = pool.get_client(profile)
    # 保持 _build_http_client 注入的 event_hooks["response"]，仅替换传输层为 MockTransport（清空环境变量代理 mounts）
    client._transport = httpx.MockTransport(handler)
    client._mounts.clear()
    try:
        # 1. 成功 200 响应携带低水位 remaining=10/100 -> 立即进入恢复期，P2 退避，P0 放行
        resp1 = await client.get("http://10.20.0.1/v1/models")
        assert resp1.status_code == 200
        pstate = registry.get_provider_state(55)
        assert pstate.requests_limit == 100 and pstate.requests_remaining == 10
        assert registry.is_in_recovery(55) is True

        with pytest.raises(ModelCircuitOpenError) as p2_err:
            async with guarded_target_slot(
                501,
                55,
                max_concurrency=4,
                wait_timeout_seconds=0.1,
                lease_ttl_seconds=60.0,
                redis_enabled=False,
                qos_lane=QoSLane.P2_BACKGROUND,
            ):
                pass
        assert p2_err.value.status_code == 429

        async with guarded_target_slot(
            501,
            55,
            max_concurrency=4,
            wait_timeout_seconds=0.1,
            lease_ttl_seconds=60.0,
            redis_enabled=False,
            qos_lane=QoSLane.P0_INTERACTIVE,
        ) as guard:
            assert guard.slot_token is not None

        # 2. 失败 429 响应携带 Retry-After=9 -> AIMD 乘性收缩并延长恢复期
        mode[0] = "err_429"
        resp2 = await client.get("http://10.20.0.1/v1/models")
        assert resp2.status_code == 429
        assert registry.get_provider_state(55).tokens_remaining == 0
        assert registry.recovery_remaining(55) >= 8.0
        assert registry.rate_governor.aimd_scale("provider:55") <= 0.5

        # 3. 恢复后收到高余量 200 响应（90/100）-> 退出低水位恢复期，P2 恢复准入
        mode[0] = "healthy_200"
        resp3 = await client.get("http://10.20.0.1/v1/models")
        assert resp3.status_code == 200
        assert registry.get_provider_state(55).requests_remaining == 90
        assert registry.is_in_recovery(55) is False
        async with guarded_target_slot(
            501,
            55,
            max_concurrency=4,
            wait_timeout_seconds=0.1,
            lease_ttl_seconds=60.0,
            redis_enabled=False,
            qos_lane=QoSLane.P2_BACKGROUND,
        ) as p2_guard:
            assert p2_guard.slot_token is not None
    finally:
        await pool.close_all()


@pytest.mark.anyio
async def test_gateway_embed_rerank_qos_lane_passthrough_and_detailed_usage_typing(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 GatewayModel / embed_texts / rerank_documents 透传 qos_lane，且 reported_detailed_usage 返回强类型结构。"""
    reset_resilience_state()
    registry = get_resilience_registry()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/embeddings"):
            return httpx.Response(
                200,
                json={"data": [{"index": 0, "embedding": [0.1, 0.2]}], "usage": {"prompt_tokens": 5, "total_tokens": 5}},
            )
        if request.url.path.endswith("/rerank"):
            return httpx.Response(
                200,
                json={"results": [{"index": 0, "relevance_score": 0.95}], "usage": {"total_tokens": 8}},
            )
        if b'"stream":true' in request.content or b'"stream": true' in request.content:
            sse = (
                'data: {"id":"s1","choices":[{"delta":{"content":"流式答复"},"finish_reason":null}]}\n\n'
                'data: {"id":"s1","choices":[{"delta":{},"finish_reason":"stop"}],'
                '"usage":{"prompt_tokens":50,"completion_tokens":15,"total_tokens":65,'
                '"prompt_tokens_details":{"cached_tokens":20},"completion_tokens_details":{"reasoning_tokens":7}}}\n\n'
                "data: [DONE]\n\n"
            )
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=sse.encode("utf-8"))
        return httpx.Response(
            200,
            json={
                "id": "c1",
                "model": "qwen-max",
                "choices": [{"message": {"role": "assistant", "content": "同步答复"}, "finish_reason": "stop"}],
                "usage": {
                    "prompt_tokens": 100,
                    "completion_tokens": 25,
                    "total_tokens": 125,
                    "prompt_tokens_details": {"cached_tokens": 40},
                    "completion_tokens_details": {"reasoning_tokens": 10},
                },
            },
        )

    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)
    try:
        target = _target(701, 71, max_concurrency=4)
        # 模拟 provider 71 处于低水位恢复期：P2 必须退避，P0 正常服务
        registry.observe_response_headers(
            71,
            200,
            {"x-ratelimit-limit-requests": "100", "x-ratelimit-remaining-requests": "5", "x-ratelimit-reset-requests": "30s"},
        )

        p2_model = build_chat_model(targets=[target], request_context=RequestContext(tenant_id=1, qos_lane=QoSLane.P2_BACKGROUND))
        with pytest.raises(ModelCircuitOpenError):
            await model_request(p2_model, [user_msg("bg chat")])

        with pytest.raises(ModelCircuitOpenError):
            await embed_texts(target, ["hello"], qos_lane=QoSLane.P2_BACKGROUND)

        with pytest.raises(ModelCircuitOpenError):
            await rerank_documents(target, "q", ["doc"], request_context=RequestContext(qos_lane=QoSLane.P2_BACKGROUND))

        # P0 通道在低水位恢复期依旧畅通，且支持 chat / stream / embed / rerank
        p0_model = build_chat_model(targets=[target], request_context=RequestContext(tenant_id=1, qos_lane=QoSLane.P0_INTERACTIVE))
        reply = await model_request(p0_model, [user_msg("interactive chat")])
        usage = reported_detailed_usage(reply)
        assert isinstance(usage, DetailedModelUsage)
        assert usage.total_tokens == 125 and usage["total_tokens"] == 125
        assert usage.input_tokens == 100 and usage["input_tokens"] == 100
        assert usage.cached_input_tokens == 40 and usage["cached_input_tokens"] == 40
        assert usage.output_tokens == 25 and usage["output_tokens"] == 25
        assert usage.reasoning_tokens == 10 and usage["reasoning_tokens"] == 10
        assert usage.served_model_id == 701 and usage["served_model_id"] == 701
        assert usage.served_provider_id == 71 and usage["served_provider_id"] == 71
        assert usage.model_name == "qwen-max"

        async with model_request_stream(p0_model, [user_msg("stream chat")]) as stream:
            _ = [ev async for ev in stream]
            stream_reply = stream.get()
        stream_usage = reported_detailed_usage(stream_reply)
        assert isinstance(stream_usage, DetailedModelUsage)
        assert stream_usage.total_tokens == 65
        assert stream_usage.cached_input_tokens == 20
        assert stream_usage.reasoning_tokens == 7
        assert stream_usage.served_model_id == 701
        assert stream_usage.served_provider_id == 71

        emb = await embed_texts(target, ["hello"], qos_lane=QoSLane.P0_INTERACTIVE)
        assert emb.embeddings == [[0.1, 0.2]]
        rr = await rerank_documents(target, "q", ["doc"], qos_lane=QoSLane.P0_INTERACTIVE)
        assert len(rr.results) == 1

        # 兼容厂商自定义 details 键（如 DeepSeek prompt_cache_hit_tokens）及未上报 usage 时全 None 语义
        custom_resp = ModelResponse(
            parts=[TextPart(content="ok")],
            model_name="deepseek-r1",
            usage=RequestUsage(
                input_tokens=80,
                output_tokens=20,
                details={"prompt_cache_hit_tokens": 32, "output_reasoning_tokens": 11},
            ),
            provider_details={"served_model_id": 901, "provider_id": 91, "usage_reported": True},
        )
        custom_usage = reported_detailed_usage(custom_resp)
        assert custom_usage.cached_input_tokens == 32
        assert custom_usage.reasoning_tokens == 11
        assert custom_usage.served_model_id == 901
        assert custom_usage.served_provider_id == 91

        unreported = ModelResponse(
            parts=[TextPart(content="no-usage")],
            usage=RequestUsage(),
            provider_details={"served_model_id": 902, "served_provider_id": 92, "usage_reported": False},
        )
        unreported_usage = reported_detailed_usage(unreported)
        assert unreported_usage.total_tokens is None
        assert unreported_usage.input_tokens is None
        assert unreported_usage.cached_input_tokens is None
        assert unreported_usage.output_tokens is None
        assert unreported_usage.reasoning_tokens is None
        assert unreported_usage.served_model_id == 902
        assert unreported_usage.served_provider_id == 92
    finally:
        await mock_client.aclose()
