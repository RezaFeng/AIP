# -*- coding: utf-8 -*-
"""P1-16（Run SSE Last-Event-ID 崩溃越界回退 PG 重放）与 P1-17（SSO state 跨副本 Redis 原子防重放）回归测试。"""

import asyncio
from pathlib import Path
import time
from typing import Any
from urllib.parse import parse_qs, urlsplit

from authlib.jose import JsonWebKey, JsonWebToken
from authlib.oauth2.rfc7636 import create_s256_code_challenge
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
import httpx
import pytest
from redis.exceptions import RedisError

from app.core.custom_exception import CustomException
from app.core.tenant import tenant_scope
from app.schemas.auth import SetupAdminIn, SsoAuthorizeIn, SsoCallbackIn, SsoIdpConfigIn
from app.services.auth import sso as sso_module
from app.services.auth.identity import bootstrap_first_admin
from app.services.auth.sso import (
    complete_sso_callback,
    start_sso_authorize,
    update_platform_idp_config,
)
from app.services.runtime.attempts import append_system_ag_ui_events, claim_run, max_ag_ui_seq
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import attempt_from_run, create_run, drain_run_notifications
from app.services.runtime.streaming import bus as bus_module
from app.services.runtime.streaming.bus import buffered_tail_seq, publish_stream_entry, run_stream_key
from tests.support.ag_ui import extract_protocol_frames, parse_sse_frames
from tests.support.v2 import v2_test_env


def _ev_started(run_id: str, thread_id: str) -> dict[str, Any]:
    return {
        "type": "RUN_STARTED",
        "threadId": thread_id,
        "runId": run_id,
        "timestamp": 1000,
        "protocolVersion": "1.0",
    }


def _ev_text_delta(msg_id: str, delta: str) -> dict[str, Any]:
    return {
        "type": "TEXT_MESSAGE_CONTENT",
        "messageId": msg_id,
        "delta": delta,
        "timestamp": 1002,
    }


def _generate_rsa_jwk(kid: str = "sso-p1-key") -> tuple[bytes, dict[str, Any]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    public_pem = private_key.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    jwk = JsonWebKey.import_key(public_pem, {"kty": "RSA", "kid": kid, "use": "sig", "alg": "RS256"}).as_dict()
    return private_pem, {"keys": [jwk]}


def _mock_oidc_client(
    *,
    private_pem: bytes,
    kid: str,
    jwks: dict[str, Any],
    issuer: str,
    client_id: str,
    expected_code_challenge: str,
    expected_nonce: str,
    sub: str = "4a-sub-replica",
    email: str = "replica.sso@corp.internal",
) -> httpx.AsyncClient:
    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/jwks.json"):
            return httpx.Response(200, json=jwks)
        if request.url.path.endswith("/token"):
            form = parse_qs(request.content.decode("utf-8"))
            verifier = (form.get("code_verifier") or [""])[0]
            assert create_s256_code_challenge(verifier) == expected_code_challenge
            now = int(time.time())
            claims = {
                "iss": issuer,
                "aud": client_id,
                "iat": now,
                "exp": now + 600,
                "nonce": expected_nonce,
                "sub": sub,
                "email": email,
                "preferred_username": "replica_sso",
                "name": "Replica SSO",
            }
            id_token = JsonWebToken(["RS256"]).encode({"alg": "RS256", "kid": kid}, claims, private_pem).decode("utf-8")
            return httpx.Response(
                200,
                json={
                    "access_token": "upstream-4a-token",
                    "token_type": "Bearer",
                    "expires_in": 3600,
                    "id_token": id_token,
                },
            )
        return httpx.Response(404, json={"error": "not_found"})

    return httpx.AsyncClient(transport=httpx.MockTransport(_handler))


class _FakeAtomicRedis:
    """模拟多副本共享 Redis：支持原子 SET key value NX EX ttl。"""

    def __init__(self) -> None:
        self._store: dict[str, tuple[str, float | None]] = {}
        self.set_calls: list[tuple[str, str, bool, int | None]] = []

    async def set(
        self,
        key: str,
        value: str,
        *,
        nx: bool = False,
        ex: int | None = None,
    ) -> bool | None:
        now = time.monotonic()
        self.set_calls.append((key, value, nx, ex))
        existing = self._store.get(key)
        if existing is not None:
            _val, expires_at = existing
            if expires_at is not None and expires_at <= now:
                self._store.pop(key, None)
            elif nx:
                return None
        expires_at = (now + ex) if ex is not None else None
        self._store[key] = (value, expires_at)
        return True


class _BrokenRedis:
    """模拟 Redis 故障，验证启用 Redis 时 SSO state 防重放 fail-closed。"""

    async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool | None:
        raise RedisError("redis connection lost")


@pytest.mark.anyio
async def test_sse_last_event_id_overflow_clamps_to_pg_tail_and_replays_after_crash(tmp_path: Path) -> None:
    """P1-16：Worker 崩溃且缓冲失效后，携带越界 Last-Event-ID 重连不得返 400，应钳制至 PG 权威尾部继续追赶。"""
    async with v2_test_env(
        tmp_path,
        db_name="p1-sse-crash.db",
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        headers = env.auth("admin")

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                run = await create_run(
                    db,
                    1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=512,
                    model_id=1,
                    input_text="worker-crash-reconnect",
                    request_key="p1-sse-crash-1",
                )
                claimed = await claim_run(db, run.id)
                run_id = claimed.id
                thread_id = claimed.thread_id
                attempt = attempt_from_run(claimed)
                await append_system_ag_ui_events(db, claimed, [_ev_started(run_id, thread_id)])

        # 模拟 Worker 崩溃前通过流缓冲向客户端推送未折叠增量帧 2..5（未落盘 PG）
        stream_key = run_stream_key(run_id)
        for seq in range(2, 6):
            await publish_stream_entry(
                stream_key,
                {
                    "kind": "ag_ui",
                    "sequence": seq,
                    "prev_seq": seq - 1,
                    "event": _ev_text_delta("msg-crashed", f"tok-{seq}"),
                },
                redis_enabled=False,
            )
        assert await buffered_tail_seq(run_id, redis_enabled=False) == 5
        async with env.sessions() as db:
            assert await max_ag_ui_seq(db, run_id) == 1

        # 模拟 Worker 崩溃 + Redis/内存缓冲清空：仅剩 PG 权威事件 seq=1
        bus_module._LOCAL_STREAMS.pop(stream_key, None)
        assert await buffered_tail_seq(run_id, redis_enabled=False) == 0

        async def _finish_run_on_pg() -> None:
            await asyncio.sleep(0.08)
            async with env.sessions() as db:
                async with db.begin():
                    with tenant_scope(1):
                        await complete_run(db, run_id, attempt, final_text="崩溃恢复后的最终答复")
                await drain_run_notifications(db, redis_enabled=False)

        finisher = asyncio.create_task(_finish_run_on_pg())
        try:
            resp = await env.client.get(
                f"/api/v2/runs/{run_id}/stream",
                headers={**headers, "Last-Event-ID": f"{run_id}:5"},
            )
        finally:
            await finisher

        assert resp.status_code == 200, resp.text
        raw_frames = parse_sse_frames(resp.text)
        proto_frames = extract_protocol_frames(raw_frames, run_id)
        # 钳制回退到 PG 尾部 seq=1 后，从 seq=2 起连续追赶直至 RUN_FINISHED
        assert proto_frames, "应从 PG 权威尾部继续重放后续事件"
        assert proto_frames[0][0] == 2
        assert [seq for seq, _ in proto_frames] == list(range(2, 2 + len(proto_frames)))
        assert proto_frames[-1][1]["type"] == "RUN_FINISHED"
        assert any(ev.get("type") == "TEXT_MESSAGE_CONTENT" and "崩溃恢复后的最终答复" in str(ev.get("delta", "")) for _, ev in proto_frames)


@pytest.mark.anyio
async def test_sse_overflow_contracts_zero_pg_clamp_and_explicit_after_400(tmp_path: Path) -> None:
    """验证 Last-Event-ID 越界回退至 0、终态越界回退 200，同时严格保留显式 ?after 越界与非法 Last-Event-ID 400 契约。"""
    async with v2_test_env(
        tmp_path,
        db_name="p1-sse-contracts.db",
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        headers = env.auth("admin")

        # 1. PG 尚无任何 AG-UI 事件（max_ag_ui_seq == 0），携带越界 Last-Event-ID 应钳制到 0 并从 seq=1 完整重放
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                run = await create_run(
                    db,
                    1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=512,
                    model_id=1,
                    input_text="zero-pg-reconnect",
                    request_key="p1-sse-zero-1",
                )
                claimed = await claim_run(db, run.id)
                run_id = claimed.id
                attempt = attempt_from_run(claimed)

        async def _complete_from_zero() -> None:
            await asyncio.sleep(0.08)
            async with env.sessions() as db:
                async with db.begin():
                    with tenant_scope(1):
                        await append_system_ag_ui_events(db, claimed, [_ev_started(run_id, claimed.thread_id)])
                        await complete_run(db, run_id, attempt, final_text="零基线追赶完成")
                await drain_run_notifications(db, redis_enabled=False)

        finisher = asyncio.create_task(_complete_from_zero())
        try:
            zero_resp = await env.client.get(
                f"/api/v2/runs/{run_id}/stream",
                headers={**headers, "Last-Event-ID": f"{run_id}:4"},
            )
        finally:
            await finisher

        assert zero_resp.status_code == 200, zero_resp.text
        zero_protos = extract_protocol_frames(parse_sse_frames(zero_resp.text), run_id)
        assert zero_protos[0][0] == 1
        assert zero_protos[0][1]["type"] == "RUN_STARTED"
        assert zero_protos[-1][1]["type"] == "RUN_FINISHED"

        total_pg_seq = zero_protos[-1][0]

        # 2. 终态运行携带越界 Last-Event-ID -> 钳制到权威尾部，200 正常收口（不返回 400）
        terminal_overflow = await env.client.get(
            f"/api/v2/runs/{run_id}/stream",
            headers={**headers, "Last-Event-ID": f"{run_id}:{total_pg_seq + 9}"},
        )
        assert terminal_overflow.status_code == 200, terminal_overflow.text
        term_frames = parse_sse_frames(terminal_overflow.text)
        assert extract_protocol_frames(term_frames, run_id) == []
        assert any(name == "y-point.run-state" and data.get("state") == "completed" for _, name, data in term_frames)

        # 3. 无 Last-Event-ID 仅传显式 ?after=<overflow> -> 必须仍返回 400
        explicit_after_overflow = await env.client.get(
            f"/api/v2/runs/{run_id}/stream?after={total_pg_seq + 1}",
            headers=headers,
        )
        assert explicit_after_overflow.status_code == 400

        # 4. Last-Event-ID 未越界但显式 ?after=<overflow> -> 仍返回 400
        mixed_after_overflow = await env.client.get(
            f"/api/v2/runs/{run_id}/stream?after={total_pg_seq + 5}",
            headers={**headers, "Last-Event-ID": f"{run_id}:1"},
        )
        assert mixed_after_overflow.status_code == 400

        # 5. 格式非法或 run_id 不匹配的 Last-Event-ID -> 仍返回 400
        for bad_id in ("wrong-run:1", f"{run_id}:abc", "no-colon-id", f"{run_id}:{'9' * 21}"):
            bad_resp = await env.client.get(
                f"/api/v2/runs/{run_id}/stream",
                headers={**headers, "Last-Event-ID": bad_id},
            )
            assert bad_resp.status_code == 400, f"bad Last-Event-ID={bad_id!r} should return 400"


@pytest.mark.anyio
async def test_sso_state_cross_replica_redis_atomic_anti_replay_and_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-17：Redis 启用时使用原子 SET NX EX 跨副本拦截 SSO state 重放；Redis 故障 fail-closed；无 Redis 保留本地有界字典。"""
    private_pem, jwks = _generate_rsa_jwk("p1-sso-k1")
    fake_redis = _FakeAtomicRedis()

    async def _get_fake_redis() -> _FakeAtomicRedis:
        return fake_redis

    monkeypatch.setattr(sso_module, "get_redis_pool", _get_fake_redis, raising=False)
    sso_module._CONSUMED_STATES.clear()

    async with v2_test_env(tmp_path, db_name="p1-sso-redis.db", users=(), login_users=False) as env:
        async with env.sessions() as db:
            admin = await bootstrap_first_admin(
                db,
                SetupAdminIn(username="sso_root", password="StrongPassword123!", mail="sso.root@corp.internal"),
            )
            await update_platform_idp_config(
                db,
                actor_id=admin.id,
                body=SsoIdpConfigIn(
                    enabled=True,
                    provider_key="corp-4a-ha",
                    issuer="https://4a-ha.corp.internal",
                    authorization_endpoint="https://4a-ha.corp.internal/oauth2/authorize",
                    token_endpoint="https://4a-ha.corp.internal/oauth2/token",
                    jwks_uri="https://4a-ha.corp.internal/.well-known/jwks.json",
                    client_id="ypoint-ha",
                    client_secret="ha-secret",
                ),
            )
            authz = await start_sso_authorize(
                db,
                SsoAuthorizeIn(redirect_uri="https://ypoint.corp.internal/sso/callback"),
            )
            q = parse_qs(urlsplit(authz.authorization_url).query)
            mock_http = _mock_oidc_client(
                private_pem=private_pem,
                kid="p1-sso-k1",
                jwks=jwks,
                issuer="https://4a-ha.corp.internal",
                client_id="ypoint-ha",
                expected_code_challenge=q["code_challenge"][0],
                expected_nonce=q["nonce"][0],
            )
            async with mock_http:
                # 1. 副本 A 首次回调成功，并通过 Redis SET <key> 1 NX EX <ttl> 原子占位
                cb = await complete_sso_callback(
                    db,
                    SsoCallbackIn(
                        code="code-ha-1",
                        state=authz.state,
                        redirect_uri="https://ypoint.corp.internal/sso/callback",
                    ),
                    http_client=mock_http,
                )
                assert cb.user.username == "replica_sso"
                assert len(fake_redis.set_calls) == 1
                key, val, nx_flag, ttl_ex = fake_redis.set_calls[0]
                assert key and val == "1" and nx_flag is True
                assert ttl_ex is not None and 1 <= ttl_ex <= 601

                # 2. 清空进程内字典模拟全新副本 B：重放同一 state 必须被 Redis 原子拦截返回 400 SSO_STATE_REPLAYED
                sso_module._CONSUMED_STATES.clear()
                with pytest.raises(CustomException) as exc_replay:
                    await complete_sso_callback(
                        db,
                        SsoCallbackIn(
                            code="code-ha-1",
                            state=authz.state,
                            redirect_uri="https://ypoint.corp.internal/sso/callback",
                        ),
                        http_client=mock_http,
                    )
                assert exc_replay.value.status_code == 400
                assert exc_replay.value.error_code == "SSO_STATE_REPLAYED"
                assert len(fake_redis.set_calls) == 2

            # 3. 启用 Redis 但 Redis 故障时必须 fail-closed（503 SSO_UNAVAILABLE），不得静默降级放行跨副本重放
            authz_outage = await start_sso_authorize(
                db,
                SsoAuthorizeIn(redirect_uri="https://ypoint.corp.internal/sso/callback"),
            )

            async def _get_broken_redis() -> _BrokenRedis:
                return _BrokenRedis()

            monkeypatch.setattr(sso_module, "get_redis_pool", _get_broken_redis, raising=False)
            with pytest.raises(CustomException) as exc_outage:
                await complete_sso_callback(
                    db,
                    SsoCallbackIn(
                        code="code-outage",
                        state=authz_outage.state,
                        redirect_uri="https://ypoint.corp.internal/sso/callback",
                    ),
                )
            assert exc_outage.value.status_code == 503
            assert exc_outage.value.error_code == "SSO_UNAVAILABLE"

            # 4. 无 Redis 环境（连接池未初始化）：退回有界进程内字典防重放
            async def _no_redis() -> Any:
                raise RuntimeError("Redis 连接池未初始化")

            monkeypatch.setattr(sso_module, "get_redis_pool", _no_redis, raising=False)
            sso_module._CONSUMED_STATES.clear()
            authz_local = await start_sso_authorize(
                db,
                SsoAuthorizeIn(redirect_uri="https://ypoint.corp.internal/sso/callback"),
            )
            q_local = parse_qs(urlsplit(authz_local.authorization_url).query)
            mock_local = _mock_oidc_client(
                private_pem=private_pem,
                kid="p1-sso-k1",
                jwks=jwks,
                issuer="https://4a-ha.corp.internal",
                client_id="ypoint-ha",
                expected_code_challenge=q_local["code_challenge"][0],
                expected_nonce=q_local["nonce"][0],
            )
            async with mock_local:
                cb_local = await complete_sso_callback(
                    db,
                    SsoCallbackIn(
                        code="code-local-1",
                        state=authz_local.state,
                        redirect_uri="https://ypoint.corp.internal/sso/callback",
                    ),
                    http_client=mock_local,
                )
                assert cb_local.user.username == "replica_sso"
                with pytest.raises(CustomException) as exc_local_replay:
                    await complete_sso_callback(
                        db,
                        SsoCallbackIn(
                            code="code-local-1",
                            state=authz_local.state,
                            redirect_uri="https://ypoint.corp.internal/sso/callback",
                        ),
                        http_client=mock_local,
                    )
                assert exc_local_replay.value.status_code == 400
                assert exc_local_replay.value.error_code == "SSO_STATE_REPLAYED"


@pytest.mark.anyio
async def test_sso_state_concurrent_redis_race_and_local_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """并发跨副本消费同一 state 仅允许 1 次成功；无 Redis 本地字典严格受 _CONSUMED_STATE_MAX 有界约束。"""
    fake_redis = _FakeAtomicRedis()

    async def _get_fake_redis() -> _FakeAtomicRedis:
        return fake_redis

    monkeypatch.setattr(sso_module, "get_redis_pool", _get_fake_redis, raising=False)
    sso_module._CONSUMED_STATES.clear()

    now_ts = time.time()
    sealed = sso_module._seal_sso_state({"jti": "race-jti-001", "exp": now_ts + 300})

    async def _attempt() -> str:
        try:
            await sso_module._unseal_sso_state(sealed)
            return "ok"
        except CustomException as exc:
            return exc.error_code

    outcomes = await asyncio.gather(_attempt(), _attempt(), _attempt())
    assert outcomes.count("ok") == 1
    assert outcomes.count("SSO_STATE_REPLAYED") == 2

    # 本地字典有界淘汰校验
    monkeypatch.setattr(sso_module, "_CONSUMED_STATE_MAX", 4)
    sso_module._CONSUMED_STATES.clear()
    for idx in range(6):
        await sso_module._consume_state_jti(f"local-jti-{idx}", now_ts + 300, redis_enabled=False)
    assert len(sso_module._CONSUMED_STATES) <= 4
    assert "local-jti-5" in sso_module._CONSUMED_STATES
