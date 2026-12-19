"""Stage 5E：引用计数模型客户端连接池、平滑排空、立即撤权中止、取消/异常清理与停机收尾验证。"""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest

from app.services.providers.client_pool import (
    ClientPoolShutdownError,
    ProviderClientPool,
    TransportProfile,
)


class _TrackedAsyncClient(httpx.AsyncClient):
    """可追踪关闭次数与可注入关闭异常的受控 AsyncClient。"""

    def __init__(self, tag: str, *, close_error: Exception | None = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.tag = tag
        self.close_calls = 0
        self._close_error = close_error

    async def aclose(self) -> None:
        self.close_calls += 1
        await super().aclose()
        if self._close_error is not None:
            raise self._close_error


def _profile(pid: int = 1, version: int = 1, url: str = "https://v1.example/v1") -> TransportProfile:
    return TransportProfile(provider_id=pid, base_url=url, provider_version=version)


@pytest.mark.anyio
async def test_blocked_stream_during_config_switch_drains_cleanly_and_new_request_uses_new_instance() -> None:
    """首个请求在受控流中阻塞时切换配置：第二个请求立即使用新实例，首个流正常结束后旧实例恰好关闭一次。"""
    created: list[_TrackedAsyncClient] = []

    def _factory(profile: TransportProfile) -> httpx.AsyncClient:
        c = _TrackedAsyncClient(f"p{profile.provider_id}-v{profile.provider_version}")
        created.append(c)
        return c

    pool = ProviderClientPool(client_factory=_factory)
    stream_entered = asyncio.Event()
    release_stream = asyncio.Event()
    seen_tags: list[str] = []

    async def _req1() -> None:
        async with pool.borrow(_profile(1, version=1, url="https://v1.example/v1")) as lease:
            assert isinstance(lease.client, _TrackedAsyncClient)
            seen_tags.append(lease.client.tag)
            stream_entered.set()
            await release_stream.wait()
            # 流尚未结束期间旧客户端绝不能被提前关闭
            assert lease.client.is_closed is False
            assert lease.client.close_calls == 0

    t1 = asyncio.create_task(_req1())
    await stream_entered.wait()
    assert pool.total_active_leases == 1

    # 普通配置变更失效（abort_active=False）
    errors = await pool.invalidate_async(1, abort_active=False, reason="config_changed")
    assert errors == []
    assert created[0].close_calls == 0  # 在途流未结束，不能提前关闭！
    assert pool.retired_entry_count == 1

    # 第二个请求立即获取 v2 新实例
    async with pool.borrow(_profile(1, version=2, url="https://v2.example/v1")) as lease2:
        assert isinstance(lease2.client, _TrackedAsyncClient)
        assert lease2.client is not created[0]
        assert lease2.client.tag == "p1-v2"
        assert pool.total_active_leases == 2

    # 放行第一个请求 -> 正常结束后旧 v1 客户端立即恰好关闭一次
    release_stream.set()
    await t1
    assert created[0].close_calls == 1
    assert created[0].is_closed is True
    assert created[1].close_calls == 0
    assert pool.retired_entry_count == 0
    assert pool.total_active_leases == 0

    # 停机关闭剩余 v2 实例
    shutdown_errs = await pool.close_all(drain_timeout_seconds=1.0)
    assert shutdown_errs == []
    assert created[0].close_calls == 1
    assert created[1].close_calls == 1
    assert pool.active_entry_count == 0
    assert pool.retired_entry_count == 0


@pytest.mark.anyio
async def test_immediate_key_revocation_aborts_active_stream_and_records_reason() -> None:
    """立即撤销密钥时主动触发中止回调并记录原因，立即关闭旧实例且重复失效不重复关闭。"""
    created: list[_TrackedAsyncClient] = []
    pool = ProviderClientPool(client_factory=lambda p: (created.append(c := _TrackedAsyncClient(f"v{p.provider_version}")) or c))

    entered = asyncio.Event()
    aborted = asyncio.Event()
    reasons: list[str] = []

    async def _req() -> None:
        async with pool.borrow(_profile(1, version=1)) as lease:
            lease.register_abort_callback(lambda r: (reasons.append(r), aborted.set()))
            entered.set()
            await aborted.wait()
            assert lease.is_aborted is True
            assert lease.abort_reason == "credentials_revoked"

    task = asyncio.create_task(_req())
    await entered.wait()

    await pool.invalidate_async(1, abort_active=True, reason="credentials_revoked")
    # 重复失效多次：绝不重复关闭或报错
    await pool.invalidate_async(1, abort_active=True, reason="credentials_revoked")
    pool.invalidate(1, abort_active=True, reason="credentials_revoked")
    await task

    assert reasons == ["credentials_revoked"]
    assert len(created) == 1
    assert created[0].close_calls == 1
    assert created[0].is_closed is True
    assert pool.active_entry_count == 0
    assert pool.retired_entry_count == 0
    assert pool.total_active_leases == 0


@pytest.mark.anyio
async def test_concurrent_probe_cancellation_early_exit_and_init_failure_zero_leaks() -> None:
    """覆盖并发探测共享借用、取消/异常归还一次、以及连接创建失败不破坏现有槽位。"""
    created: list[_TrackedAsyncClient] = []
    fail_next = {"flag": False}

    def _factory(profile: TransportProfile) -> httpx.AsyncClient:
        if fail_next["flag"]:
            fail_next["flag"] = False
            raise RuntimeError("socket init failed")
        c = _TrackedAsyncClient(f"v{profile.provider_version}")
        created.append(c)
        return c

    pool = ProviderClientPool(client_factory=_factory)

    # 1. 两个并发借用（如 chat + probe）共享同一实例，切换配置后等到双方都退出才关闭恰好一次
    both_in = asyncio.Event()
    gate_a = asyncio.Event()
    gate_b = asyncio.Event()
    in_count = 0

    async def _worker(gate: asyncio.Event, *, raise_err: bool = False) -> None:
        nonlocal in_count
        async with pool.borrow(_profile(2, version=1)) as lease:
            assert lease.client is created[0]
            in_count += 1
            if in_count == 2:
                both_in.set()
            await gate.wait()
            if raise_err:
                raise ValueError("downstream error")

    ta = asyncio.create_task(_worker(gate_a))
    tb = asyncio.create_task(_worker(gate_b, raise_err=True))
    await both_in.wait()
    assert pool.total_active_leases == 2

    pool.invalidate(2, abort_active=False, reason="config_changed")
    gate_a.set()
    await ta
    assert created[0].close_calls == 0  # tb 仍未退出

    gate_b.set()
    with pytest.raises(ValueError, match="downstream error"):
        await tb
    assert created[0].close_calls == 1  # 最后一个借用异常退出后恰好关闭一次
    assert pool.total_active_leases == 0

    # 2. 取消任务期间借用计数严格归零
    cancel_entered = asyncio.Event()

    async def _cancellable() -> None:
        async with pool.borrow(_profile(3, version=1)):
            cancel_entered.set()
            await asyncio.sleep(10)

    tc = asyncio.create_task(_cancellable())
    await cancel_entered.wait()
    assert pool.total_active_leases == 1
    tc.cancel()
    with pytest.raises(asyncio.CancelledError):
        await tc
    assert pool.total_active_leases == 0

    # 3. 切换配置时新连接构造失败：原槽位保持可用，零残余泄漏
    fail_next["flag"] = True
    with pytest.raises(RuntimeError, match="socket init failed"):
        async with pool.borrow(_profile(3, version=2, url="https://v2.example/v1")):
            pass
    assert pool.total_active_leases == 0
    async with pool.borrow(_profile(3, version=1)) as ok_lease:
        assert ok_lease.client.is_closed is False

    await pool.close_all(drain_timeout_seconds=1.0)
    assert all(c.close_calls == 1 for c in created)
    assert pool.active_entry_count == 0
    assert pool.retired_entry_count == 0


@pytest.mark.anyio
async def test_shutdown_blocks_new_leases_awaits_deadline_force_closes_and_collects_errors() -> None:
    """停机先阻断新借用，在期限内等待正常流结束，超期后强制关闭残余实例并收集关闭错误。"""
    created: list[_TrackedAsyncClient] = []

    def _factory(profile: TransportProfile) -> httpx.AsyncClient:
        err = RuntimeError("close-boom") if profile.provider_id == 10 else None
        c = _TrackedAsyncClient(f"p{profile.provider_id}", close_error=err)
        created.append(c)
        return c

    pool = ProviderClientPool(client_factory=_factory)
    stuck_entered = asyncio.Event()
    stuck_release = asyncio.Event()
    stuck_aborted: list[str] = []

    async def _stuck() -> None:
        async with pool.borrow(_profile(10, version=1)) as lease:
            lease.register_abort_callback(lambda r: stuck_aborted.append(r))
            stuck_entered.set()
            await stuck_release.wait()

    t_stuck = asyncio.create_task(_stuck())
    await stuck_entered.wait()

    shutdown_task = asyncio.create_task(pool.close_all(drain_timeout_seconds=0.06))
    await asyncio.sleep(0.01)

    # 停机排空期间拒绝新的借用
    with pytest.raises(ClientPoolShutdownError):
        async with pool.borrow(_profile(11, version=1)):
            pass

    errors = await shutdown_task
    assert len(errors) == 1 and isinstance(errors[0], RuntimeError) and str(errors[0]) == "close-boom"
    assert stuck_aborted == ["drain_timeout"]
    assert created[0].close_calls == 1

    stuck_release.set()
    await t_stuck
    assert created[0].close_calls == 1  # 已关闭过的实例绝不二次关闭
    assert pool.total_active_leases == 0
    assert pool.active_entry_count == 0
    assert pool.retired_entry_count == 0


@pytest.mark.anyio
async def test_borrow_cancelled_during_close_idle_retired_releases_lease() -> None:
    """在 borrow() 清理零引用退役客户端期间被取消时，必须通过 finally 释放新租约，绝不泄漏 active_leases。"""
    close_entered = asyncio.Event()
    never_finish = asyncio.Event()
    created: list[_TrackedAsyncClient] = []

    class _BlockingCloseClient(_TrackedAsyncClient):
        async def aclose(self) -> None:
            if self.tag == "v1":
                close_entered.set()
                await never_finish.wait()
            await super().aclose()

    def _factory(profile: TransportProfile) -> Any:
        c = _BlockingCloseClient(f"v{profile.provider_version}")
        created.append(c)
        return c

    pool = ProviderClientPool(client_factory=_factory)

    # 先创建 v1 并归还，然后同步退役（active_leases=0，停留在 _retired 中）
    async with pool.borrow(_profile(version=1)):
        pass
    pool.invalidate(1)
    assert pool.retired_entry_count == 1
    assert pool.total_active_leases == 0

    async def _borrow_v2() -> None:
        async with pool.borrow(_profile(version=2)):
            pass

    task = asyncio.create_task(_borrow_v2())
    await asyncio.wait_for(close_entered.wait(), timeout=2.0)
    assert pool.total_active_leases == 1

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert pool.total_active_leases == 0
    assert pool.active_entry_count == 1
    errs = await pool.close_all(drain_timeout_seconds=0.5)
    assert errs == []
    assert created[1].close_calls == 1
    assert pool.total_active_leases == 0
    assert pool.active_entry_count == 0
    assert pool.retired_entry_count == 0
