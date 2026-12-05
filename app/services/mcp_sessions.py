# -*- coding: utf-8 -*-
# @Time    : 2026-11-23 22:00:00
# @Author  : yangyuexiong
# @File    : mcp_sessions.py

"""由 Worker 持有 Run 的 MCP 会话；持久化归属、串行调用并显式终止丢失状态的运行。"""

import asyncio
import base64
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import timedelta
import hashlib
import hmac
import json
import time

from sqlalchemy import and_, or_, select, update, delete
from cryptography.fernet import Fernet
from uuid import uuid4

from app.core.enums.run import RunState
from app.core.settings import McpSettings
from app.models.agent_run import AgentRun
from app.models.run_mcp_session_lease import RunMcpSessionLease
from app.models.base import shanghai_now
from app.services import mcp_tools
from app.services.mcp_tools import is_mcp_timeout, is_session_terminated
from app.services.run_manager import TERMINAL_STATES, RunConflictError, fail_run_mcp_session_lost
from app.services.tool_delivery import ToolNotSentError
from app.services.tool_registry import ToolContext
from app.services.user_tools import load_run_tool, load_run_tools


class McpSessionLostError(ToolNotSentError):
    """会话状态不可恢复；本次未发送业务请求，不能悄悄新建会话继续原任务。"""


async def _stop_tasks(tasks: Sequence[asyncio.Task]) -> None:
    """取消协程任务并在屏蔽外部重复取消的前提下等待退出完成。"""
    for task in tasks:
        task.cancel()
    if tasks:
        closing = asyncio.gather(*tasks, return_exceptions=True)
        while not closing.done():
            try:
                await asyncio.shield(closing)
            except asyncio.CancelledError:
                continue


@dataclass
class _Entry:
    """同一任务内进入与退出 SDK 传输上下文，避免跨任务取消作用域。"""

    run_id: str
    key: tuple
    stateful: bool = False
    queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=1))
    created: float = field(default_factory=time.monotonic)
    touched: float = field(default_factory=time.monotonic)
    approval_paused_at: float | None = None
    task: asyncio.Task | None = None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class RunMcpSessions:
    """小接口封装连接归属、审批保活、资源配额、调用顺序与退出回收。"""

    def __init__(self, sessions, worker_id: str, *, settings: McpSettings | None = None) -> None:
        """每个 Worker 启动身份只构造一个池；重启不能继承进程内协议状态。"""
        self.sessions = sessions
        self.worker_id = worker_id
        self.settings = settings or McpSettings()
        self.entries: dict[tuple, _Entry] = {}
        self.lost: set[str] = set()
        self.lock = asyncio.Lock()
        self.closed = False

    async def _own(
        self,
        run_id: str,
        owner_id: int,
        lease_token: str,
        *,
        recheck_tools: bool = False,
        tool_id: int | None = None,
    ) -> None:
        """业务租约与资源归属分离；审批只释放业务租约，不转移 MCP 状态。"""
        async with self.sessions.begin() as db:
            run = await ToolContext(self.sessions, run_id, owner_id, lease_token).require_active(db, enabled=lambda item: item.id == run_id)
            if recheck_tools:
                if tool_id is not None:
                    await load_run_tool(db, run_id, owner_id, tool_id, settings=self.settings)
                else:
                    await load_run_tools(db, run_id, owner_id, settings=self.settings)
            if run is None or run.owner_id != owner_id or run.state != RunState.RUNNING or run.lease_token != lease_token:
                raise RunConflictError("MCP 会话调用未持有运行租约")
            now = shanghai_now(naive=True)
            if run.mcp_worker_id is not None and (run.mcp_worker_id != self.worker_id or run.mcp_owner_expires_at is None or run.mcp_owner_expires_at <= now):
                raise McpSessionLostError("MCP 会话拥有者已失效；原业务状态不能自动转移")
            result = await db.execute(
                update(AgentRun)
                .where(
                    AgentRun.id == run_id,
                    AgentRun.state == RunState.RUNNING,
                    AgentRun.lease_token == lease_token,
                    AgentRun.lease_expires_at > now,
                    (AgentRun.mcp_worker_id.is_(None) | (AgentRun.mcp_owner_expires_at > now)),
                    (AgentRun.mcp_worker_id.is_(None)) | (AgentRun.mcp_worker_id == self.worker_id),
                )
                .values(mcp_worker_id=self.worker_id, mcp_owner_expires_at=now + timedelta(seconds=30))
            )
            if result.rowcount != 1:
                raise RunConflictError("MCP 会话归属竞争失败")

    async def _close_entry(self, entry: _Entry) -> None:
        """移除并回收单个无状态或失效条目，不将整轮 Run 标记为会话丢失。"""
        async with self.lock:
            if self.entries.get(entry.key) is entry:
                self.entries.pop(entry.key, None)
        if entry.task is not None:
            await _stop_tasks((entry.task,))

    async def _restart_entry(self, entry: _Entry, factory, config, credentials) -> None:
        """无状态连接在空闲或会话丢失后停止旧任务并在同条目上透明重建协议会话。"""
        if entry.task is not None:
            await _stop_tasks((entry.task,))
            entry.task = None
        async with self.lock:
            if self.closed or entry.run_id in self.lost or self.entries.get(entry.key) is not entry:
                raise McpSessionLostError("MCP 会话已被清理，业务调用尚未发送")
            now = time.monotonic()
            entry.created = now
            entry.touched = now
            entry.approval_paused_at = None
            entry.task = asyncio.create_task(self._serve(entry, factory, config, credentials))

    async def invoke(
        self,
        *,
        run_id: str,
        owner_id: int,
        lease_token: str,
        connection_id: int | str,
        config,
        credentials,
        factory,
        operation,
        config_version=None,
        tool_id: int | None = None,
        stateful: bool | None = None,
        call_timeout: float | None = None,
    ):
        """按用户、Run、连接和配置凭据指纹隔离；同连接的业务请求串行执行。"""
        if self.closed or run_id in self.lost:
            raise McpSessionLostError("MCP 会话已关闭或过期，请核实已执行结果后发起新任务")
        entry_stateful = bool(stateful) if stateful is not None else bool(isinstance(config, dict) and config.get("stateful", False))
        fingerprint = hmac.new(
            self.settings.secret_key.encode(), json.dumps([config, credentials, config_version], sort_keys=True).encode(), hashlib.sha256
        ).hexdigest()
        key = (owner_id, run_id, connection_id, fingerprint)
        async with self.lock:
            if self.closed or run_id in self.lost:
                raise McpSessionLostError("MCP 会话已被清理，业务调用尚未发送")
            if any(item.key[:3] == key[:3] and item.key != key for item in self.entries.values()):
                self.lost.add(run_id)
                raise McpSessionLostError("同一连接的配置或凭据已变化，不能复用原会话")
            entry = self.entries.get(key)
            if entry is None:
                if (
                    len(self.entries) >= self.settings.session_max_per_worker
                    or sum(item.run_id == run_id for item in self.entries.values()) >= self.settings.session_max_per_run
                ):
                    raise ToolNotSentError("MCP 会话资源已达上限，请结束其他任务后重试")
                entry = _Entry(run_id, key, stateful=entry_stateful)
                self.entries[key] = entry
        async with entry.lock:
            try:
                await self._own(run_id, owner_id, lease_token, recheck_tools=True, tool_id=tool_id)
            except BaseException:
                if entry.task is None:
                    async with self.lock:
                        if self.entries.get(key) is entry:
                            self.entries.pop(key, None)
                raise
            now = time.monotonic()
            self._resume_after_approval(run_id, now)
            stale = entry.task is not None and (
                entry.task.done()
                or now - entry.touched >= self.settings.session_idle_seconds
                or now - entry.created >= self.settings.session_max_seconds
            )
            if run_id in self.lost:
                await self.close_run(run_id, lost=True)
                raise McpSessionLostError("MCP 会话已失效，不能自动重建浏览器等业务状态")
            if stale:
                if entry.stateful:
                    await self.close_run(run_id, lost=True)
                    raise McpSessionLostError("MCP 会话已失效，不能自动重建浏览器等业务状态")
                await self._restart_entry(entry, factory, config, credentials)
            elif entry.task is None:
                async with self.lock:
                    if self.closed or run_id in self.lost or self.entries.get(key) is not entry:
                        raise McpSessionLostError("MCP 会话已被清理，业务调用尚未发送")
                    entry.task = asyncio.create_task(self._serve(entry, factory, config, credentials))

            async def _dispatch_once():
                """向拥有者任务提交单次调用并在隔离超时后保留或按需关闭会话。"""
                future = asyncio.get_running_loop().create_future()
                entry.touched = time.monotonic()
                await entry.queue.put((operation, call_timeout, future))
                try:
                    if call_timeout is None:
                        return await future
                    try:
                        return await asyncio.wait_for(asyncio.shield(future), timeout=call_timeout + 2.0)
                    except TimeoutError:
                        if future.done() and not future.cancelled():
                            return future.result()
                        raise
                except TimeoutError:
                    if future.done() and not future.cancelled() and isinstance(future.exception(), TimeoutError):
                        raise
                    if entry.stateful:
                        await self.close_run(run_id, lost=True)
                    else:
                        await self._close_entry(entry)
                    raise

            try:
                return await _dispatch_once()
            except TimeoutError:
                raise
            except Exception as exc:
                if not entry.stateful and is_session_terminated(exc):
                    await self._restart_entry(entry, factory, config, credentials)
                    try:
                        return await _dispatch_once()
                    except TimeoutError:
                        raise
                    except BaseException:
                        await self._close_entry(entry)
                        raise
                if entry.stateful:
                    await self.close_run(run_id, lost=True)
                else:
                    await self._close_entry(entry)
                raise
            except BaseException:
                if entry.stateful:
                    await self.close_run(run_id, lost=True)
                else:
                    await self._close_entry(entry)
                raise
            finally:
                entry.touched = time.monotonic()

    async def _serve(self, entry: _Entry, factory, config, credentials) -> None:
        """连接、SDK 及每次操作都在拥有者任务中；单次超时保留会话继续服务。"""
        pending = None
        resource_id = None
        managed_session = None
        try:
            async with factory() as session:
                managed_session = session
                session_id = session.session_id
                if session_id:
                    now = shanghai_now(naive=True)
                    resource_id = str(uuid4())
                    payload = json.dumps(
                        {
                            "url": config,
                            "credentials": credentials,
                            "session_id": session_id,
                            "protocol_version": session.protocol_version,
                        }
                    )
                    async with self.sessions.begin() as db:
                        db.add(
                            RunMcpSessionLease(
                                id=resource_id,
                                run_id=entry.run_id,
                                encrypted_payload=_cipher(self.settings).encrypt(payload.encode()).decode(),
                                retired=False,
                                expires_at=now + timedelta(seconds=self.settings.session_max_seconds),
                                next_attempt_at=now,
                            )
                        )
                while True:
                    operation, op_timeout, pending = await entry.queue.get()
                    try:
                        if op_timeout is not None:
                            result = await asyncio.wait_for(operation(session), timeout=op_timeout)
                        else:
                            result = await operation(session)
                    except TimeoutError:
                        if not pending.done():
                            pending.set_exception(TimeoutError("MCP 单次操作超时"))
                        pending = None
                        continue
                    except Exception as exc:
                        if is_mcp_timeout(exc):
                            if not pending.done():
                                pending.set_exception(TimeoutError("MCP 单次操作超时"))
                            pending = None
                            continue
                        raise
                    if not pending.done():
                        pending.set_result(result)
                    pending = None
        except BaseException as exc:
            if entry.stateful:
                self.lost.add(entry.run_id)
            if pending is not None and not pending.done():
                pending.set_exception(exc if isinstance(exc, Exception) else McpSessionLostError("MCP 会话被中断"))
            while not entry.queue.empty():
                _, _, waiting = entry.queue.get_nowait()
                if not waiting.done():
                    waiting.set_exception(McpSessionLostError("MCP 协议初始化失败或连接已丢失"))
            # 初始化期间队列尚未来到也必须让调用者看见 task.done()。
        finally:
            if resource_id is not None:
                # 已确认删除才丢弃凭单；数据库不可用时保留给其他 Worker，不覆盖业务结果。
                with suppress(Exception):
                    async with self.sessions.begin() as db:
                        if managed_session is not None and managed_session.terminated:
                            await db.execute(delete(RunMcpSessionLease).where(RunMcpSessionLease.id == resource_id))
                        else:
                            await db.execute(update(RunMcpSessionLease).where(RunMcpSessionLease.id == resource_id).values(retired=True))

    def pause_for_approval(self, run_id: str) -> None:
        """人工审批等待不消耗既有协议会话的空闲或累计预算。"""
        now = time.monotonic()
        for entry in self.entries.values():
            if entry.run_id == run_id and entry.approval_paused_at is None:
                entry.approval_paused_at = now

    def _resume_after_approval(self, run_id: str, now: float) -> None:
        """恢复原连接的有效计时，不重建协议会话或清零此前已用预算。"""
        for entry in self.entries.values():
            if entry.run_id == run_id and entry.approval_paused_at is not None:
                waited = max(0.0, now - entry.approval_paused_at)
                entry.created += waited
                entry.touched += waited
                entry.approval_paused_at = None

    async def close_run(self, run_id: str, *, lost: bool = False) -> None:
        """取消会触发协议尽力通知及传输退出；不能撤回远端副作用。"""
        if lost:
            self.lost.add(run_id)
        async with self.lock:
            entries = [entry for entry in self.entries.values() if entry.run_id == run_id]
            for entry in entries:
                self.entries.pop(entry.key, None)
        tasks = [entry.task for entry in entries if entry.task is not None]
        await _stop_tasks(tasks)

    async def sweep(self) -> None:
        """审批期间暂停资源计时并保活归属，批量核对 Run 状态、归属与会话超时。"""
        for run_id in list(self.lost):
            async with self.sessions.begin() as db:
                await fail_lost_session(db, run_id)
                run = await db.get(AgentRun, run_id)
                if run is None or run.state in TERMINAL_STATES:
                    self.lost.discard(run_id)
        run_ids = {entry.run_id for entry in self.entries.values()}
        if not run_ids:
            return
        async with self.sessions() as db:
            rows = (await db.scalars(select(AgentRun).where(AgentRun.id.in_(run_ids)))).all()
        runs = {item.id: item for item in rows}
        for run_id in run_ids:
            run = runs.get(run_id)
            close = (
                run is None
                or run.state in TERMINAL_STATES
                or run.state == RunState.CANCEL_REQUESTED
                or run.mcp_worker_id != self.worker_id
            )
            if close:
                await self.close_run(run_id, lost=True)
                async with self.sessions.begin() as db:
                    await fail_lost_session(db, run_id)
                continue
            now = time.monotonic()
            waiting = run.state == RunState.WAITING_FOR_APPROVAL
            if waiting:
                self.pause_for_approval(run_id)
            else:
                self._resume_after_approval(run_id, now)
            entries = [entry for entry in self.entries.values() if entry.run_id == run_id]
            expired_entries = [
                entry
                for entry in entries
                if (entry.task is not None and entry.task.done())
                or not waiting
                and (
                    now - entry.created >= self.settings.session_max_seconds
                    or not entry.lock.locked()
                    and now - entry.touched >= self.settings.session_idle_seconds
                )
            ]
            if any(entry.stateful for entry in expired_entries):
                await self.close_run(run_id, lost=True)
                async with self.sessions.begin() as db:
                    await fail_lost_session(db, run_id)
                continue
            for entry in expired_entries:
                await self._close_entry(entry)
            if len(entries) - len(expired_entries) <= 0:
                continue
            async with self.sessions.begin() as db:
                heartbeat_at = shanghai_now(naive=True)
                renewed = await db.execute(
                    update(AgentRun)
                    .where(
                        AgentRun.id == run_id,
                        AgentRun.mcp_worker_id == self.worker_id,
                        AgentRun.state.in_((RunState.RUNNING, RunState.WAITING_FOR_APPROVAL)),
                    )
                    .values(mcp_owner_expires_at=heartbeat_at + timedelta(seconds=30))
                )
                if waiting and renewed.rowcount == 1:
                    await db.execute(
                        update(RunMcpSessionLease)
                        .where(RunMcpSessionLease.run_id == run_id, RunMcpSessionLease.retired.is_(False))
                        .values(expires_at=heartbeat_at + timedelta(seconds=self.settings.session_max_seconds))
                    )

    async def maintain(self) -> None:
        """独立于 Worker 执行循环轮询，长调用期间也核对资源状态。"""
        while True:
            try:
                async with self.sessions.begin() as db:
                    await expire_mcp_owners(db)
                await self.sweep()
            except Exception as exc:
                from loguru import logger

                logger.error("MCP 会话巡检失败：{}", type(exc).__name__)
            await asyncio.sleep(2)

    async def aclose(self) -> None:
        """进程正常退出时清理全部会话，等待中的 Run 明确结束。"""
        self.closed = True
        for run_id in {entry.run_id for entry in self.entries.values()}:
            await self.close_run(run_id, lost=True)
            with suppress(Exception):
                async with self.sessions.begin() as db:
                    await fail_lost_session(db, run_id)


def _cipher(settings: McpSettings | None = None) -> Fernet:
    """回收凭单使用部署 SECRET_KEY 派生的独立用途密钥，所有 Worker 需保持一致。"""
    key = hashlib.sha256(((settings or McpSettings()).secret_key + ":mcp-cleanup-v1").encode()).digest()
    return Fernet(base64.urlsafe_b64encode(key))


async def cleanup_abandoned_sessions(sessions, *, settings: McpSettings | None = None) -> int:
    """其他 Worker 可回收失主 HTTP 会话，只做控制请求，不继承或重放业务。"""
    now = shanghai_now(naive=True)
    async with sessions() as db:
        rows = (
            await db.scalars(
                select(RunMcpSessionLease)
                .join(AgentRun, AgentRun.id == RunMcpSessionLease.run_id)
                .where(
                    RunMcpSessionLease.next_attempt_at <= now,
                    or_(
                        RunMcpSessionLease.retired.is_(True),
                        and_(RunMcpSessionLease.expires_at <= now, AgentRun.mcp_owner_expires_at.is_(None)),
                        AgentRun.state.in_(TERMINAL_STATES),
                        AgentRun.mcp_owner_expires_at <= now,
                    ),
                )
                .limit(8)
            )
        ).all()
    cleaned = 0
    for resource in rows:
        if resource.retired or resource.expires_at <= now:
            async with sessions.begin() as db:
                await fail_lost_session(db, resource.run_id)
        succeeded = False
        try:
            payload = json.loads(_cipher(settings).decrypt(resource.encrypted_payload.encode()))
            succeeded = await mcp_tools.terminate_mcp_session(
                payload["url"],
                payload["credentials"],
                payload["session_id"],
                payload["protocol_version"],
                settings=settings,
            )
        except Exception:
            pass
        async with sessions.begin() as db:
            if succeeded or resource.expires_at + timedelta(hours=24) <= now:
                if not succeeded:
                    from loguru import logger

                    logger.warning("MCP 远端会话回收已超过重试期限 run_id={} resource_id={}", resource.run_id, resource.id)
                await db.execute(delete(RunMcpSessionLease).where(RunMcpSessionLease.id == resource.id))
                cleaned += 1
            else:
                await db.execute(update(RunMcpSessionLease).where(RunMcpSessionLease.id == resource.id).values(next_attempt_at=now + timedelta(seconds=60)))
    return cleaned


async def maintain_abandoned_sessions(sessions, *, settings: McpSettings | None = None) -> None:
    """独立回收控制循环；远端不可达时按凭单节流，不影响资源拥有者的心跳。"""
    while True:
        with suppress(Exception):
            await cleanup_abandoned_sessions(sessions, settings=settings)
        await asyncio.sleep(2)


async def fail_lost_session(db, run_id: str, *, expired_only: bool = False) -> None:
    """会话丢失不把 Run 重新排队；已执行写操作仍保留未知结果审计。"""
    await fail_run_mcp_session_lost(db, run_id, expired_only=expired_only)


async def expire_mcp_owners(db) -> int:
    """任意健康 Worker 回收崩溃拥有者的 Run；绝不接管并重放其业务调用。"""
    ids = (
        await db.scalars(
            select(AgentRun.id)
            .where(
                AgentRun.mcp_worker_id.is_not(None),
                AgentRun.mcp_owner_expires_at <= shanghai_now(naive=True),
                AgentRun.state.in_((RunState.RUNNING, RunState.WAITING_FOR_APPROVAL)),
            )
            .limit(100)
        )
    ).all()
    for run_id in ids:
        with suppress(RunConflictError):
            await fail_lost_session(db, run_id, expired_only=True)
    return len(ids)
