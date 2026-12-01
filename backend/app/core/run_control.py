"""运行控制层：把身份、Run Store、独立执行任务与取消信号连接起来。

重要区别：SSE 的 anext() 任务只负责“取下一条消息”，不是整次推理任务。
不能把 asyncio.current_task() 随手登记为运行句柄，否则可能只取消一次取数。
这里为每个 Run 创建固定的后台执行器；HTTP 取消接口只设置 Event，不直接
取消 HTTP 请求、SSE 心跳任务或执行器本身。执行器负责取消模型并等待资源清理。
"""

import asyncio
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from uuid import uuid4

from .agent_loop import AgentLoop
from .auth import Principal
from .run_event import RunEvent
from .run_store import (
    TERMINAL_STATUSES, RunCancellationRequested, RunNotFoundError,
    RunSnapshot, RunStore,
)

logger = logging.getLogger(__name__)


@dataclass
class _Execution:
    """只在本进程使用，绝不通过 API 序列化任务对象。"""

    cancel_requested: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task[None] | None = None


@dataclass(frozen=True)
class CancelResult:
    run: RunSnapshot
    outcome: str  # cancel_requested 或 already_finished，不把“已请求”谎报成“已退出”。


class RunControl:
    """单事件循环的运行控制器；权限检查与所有执行入口共用同一 Run Store。"""

    def __init__(self, agent: AgentLoop, store: RunStore):
        self.agent = agent
        self.store = store
        self._active: dict[str, _Execution] = {}
        self._lock = asyncio.Lock()
        self._closing = False

    async def start(self, prompt: str, principal: Principal) -> RunSnapshot:
        """先建档，再登记固定执行器；返回时 Run 已可被查询或立即取消。"""
        async with self._lock:
            if self._closing:
                raise RuntimeError("服务正在关闭")
            run_id = str(uuid4())
            await self.store.create_run(run_id, principal.user_id)
            execution = _Execution()
            self._active[run_id] = execution
            execution.task = asyncio.create_task(
                self._execute(run_id, prompt, execution), name=f"run:{run_id}",
            )
        return await self.store.get_run(run_id)

    async def get_run(self, run_id: str, principal: Principal) -> RunSnapshot:
        """仅本人或管理员可见；他人和未知 ID 均为 404，避免泄露存在性。"""
        snapshot = await self.store.get_run(run_id)
        if not principal.is_admin and snapshot.owner_id != principal.user_id:
            raise RunNotFoundError(run_id)
        return snapshot

    async def list_active(self, principal: Principal) -> list[RunSnapshot]:
        return [
            run for run in await self.store.list_runs()
            if run.status not in TERMINAL_STATUSES
            and (principal.is_admin or run.owner_id == principal.user_id)
        ]

    async def cancel(
        self, run_id: str, principal: Principal, reason: str = "用户主动取消",
    ) -> CancelResult:
        """幂等请求取消；完成和取消谁先写入 Store，谁赢得终态竞争。

        不 pop 活跃句柄，不重复 task.cancel()：清理尚在运行时仍应能查询它，
        重复取消也不能打断模型的 finally。只有执行器真正退出才移除句柄。
        """
        async with self._lock:
            await self.get_run(run_id, principal)
            accepted = await self.store.request_cancel(run_id, reason)
            if accepted:
                execution = self._active.get(run_id)
                if execution is None:
                    # 正常路径不会缺句柄：不把不一致的运行谎报为成功取消。
                    raise RuntimeError("运行没有对应的本地执行器")
                execution.cancel_requested.set()
            snapshot = await self.store.get_run(run_id)
        return CancelResult(snapshot, "cancel_requested" if accepted else "already_finished")

    async def batch_cancel(
        self, run_ids: list[str], principal: Principal, reason: str = "用户批量取消",
    ) -> list[CancelResult | str]:
        """逐项校验权限；一项不存在/无权限，不影响其余项。不是全有全无事务。"""
        results: list[CancelResult | str] = []
        for run_id in run_ids:
            try:
                results.append(await self.cancel(run_id, principal, reason))
            except RunNotFoundError:
                results.append(run_id)  # HTTP 层统一表示为 not_found，不区分他人 ID。
        return results

    async def _produce(self, run_id: str, prompt: str) -> None:
        """业务事件先保存，再由订阅者读取；seq 只由 Agent 及取消收尾逻辑分配。"""
        events = self.agent.loop(prompt, run_id=run_id)
        try:
            async for event in events:
                await self.store.append_event(run_id, event)
        finally:
            # 显式向内关闭，而不是等待异步生成器被垃圾回收。
            await events.aclose()

    async def _execute(self, run_id: str, prompt: str, execution: _Execution) -> None:
        """一个稳定执行器同时等待业务完成和取消信号，集中拥有收尾权。

        API 只设置 Event，所以即使在执行器第一次被调度前就请求取消，finally
        仍有机会执行；不会出现“任务还没进入 try 就被 cancel，历史没有终态”。
        """
        producer: asyncio.Task[None] | None = None
        cancellation: asyncio.Task[bool] | None = None
        try:
            if not execution.cancel_requested.is_set():
                producer = asyncio.create_task(self._produce(run_id, prompt))
                cancellation = asyncio.create_task(execution.cancel_requested.wait())
                done, _ = await asyncio.wait(
                    {producer, cancellation}, return_when=asyncio.FIRST_COMPLETED,
                )
                if producer in done:
                    # 提取异常，避免 Task exception was never retrieved。
                    # 若取消已抢先更新状态，append_event 会抛出专用取消信号。
                    await producer
                # 如果取消信号先到，finally 负责取消 producer 并等待其关闭资源。
        except RunCancellationRequested:
            pass
        except asyncio.CancelledError:
            # 只在服务关闭等外部取消执行器时触发；普通取消 API 不会走这条路。
            await self.store.request_cancel(run_id, "服务关闭，运行已取消")
            raise
        except Exception:
            logger.exception("运行执行器异常，run_id=%s", run_id)
        finally:
            tasks = [task for task in (producer, cancellation) if task is not None]
            for task in tasks:
                if not task.done():
                    task.cancel()
            if tasks:
                # 收到取消不等于已停止；必须等待模型的 finally / HTTP 关闭完成。
                await asyncio.gather(*tasks, return_exceptions=True)
            snapshot = await self.store.get_run(run_id)
            if snapshot.status == "cancelling":
                await self.store.finish_cancelled(run_id)
            elif snapshot.status not in TERMINAL_STATUSES:
                await self.store.finish_failed(run_id)
            async with self._lock:
                self._active.pop(run_id, None)

    async def subscribe(self, run_id: str, after_seq: int = 0) -> AsyncIterator[RunEvent]:
        """订阅只读 Store，不驱动模型；断开这一层不直接取消后台执行器。"""
        events = self.store.subscribe(run_id, after_seq)
        try:
            async for event in events:
                yield event
        finally:
            # Protocol 允许普通 AsyncIterator，并非每个替代 Store 都有 aclose。
            # 当前内存 Store 是异步生成器，必须显式关闭，不能依赖稍后的 GC。
            close = getattr(events, "aclose", None)
            if close is not None:
                await close()

    async def shutdown(self) -> None:
        """应用退出时通知全部运行并等待清理，拒绝新建 Run。"""
        async with self._lock:
            self._closing = True
            tasks = []
            for run_id, execution in self._active.items():
                await self.store.request_cancel(run_id, "服务关闭，运行已取消")
                execution.cancel_requested.set()
                if execution.task is not None:
                    tasks.append(execution.task)
        # 不能持控制器锁等待：执行器退出时也需要这把锁注销自身。
        await asyncio.gather(*tasks, return_exceptions=True)
