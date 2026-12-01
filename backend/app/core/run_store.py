"""Run 的内存存储：历史、归属、状态和实时订阅共享同一份事实来源。

这里不保存 asyncio.Task，也不负责取消模型；执行控制见 run_control。
所有读写在同一事件循环内进行。Condition 同时提供互斥锁和“新事件到达”通知。
本实现不持久化、不跨进程；多 worker 部署前必须换成共享存储和任务调度器。
"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Literal, Protocol

from .run_event import (
    EmptyData, RunEvent, RunFailed, RunFailedData, RunStarted, now_iso,
)

RunStatus = Literal["running", "cancelling", "completed", "failed", "cancelled"]
TERMINAL_STATUSES = frozenset({"completed", "failed", "cancelled"})


class RunNotFoundError(KeyError):
    """未知 Run；HTTP 层将其映射为 404。"""


class RunCancellationRequested(Exception):
    """取消已赢得竞态，拒绝继续写普通输出，交由执行器收尾。"""


@dataclass(frozen=True)
class RunSnapshot:
    """对外只读元信息；不包含可修改的内部事件列表或任务句柄。"""

    run_id: str
    owner_id: str
    status: RunStatus
    created_at: str
    updated_at: str
    last_seq: int


@dataclass
class _RunRecord:
    """仅在持有 Condition 锁时访问的内部记录。"""

    owner_id: str
    created_at: str
    updated_at: str
    status: RunStatus = "running"
    events: list[RunEvent] = field(default_factory=list)
    cancel_reason: str = "运行已取消"


class RunStore(Protocol):
    """执行器所需接口；异步迭代方法用 def 声明，调用后直接 async for。"""

    async def create_run(self, run_id: str, owner_id: str = "anonymous") -> None: ...
    async def append_event(self, run_id: str, event: RunEvent) -> None: ...
    def get_events(self, run_id: str) -> AsyncIterator[RunEvent]: ...
    def subscribe(self, run_id: str, after_seq: int = 0) -> AsyncIterator[RunEvent]: ...
    async def get_status(self, run_id: str) -> str: ...
    async def get_run(self, run_id: str) -> RunSnapshot: ...
    async def list_runs(self) -> list[RunSnapshot]: ...
    async def request_cancel(self, run_id: str, reason: str) -> bool: ...
    async def finish_cancelled(self, run_id: str) -> None: ...
    async def finish_failed(self, run_id: str) -> None: ...


class InMemoryRunStore:
    """单进程实现；重启丢失历史，暂未实现 TTL，长期开启需自行控制容量。"""

    def __init__(self):
        self._runs: dict[str, _RunRecord] = {}
        self._changed = asyncio.Condition()

    def _record(self, run_id: str) -> _RunRecord:
        # 不用 defaultdict：查询未知 ID 不应悄悄创建“幽灵 Run”。
        if run_id not in self._runs:
            raise RunNotFoundError(run_id)
        return self._runs[run_id]

    @staticmethod
    def _snapshot(run_id: str, record: _RunRecord) -> RunSnapshot:
        return RunSnapshot(
            run_id, record.owner_id, record.status,
            record.created_at, record.updated_at, len(record.events),
        )

    async def create_run(self, run_id: str, owner_id: str = "anonymous") -> None:
        """只允许创建一次；重复 ID 报错，而不是覆盖已有历史。"""
        if not run_id or not owner_id:
            raise ValueError("run_id 和 owner_id 不能为空")
        async with self._changed:
            if run_id in self._runs:
                raise ValueError("Run 已存在")
            timestamp = now_iso()
            self._runs[run_id] = _RunRecord(owner_id, timestamp, timestamp)

    def _append(self, run_id: str, record: _RunRecord, event: RunEvent) -> None:
        """持锁调用：跨事件的序号和生命周期校验不能只靠 Pydantic。"""
        if record.status in TERMINAL_STATUSES:
            raise ValueError("终态之后不能再追加事件")
        if event.run_id != run_id or event.seq != len(record.events) + 1:
            raise ValueError("run_id 不匹配或 seq 不连续")
        if not record.events and event.type != "run.started":
            raise ValueError("首个事件必须是 run.started")
        if record.events and event.type == "run.started":
            raise ValueError("run.started 只能出现一次")
        is_cancelled = event.type == "run.failed" and event.data.code == "CANCELLED"
        # 取消与完成竞争同一把锁：已标记 cancelling 后，普通 delta/completed 不再入库。
        # 即使在任务尚未开始时就取消，也允许先写 started，保持历史协议完整。
        if record.status == "cancelling" and event.type != "run.started" and not is_cancelled:
            raise RunCancellationRequested()
        # 深拷贝隔离调用方，避免保存后再修改对象而篡改历史。
        record.events.append(event.model_copy(deep=True))
        record.updated_at = event.timestamp
        if event.type == "run.completed":
            record.status = "completed"
        elif event.type == "run.failed":
            record.status = "cancelled" if is_cancelled else "failed"
        self._changed.notify_all()

    async def append_event(self, run_id: str, event: RunEvent) -> None:
        async with self._changed:
            self._append(run_id, self._record(run_id), event)

    async def request_cancel(self, run_id: str, reason: str) -> bool:
        """原子地进入 cancelling；终态不回退，重复取消不覆盖第一次原因。"""
        async with self._changed:
            record = self._record(run_id)
            if record.status in TERMINAL_STATUSES:
                return False
            if record.status != "cancelling":
                record.status = "cancelling"
                record.cancel_reason = reason
                record.updated_at = now_iso()
                self._changed.notify_all()
            return True

    async def finish_cancelled(self, run_id: str) -> None:
        """执行任务清理完毕后唯一写入取消终态；重复收尾不会生成第二条终态。

        路由不能自己 max(seq)+1：那会与正文追加竞争。这里在锁内分配序号。
        兼容现有四类 RunEvent：事件用 run.failed/CANCELLED，查询状态为 cancelled。
        """
        async with self._changed:
            record = self._record(run_id)
            if record.status in TERMINAL_STATUSES:
                return
            if not record.events:
                self._append(run_id, record, RunStarted(
                    run_id=run_id, seq=1, timestamp=now_iso(), data=EmptyData(),
                ))
            self._append(run_id, record, RunFailed(
                run_id=run_id, seq=len(record.events) + 1, timestamp=now_iso(),
                data=RunFailedData(code="CANCELLED", message=record.cancel_reason),
            ))

    async def finish_failed(self, run_id: str) -> None:
        """执行器自身异常的兜底；不包含原始异常，避免向客户端泄漏内部信息。"""
        async with self._changed:
            record = self._record(run_id)
            if record.status in TERMINAL_STATUSES:
                return
            if not record.events:
                self._append(run_id, record, RunStarted(
                    run_id=run_id, seq=1, timestamp=now_iso(), data=EmptyData(),
                ))
            # 即便执行器同时异常，也尊重已经接收的取消，不能把 cancelling 改成 failed。
            cancelling = record.status == "cancelling"
            self._append(run_id, record, RunFailed(
                run_id=run_id, seq=len(record.events) + 1, timestamp=now_iso(),
                data=RunFailedData(
                    code="CANCELLED" if cancelling else "INTERNAL_ERROR",
                    message=record.cancel_reason if cancelling else "运行执行失败",
                ),
            ))

    async def get_run(self, run_id: str) -> RunSnapshot:
        async with self._changed:
            return self._snapshot(run_id, self._record(run_id))

    async def list_runs(self) -> list[RunSnapshot]:
        async with self._changed:
            return [self._snapshot(rid, record) for rid, record in self._runs.items()]

    async def get_status(self, run_id: str) -> str:
        # 保留旧接口的 not_found 返回约定；HTTP 查询改用 get_run 明确区分 404。
        try:
            return (await self.get_run(run_id)).status
        except RunNotFoundError:
            return "not_found"

    async def get_events(self, run_id: str) -> AsyncIterator[RunEvent]:
        """历史快照：锁内复制，锁外 yield，慢读者不阻塞任何 Run 的写入。"""
        async with self._changed:
            snapshot = [event.model_copy(deep=True) for event in self._record(run_id).events]
        for event in snapshot:
            yield event

    async def subscribe(self, run_id: str, after_seq: int = 0) -> AsyncIterator[RunEvent]:
        """先补历史，再等待未来事件；读历史与开始等待在同一把锁内，避免漏事件。

        cursor 指已经消费到的 seq。终态事件发完后结束业务迭代，SSE 层仍可继续心跳。
        订阅不共享队列：多个订阅者各自维护游标，不会抢走彼此的事件。
        """
        if after_seq < 0:
            raise ValueError("after_seq 不能为负")
        cursor = after_seq
        async with self._changed:
            if cursor > len(self._record(run_id).events):
                raise ValueError("after_seq 超过当前历史")
        while True:
            async with self._changed:
                record = self._record(run_id)
                await self._changed.wait_for(
                    lambda: len(record.events) > cursor or record.status in TERMINAL_STATUSES
                )
                batch = [event.model_copy(deep=True) for event in record.events[cursor:]]
                finished = record.status in TERMINAL_STATUSES
            # 不跨 yield 持锁。等待 Condition 时也会自动释放锁，不是忙轮询。
            for event in batch:
                cursor = event.seq
                yield event
            if finished:
                return
