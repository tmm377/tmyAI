"""SSE 编码和空闲心跳；不依赖模型提供方，也不操作 HTTP 路由。"""

import asyncio
import json
from collections.abc import AsyncIterable, AsyncIterator, Iterable

from anyio import CancelScope

from .run_event import RunEvent, now_iso


def encode_sse_event(event: RunEvent) -> str:
    """业务事件不指定 event 名，浏览器用 EventSource.onmessage 接收；双换行结束一帧。"""
    # by_alias=True 保持 JSON 使用 runId，而不是 Python 内部的 run_id。
    return f"data: {event.model_dump_json(by_alias=True)}\n\n"


def encode_sse_batch(events: Iterable[RunEvent]) -> str:
    """拼接多帧用于批量编码；当前路由仍逐帧发送，不在这里等待或攒批。"""
    return "".join(encode_sse_event(event) for event in events)


def encode_sse_heartbeat(timestamp: str | None = None) -> str:
    """命名心跳事件：用 addEventListener('heartbeat', ...) 接收，不占用业务 seq。"""
    payload = json.dumps(
        {"timestamp": timestamp if timestamp is not None else now_iso()},
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return f"event: heartbeat\ndata: {payload}\n\n"


async def stream_with_heartbeats(
    events: AsyncIterable[RunEvent], *, idle_seconds: float = 5.0
) -> AsyncIterator[str]:
    """业务优先，连续空闲 idle_seconds 后才发心跳。

    心跳超时不会取消正在等待的业务任务。业务源结束后仍保持心跳，
    直到 HTTP 客户端断开、StreamingResponse 取消此生成器。
    模型/业务错误不在传输层伪造为正常结束，交给上层运行逻辑处理。
    """
    if idle_seconds <= 0:
        raise ValueError("idle_seconds 必须大于 0")
    iterator = aiter(events)
    # 同时最多索取一个后续业务事件；发心跳时保留这个任务，避免打断模型生成。
    pending: asyncio.Task[RunEvent] | None = None
    exhausted = False  # 业务源已结束，不代表 SSE 连接必须关闭。
    async def pull_next() -> RunEvent:
        # __anext__ 也允许返回 Future。create_task 只接收协程，因此加这一层包装，
        # 使传输层真正支持签名约定的任意 AsyncIterable，而不只支持异步生成器。
        return await anext(iterator)

    loop = asyncio.get_running_loop()
    # 用单调时钟计算等待时长，不受系统日期校准影响；仅实际输出才重置期限。
    deadline = loop.time() + idle_seconds
    try:
        while True:
            remaining = max(0, deadline - loop.time())
            if exhausted:
                # 不再向上游取数据，但仍按空闲期限发送心跳；sleep 避免忙循环。
                await asyncio.sleep(remaining)
                deadline = loop.time() + idle_seconds
                yield encode_sse_heartbeat()
                continue

            if pending is None:
                # anext 只取下一个事件；建成任务后，可与心跳计时并行等待。
                pending = asyncio.create_task(pull_next())
            # wait 超时不取消 pending（不同于通常的 wait_for 用法）。
            done, _ = await asyncio.wait({pending}, timeout=remaining)
            if not done:
                # 等到期限仍无业务数据：只发心跳，下一轮继续等同一个任务。
                deadline = loop.time() + idle_seconds
                yield encode_sse_heartbeat()
                continue

            # 本次取数已完成；清空 pending，让下一轮能创建新的取数任务。
            ready, pending = pending, None
            try:
                # result 取出事件；若上游抛错，这里也会抛错，随后进入 finally 清理。
                event = ready.result()
            except StopAsyncIteration:
                # 上游结束不是发送数据，不能重置最后一次输出的空闲期限。
                exhausted = True
                continue
            deadline = loop.time() + idle_seconds
            yield encode_sse_event(event)
    finally:
        # 客户端断开时取消连接专属的待处理任务，并关闭上游生成器。
        # Starlette/AnyIO 的取消作用域可能重复取消 await；屏蔽它以完成清理。
        with CancelScope(shield=True):
            if pending is not None:
                pending.cancel()
                # 发出取消请求后还要等待任务真正退出；收集取消异常以继续清理。
                await asyncio.gather(pending, return_exceptions=True)
            # 关闭支持 aclose 的上游，使其 finally / 网络资源清理逻辑得到执行。
            close = getattr(iterator, "aclose", None)
            if close is not None:
                await close()
