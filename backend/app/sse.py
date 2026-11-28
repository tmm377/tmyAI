"""SSE 编码和空闲心跳；不依赖模型提供方，也不操作 HTTP 路由。"""

import asyncio
import json
from collections.abc import AsyncIterable, AsyncIterator, Iterable

from anyio import CancelScope

from .run_event import RunEvent, now_iso


def encode_sse_event(event: RunEvent) -> str:
    # by_alias=True 保持 JSON 使用 runId，而不是 Python 内部的 run_id。
    return f"data: {event.model_dump_json(by_alias=True)}\n\n"


def encode_sse_batch(events: Iterable[RunEvent]) -> str:
    return "".join(encode_sse_event(event) for event in events)


def encode_sse_heartbeat(timestamp: str | None = None) -> str:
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
    pending: asyncio.Task[RunEvent] | None = None
    exhausted = False
    loop = asyncio.get_running_loop()
    deadline = loop.time() + idle_seconds
    try:
        while True:
            remaining = max(0, deadline - loop.time())
            if exhausted:
                await asyncio.sleep(remaining)
                deadline = loop.time() + idle_seconds
                yield encode_sse_heartbeat()
                continue

            if pending is None:
                pending = asyncio.create_task(anext(iterator))
            done, _ = await asyncio.wait({pending}, timeout=remaining)
            if not done:
                deadline = loop.time() + idle_seconds
                yield encode_sse_heartbeat()
                continue

            ready, pending = pending, None
            try:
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
                await asyncio.gather(pending, return_exceptions=True)
            close = getattr(iterator, "aclose", None)
            if close is not None:
                await close()
