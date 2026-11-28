"""FastAPI 入口；保留原 Express 的端点、CORS 与流式行为。"""

import asyncio
from collections.abc import AsyncIterator
from uuid import uuid4

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

from .run_event import EmptyData, RunEvent, RunStarted, TextDelta, TextDeltaData, now_iso
from .sse import stream_with_heartbeats


async def demo_events() -> AsyncIterator[RunEvent]:
    """与旧后端相同：0 秒开始，3、15 秒输出演示正文。"""
    loop = asyncio.get_running_loop()
    started_at = loop.time()
    run_id = str(uuid4())
    yield RunStarted(run_id=run_id, seq=1, timestamp=now_iso(), data=EmptyData())
    for seq, (at_seconds, text) in enumerate(
        [(3, "🚀 这是业务内容事件"), (15, "✨ 又一个业务事件（15秒时触发）")],
        start=2,
    ):
        await asyncio.sleep(max(0, started_at + at_seconds - loop.time()))
        yield TextDelta(
            run_id=run_id,
            seq=seq,
            timestamp=now_iso(),
            data=TextDeltaData(delta=text),
        )


app = FastAPI(title="Streaming Agent", version="0.1.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_methods=["GET"],
)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "healthy"}


@app.get("/sse")
async def sse() -> StreamingResponse:
    return StreamingResponse(
        stream_with_heartbeats(demo_events()),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )
