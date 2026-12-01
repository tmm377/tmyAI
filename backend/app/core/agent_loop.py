"""Agent 业务编排层：模型文字 → 带生命周期的 RunEvent。

当前仅单轮推理，不含工具调用。普通失败转换为 run.failed；取消向执行器传播，
由执行器在模型资源关闭后统一保存 CANCELLED 终态，避免两层各写一条终态。
"""

import asyncio
import logging
from collections.abc import AsyncIterator
from uuid import uuid4

from .run_event import (
    EmptyData, RunCompleted, RunEvent, RunFailed, RunFailedData,
    RunStarted, TextDelta, TextDeltaData, now_iso,
)
from .streaming_model import StreamingModel

logger = logging.getLogger(__name__)


class AgentLoop:
    """注入统一模型接口，不依赖 HTTP、SSE 或某一家模型厂商。"""

    def __init__(self, model: StreamingModel):
        self.model = model

    async def loop(self, prompt: str, *, run_id: str | None = None) -> AsyncIterator[RunEvent]:
        """逐事件生成；控制器传入已建档的 run_id，独立使用时也能自动分配。

        seq 统计业务事件，不含心跳。每次调用都有独立局部序号，并发 Run 不共享它。
        普通事件由控制器先存储再订阅输出，这里只描述业务，不直接操纵 HTTP 连接。
        """
        run_id = run_id or str(uuid4())
        seq = 1
        yield RunStarted(run_id=run_id, seq=seq, timestamp=now_iso(), data=EmptyData())
        try:
            fragments = self.model.stream(prompt)
            try:
                async for delta in fragments:
                    seq += 1
                    yield TextDelta(
                        run_id=run_id, seq=seq, timestamp=now_iso(),
                        data=TextDeltaData(delta=delta),
                    )
            finally:
                # async for 不保证在消费者提前退出时关闭内层；必须明确传递关闭。
                # Protocol 允许一般 AsyncIterator，只有支持 aclose 的实现才调用它。
                close = getattr(fragments, "aclose", None)
                if close is not None:
                    await close()
        except asyncio.CancelledError:
            # 不在取消的生成器中继续 yield；执行器会等待这里的 finally 后写取消终态。
            raise
        except Exception:
            logger.exception("模型推理失败，run_id=%s", run_id)
            seq += 1
            yield RunFailed(
                run_id=run_id, seq=seq, timestamp=now_iso(),
                data=RunFailedData(code="MODEL_ERROR", message="模型请求失败，请稍后重试"),
            )
        else:
            # 只有模型正常结束且资源清理完成才成功；EOF/上游错误由适配器识别并抛出。
            seq += 1
            yield RunCompleted(
                run_id=run_id, seq=seq, timestamp=now_iso(), data=EmptyData(),
            )
