"""模型层：约定“输入提示词，异步产出新增文字”，不处理 HTTP 或心跳。"""

import asyncio
from typing import AsyncIterator, Protocol


class StreamingModel(Protocol):
    """Protocol 描述统一接口；实现同名方法的模型可供业务层替换使用。"""

    def stream(self, prompt: str) -> AsyncIterator[str]:
        """调用后直接得到异步迭代器，使用 async for，而不是先 await stream()。

        接口用普通 def 声明返回类型；具体实现仍可用带 yield 的 async def。
        无 yield 的 async def 声明会错误地表示“协程返回迭代器”。
        模型只产生正文，不关心 runId/seq；持有网络资源的实现应支持 aclose，
        并在取消时释放资源、继续抛出 CancelledError。
        """
        ...


class MockStreamingModel:
    """不调用外部 API，忽略 prompt，固定返回两段演示文字。

    实际时序：第一段立即输出，等待 12 秒后输出第二段。
    业务等待期间由独立 SSE 传输层计算空闲期限，不在模型层生成心跳。
    """
    async def stream(self, prompt: str) -> AsyncIterator[str]:
        yield "🚀 这是业务内容事件"
        # await 等待时让出执行权，因此 SSE 层仍能独立发送心跳。
        await asyncio.sleep(12)
        yield "✨ 又一个业务事件（12秒后触发）"
