"""Mock 模型的单元测试用替身跳过 12 秒等待，真实心跳时序由 HTTP 测试验证。"""

import unittest
from unittest.mock import AsyncMock, patch

from app.core.streaming_model import MockStreamingModel, StreamingModel


class MockStreamingModelTest(unittest.IsolatedAsyncioTestCase):
    async def test_stream_and_declared_wait(self):
        model: StreamingModel = MockStreamingModel()
        with patch("app.core.streaming_model.asyncio.sleep", new_callable=AsyncMock) as sleep:
            outputs = [delta async for delta in model.stream("unit test")]
        self.assertEqual(outputs, ["🚀 这是业务内容事件", "✨ 又一个业务事件（12秒后触发）"])
        sleep.assert_awaited_once_with(12)

    async def test_first_output_does_not_wait(self):
        with patch("app.core.streaming_model.asyncio.sleep", new_callable=AsyncMock) as sleep:
            stream = MockStreamingModel().stream("unit test")
            try:
                self.assertEqual(await anext(stream), "🚀 这是业务内容事件")
                sleep.assert_not_awaited()
            finally:
                await stream.aclose()
