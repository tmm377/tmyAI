"""纯离线适配器测试：所有 HTTP 请求均由 MockTransport 接管，不读取真实密钥。"""

import asyncio
import json
import unittest
from unittest.mock import patch

import httpx

from app.core.openai_adapter import OpenAIStreamingModel


class RecordingStream(httpx.AsyncByteStream):
    """记录响应读取/关闭；可在输出首块后阻塞，模拟取消正在等待的网络流。"""

    def __init__(self, chunks=(), *, block=False):
        self.chunks = chunks
        self.block = block
        self.read_started = False
        self.closed = False
        self.waiting = asyncio.Event()

    async def __aiter__(self):
        self.read_started = True
        for chunk in self.chunks:
            yield chunk
        if self.block:
            self.waiting.set()
            await asyncio.Event().wait()

    async def aclose(self):
        self.closed = True


def frame(payload, *, space=True):
    """生成一个空行闭合的 SSE 数据帧，方便单独测试协议异常。"""
    data = payload if isinstance(payload, str) else json.dumps(payload)
    return f"data:{' ' if space else ''}{data}\n\n".encode()


def content(text):
    return {"choices": [{"delta": {"content": text}}]}


class OpenAITest(unittest.IsolatedAsyncioTestCase):
    def make_model(self, body=b"", *, status=200, content_type="text/event-stream", stream=None, **kwargs):
        # 测试专用域名+显式假密钥+MockTransport：即使环境有真实密钥也不会发外网请求。
        self.response_stream = stream if stream is not None else RecordingStream([body])
        self.requests = []

        def handle(request):
            self.requests.append(request)
            headers = {} if content_type is None else {"Content-Type": content_type}
            return httpx.Response(status, headers=headers, stream=self.response_stream)

        return OpenAIStreamingModel(
            api_key="offline-test-secret",
            api_base=kwargs.pop("api_base", "https://offline.invalid/v1"),
            transport=httpx.MockTransport(handle),
            **kwargs,
        )

    async def collect(self, model):
        return [part async for part in model.stream("测试提示词")]

    async def test_normal_done_and_constructor_compatibility(self):
        model = self.make_model(
            frame(content("你好")) + frame(content("世界")) + frame("[DONE]"),
            api_base="https://offline.invalid/v1///",
            model="caller-selected-model",
            content_type="Text/Event-Stream; charset=utf-8",
        )
        self.assertEqual(await self.collect(model), ["你好", "世界"])
        request = self.requests[0]
        self.assertEqual(str(request.url), "https://offline.invalid/v1/chat/completions")
        self.assertEqual(request.headers["Authorization"], "Bearer offline-test-secret")
        self.assertEqual(json.loads(request.content), {
            "model": "caller-selected-model",
            "messages": [{"role": "user", "content": "测试提示词"}],
            "stream": True,
        })
        self.assertTrue(self.response_stream.closed)

    async def test_original_positional_parameters_and_default_model(self):
        transport = httpx.MockTransport(lambda request: httpx.Response(
            200, headers={"Content-Type": "text/event-stream"}, content=frame("[DONE]")
        ))
        positional = OpenAIStreamingModel("offline-test-secret", "https://offline.invalid/v1", "unchanged", transport=transport)
        self.assertEqual(positional.model, "unchanged")
        self.assertEqual(await self.collect(positional), [])
        default = OpenAIStreamingModel("offline-test-secret", transport=transport)
        self.assertEqual(default.model, "gpt-3.5-turbo")

    async def test_environment_key_fallback_without_network(self):
        with patch.dict("os.environ", {"OPENAI_API_KEY": "offline-env-secret"}):
            transport = httpx.MockTransport(lambda request: httpx.Response(
                200, headers={"Content-Type": "text/event-stream"}, content=frame("[DONE]")
            ))
            model = OpenAIStreamingModel(api_base="https://offline.invalid/v1", transport=transport)
            self.assertEqual(model.api_key, "offline-env-secret")
            self.assertEqual(await self.collect(model), [])

    async def test_missing_key_fails_before_network(self):
        with patch.dict("os.environ", {}, clear=True):
            with self.assertRaises(RuntimeError):
                OpenAIStreamingModel(transport=httpx.MockTransport(lambda request: self.fail("不应发送请求")))

    async def test_http_401_and_429_fail_before_reading_body(self):
        for status in (401, 429):
            with self.subTest(status=status):
                model = self.make_model(b'{"error":"private upstream data"}', status=status, content_type="application/json")
                with self.assertRaises(httpx.HTTPStatusError) as caught:
                    await self.collect(model)
                self.assertEqual(caught.exception.response.status_code, status)
                self.assertNotIn("offline-test-secret", str(caught.exception))
                self.assertFalse(self.response_stream.read_started)
                self.assertTrue(self.response_stream.closed)

    async def test_json_200_and_missing_content_type_fail_before_reading(self):
        for content_type in ("application/json", "text/plain", None):
            with self.subTest(content_type=content_type):
                model = self.make_model(b'{"choices":[]}', content_type=content_type)
                with self.assertRaisesRegex(ValueError, "不是 SSE"):
                    await self.collect(model)
                self.assertFalse(self.response_stream.read_started)
                self.assertTrue(self.response_stream.closed)

    async def test_usage_role_and_empty_content_are_skipped(self):
        body = b"".join([
            frame({"choices": [], "usage": {"total_tokens": 10}}),
            frame({"choices": [{"delta": {"role": "assistant"}}]}),
            frame(content("")),
            frame(content("有效文本")),
            frame({"choices": [{"delta": {}, "finish_reason": "stop"}]}),
            frame("[DONE]"),
        ])
        self.assertEqual(await self.collect(self.make_model(body)), ["有效文本"])

    async def test_null_content_in_role_and_finish_notifications_is_skipped(self):
        # 官方 delta.content 可为 null；与字段缺失/空字符串一样不是正文。
        # finish_reason 的 delta={} 也是合法通知，但最终仍须收到 DONE。
        body = b"".join([
            frame({"choices": [{"delta": {"role": "assistant", "content": None}}]}),
            frame(content(None)),
            frame(content("")),
            frame(content("正常正文")),
            frame({"choices": [{"delta": {"content": None}, "finish_reason": "stop"}]}),
            frame({"choices": [{"delta": {}, "finish_reason": "stop"}]}),
            frame("[DONE]"),
        ])
        self.assertEqual(await self.collect(self.make_model(body)), ["正常正文"])
        self.assertTrue(self.response_stream.closed)

    async def test_no_space_data_and_done(self):
        body = frame(content("无空格"), space=False) + frame("[DONE]", space=False)
        self.assertEqual(await self.collect(self.make_model(body)), ["无空格"])

    async def test_multiline_frame_comments_fields_crlf_and_chunk_boundaries(self):
        # JSON 跨多个 data 字段，注释和 event/id/retry 不参与拼接；网络块可切在任意位置。
        body = (
            ': heartbeat\r\nevent: message\r\nid: 1\r\nretry: 1000\r\nunknown: ignored\r\n\r\n'
            'data: {"choices": [\r\n'
            ': comment inside frame\r\n'
            'data:{"delta":{"content":"中文"}}]}\r\n\r\n'
            'data:[DONE]\r\n\r\n'
        ).encode()
        stream = RecordingStream([body[i:i + 1] for i in range(len(body))])
        self.assertEqual(await self.collect(self.make_model(stream=stream)), ["中文"])
        self.assertTrue(stream.closed)

    async def test_done_is_sufficient_and_later_data_is_not_read(self):
        # 不要求 finish_reason 或正文；DONE 后即关闭，不继续解析后续坏帧。
        body = frame("[DONE]") + frame("not-json")
        self.assertEqual(await self.collect(self.make_model(body)), [])
        self.assertTrue(self.response_stream.closed)

    async def test_malformed_json_raises_sanitized_error(self):
        model = self.make_model(frame('{"offline-test-secret": "private-upstream-data"'))
        with self.assertRaisesRegex(ValueError, "不是合法 JSON") as caught:
            await self.collect(model)
        self.assertNotIn("offline-test-secret", str(caught.exception))
        self.assertNotIn("private-upstream-data", str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)
        self.assertTrue(self.response_stream.closed)

    async def test_explicit_error_payload_raises_sanitized_error(self):
        model = self.make_model(frame({"error": {"message": "private-upstream-data offline-test-secret"}}))
        with self.assertRaisesRegex(ValueError, "返回错误消息") as caught:
            await self.collect(model)
        self.assertNotIn("offline-test-secret", str(caught.exception))
        self.assertNotIn("private-upstream-data", str(caught.exception))
        self.assertTrue(self.response_stream.closed)

    async def test_illegal_structures_are_value_errors(self):
        payloads = [
            [], None, 123, "{}", {}, {"choices": None}, {"choices": {}},
            {"choices": [None]}, {"choices": [{}]}, {"choices": [{"delta": None}]},
            {"choices": [{"delta": []}]},
            {"choices": [{"delta": {}}, {"delta": "bad second choice"}]},
        ]
        for payload in payloads:
            with self.subTest(payload=payload):
                model = self.make_model(frame(payload))
                with self.assertRaises(ValueError):
                    await self.collect(model)
                self.assertTrue(self.response_stream.closed)

    async def test_non_string_content_is_rejected(self):
        for value in (False, 42, [], {}):
            with self.subTest(content=value):
                model = self.make_model(frame(content(value)))
                with self.assertRaisesRegex(ValueError, "content 需要字符串"):
                    await self.collect(model)
                self.assertTrue(self.response_stream.closed)

    async def test_eof_without_done_including_finish_reason_is_failure(self):
        for body in (
            b"", b": heartbeat\n\n", frame(content("部分文本")),
            frame({"choices": [{"delta": {}, "finish_reason": "stop"}]}),
            b"data: [DONE]\n",  # 没有空行闭合，不是完整 SSE 终止帧。
        ):
            with self.subTest(body=body):
                with self.assertRaisesRegex(ValueError, "缺少.*DONE"):
                    await self.collect(self.make_model(body))
                self.assertTrue(self.response_stream.closed)

    async def test_cancellation_propagates_and_closes_response(self):
        stream = RecordingStream([frame(content("已产出"))], block=True)
        model = self.make_model(stream=stream)
        received = []

        async def consume():
            async for delta in model.stream("测试取消"):
                received.append(delta)

        task = asyncio.create_task(consume())
        try:
            # 等待真正进入网络读取再取消；不使用 sleep 猜测执行时序。
            await asyncio.wait_for(stream.waiting.wait(), timeout=2)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(received, ["已产出"])
            self.assertTrue(stream.closed)
        finally:
            if not task.done():
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task


if __name__ == "__main__":
    unittest.main()
