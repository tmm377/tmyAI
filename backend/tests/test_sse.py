import asyncio
import unittest

from app.core.run_event import EmptyData, RunCompleted, RunStarted, now_iso
from app.core.sse import stream_with_heartbeats


def started(seq=1):
    return RunStarted(run_id="test-run", seq=seq, timestamp=now_iso(), data=EmptyData())


class HeartbeatTests(unittest.IsolatedAsyncioTestCase):
    async def test_heartbeat_does_not_cancel_pending_business(self):
        queue = asyncio.Queue()
        closed = asyncio.Event()

        async def source():
            try:
                while True:
                    yield await queue.get()
            finally:
                closed.set()

        stream = stream_with_heartbeats(source(), idle_seconds=0.02)
        try:
            for _ in range(3):
                frame = await asyncio.wait_for(anext(stream), timeout=1)
                self.assertTrue(frame.startswith("event: heartbeat\n"))
                self.assertFalse(closed.is_set(), "心跳超时不能取消业务生成器")
            await queue.put(started())
            frame = await asyncio.wait_for(anext(stream), timeout=1)
            self.assertIn('"type":"run.started"', frame)
        finally:
            await stream.aclose()
        self.assertTrue(closed.is_set())

    async def test_business_output_resets_idle_deadline(self):
        queue = asyncio.Queue()

        async def source():
            while True:
                yield await queue.get()

        stream = stream_with_heartbeats(source(), idle_seconds=0.12)
        pending = None
        try:
            await queue.put(started())
            await anext(stream)
            pending = asyncio.create_task(anext(stream))
            await asyncio.sleep(0.08)
            await queue.put(started(2))
            frame = await asyncio.wait_for(pending, timeout=1)
            self.assertIn('"seq":2', frame)
            pending = asyncio.create_task(anext(stream))
            # 若仍使用第一次输出的定时器，40ms 后就会提前发心跳。
            await asyncio.sleep(0.07)
            self.assertFalse(pending.done())
            frame = await asyncio.wait_for(pending, timeout=1)
            self.assertTrue(frame.startswith("event: heartbeat\n"))
        finally:
            if pending is not None and not pending.done():
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
            await stream.aclose()

    async def test_source_completion_keeps_transport_open(self):
        async def source():
            yield RunCompleted(run_id="test-run", seq=2, timestamp=now_iso(), data=EmptyData())

        stream = stream_with_heartbeats(source(), idle_seconds=0.01)
        try:
            self.assertIn('"type":"run.completed"', await anext(stream))
            for _ in range(2):
                frame = await asyncio.wait_for(anext(stream), timeout=1)
                self.assertTrue(frame.startswith("event: heartbeat\n"))
        finally:
            await stream.aclose()

    async def test_delayed_source_exhaustion_does_not_reset_idle_deadline(self):
        async def source():
            yield started()
            await asyncio.sleep(0.2)

        stream = stream_with_heartbeats(source(), idle_seconds=0.3)
        try:
            await anext(stream)
            started_at = asyncio.get_running_loop().time()
            frame = await asyncio.wait_for(anext(stream), timeout=1)
            elapsed = asyncio.get_running_loop().time() - started_at
            self.assertTrue(frame.startswith("event: heartbeat\n"))
            self.assertGreaterEqual(elapsed, 0.28)
            self.assertLess(elapsed, 0.45, "上游结束不能把心跳从300ms延后到500ms")
        finally:
            await stream.aclose()

    async def test_consumer_cancellation_cleans_up_source_task(self):
        entered = asyncio.Event()
        closed = asyncio.Event()

        async def source():
            try:
                entered.set()
                await asyncio.Event().wait()
                yield started()
            finally:
                closed.set()

        stream = stream_with_heartbeats(source())
        consumer = asyncio.create_task(anext(stream))
        await asyncio.wait_for(entered.wait(), timeout=1)
        consumer.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await consumer
        self.assertTrue(closed.is_set())

    async def test_source_errors_are_not_silently_swallowed(self):
        async def source():
            raise RuntimeError("upstream failure")
            yield started()

        stream = stream_with_heartbeats(source(), idle_seconds=0.01)
        with self.assertRaisesRegex(RuntimeError, "upstream failure"):
            await anext(stream)

    async def test_iterator_anext_may_return_future_not_coroutine(self):
        class FutureIterator:
            def __init__(self):
                self.first = True
                self.closed = False

            def __aiter__(self):
                return self

            def __anext__(self):
                future = asyncio.get_running_loop().create_future()
                if self.first:
                    self.first = False
                    future.set_result(started())
                else:
                    future.set_exception(StopAsyncIteration())
                return future

            async def aclose(self):
                self.closed = True

        source = FutureIterator()
        stream = stream_with_heartbeats(source, idle_seconds=0.01)
        try:
            self.assertIn('"type":"run.started"', await anext(stream))
            self.assertTrue((await asyncio.wait_for(anext(stream), 1)).startswith("event: heartbeat"))
        finally:
            await stream.aclose()
        self.assertTrue(source.closed)

    async def test_invalid_idle_interval(self):
        async def source():
            yield started()

        stream = stream_with_heartbeats(source(), idle_seconds=0)
        with self.assertRaises(ValueError):
            await anext(stream)
