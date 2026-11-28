"""使用真实 Uvicorn TCP 服务测试流；不使用会缓存无限响应的 ASGITransport。"""

import asyncio
import json
import socket
import time
import unittest
from unittest.mock import patch

import httpx
import uvicorn

from app.main import app
from app.run_event import EmptyData, RunStarted, now_iso


async def read_frames(response):
    lines = []
    async for line in response.aiter_lines():
        if line:
            lines.append(line)
        elif lines:
            fields = dict(line.split(": ", 1) for line in lines)
            data = json.loads(fields["data"])
            yield fields.get("event", data.get("type")), data
            lines = []


class HTTPTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.bind(("127.0.0.1", 0))
        self.socket.setblocking(False)
        port = self.socket.getsockname()[1]
        self.server = uvicorn.Server(
            uvicorn.Config(app, log_level="error", lifespan="off")
        )
        self.server_task = asyncio.create_task(self.server.serve(sockets=[self.socket]))
        async with asyncio.timeout(5):
            while not self.server.started:
                if self.server_task.done():
                    await self.server_task
                await asyncio.sleep(0.01)
        self.client = httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}",
            timeout=10,
            trust_env=False,
        )

    async def asyncTearDown(self):
        await self.client.aclose()
        self.server.should_exit = True
        try:
            await asyncio.wait_for(self.server_task, timeout=5)
        finally:
            self.socket.close()

    async def test_health_and_cors(self):
        response = await self.client.get("/health", headers={"Origin": "http://localhost:3000"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"status": "healthy"})
        self.assertEqual(response.headers["access-control-allow-origin"], "http://localhost:3000")
        rejected = await self.client.get("/health", headers={"Origin": "http://untrusted.example"})
        self.assertNotIn("access-control-allow-origin", rejected.headers)

    async def test_real_five_second_idle_timeline(self):
        frames = []
        started = time.monotonic()
        async with asyncio.timeout(27):
            async with self.client.stream(
                "GET", "/sse", headers={"Origin": "http://localhost:3000"}
            ) as response:
                self.assertEqual(response.status_code, 200)
                self.assertIn("text/event-stream", response.headers["content-type"])
                self.assertEqual(response.headers["cache-control"], "no-cache, no-transform")
                self.assertEqual(response.headers["x-accel-buffering"], "no")
                self.assertEqual(response.headers["access-control-allow-origin"], "http://localhost:3000")
                async for kind, data in read_frames(response):
                    elapsed = time.monotonic() - started
                    print(f"  Python SSE {elapsed:.2f}s {kind}", flush=True)
                    if kind == "heartbeat":
                        idle = elapsed - frames[-1][2]
                        self.assertGreaterEqual(idle, 4.8)
                        self.assertLess(idle, 7)
                        self.assertEqual(set(data), {"timestamp"})
                    frames.append((kind, data, elapsed))
                    if len(frames) == 6:
                        break  # 由客户端断开，验证前服务端始终保持连接。
        self.assertEqual(
            [kind for kind, _, _ in frames],
            ["run.started", "text.delta", "heartbeat", "heartbeat", "text.delta", "heartbeat"],
        )
        self.assertGreaterEqual(frames[-1][2], 19.8)
        business = [data for kind, data, _ in frames if kind != "heartbeat"]
        self.assertEqual([data["seq"] for data in business], [1, 2, 3])
        self.assertEqual(len({data["runId"] for data in business}), 1)

    async def test_disconnect_cancels_pending_business(self):
        closed = asyncio.Event()
        waiting = asyncio.Event()

        async def source():
            try:
                yield RunStarted(run_id="disconnect-test", seq=1, timestamp=now_iso(), data=EmptyData())
                waiting.set()
                await asyncio.Event().wait()
            finally:
                closed.set()

        with patch("app.main.demo_events", source):
            async with self.client.stream("GET", "/sse") as response:
                async for kind, _ in read_frames(response):
                    self.assertEqual(kind, "run.started")
                    await asyncio.wait_for(waiting.wait(), timeout=1)
                    break
            await asyncio.wait_for(closed.wait(), timeout=2)

    async def test_reconnect_starts_independent_run(self):
        ids = []
        for _ in range(2):
            async with self.client.stream("GET", "/sse") as response:
                async for kind, data in read_frames(response):
                    self.assertEqual(kind, "run.started")
                    self.assertEqual(data["seq"], 1)
                    ids.append(data["runId"])
                    break
        self.assertNotEqual(ids[0], ids[1])
