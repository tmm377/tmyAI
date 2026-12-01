"""真实 Uvicorn TCP 集成测试：无限 SSE 不使用会缓存整个响应的 ASGITransport。

服务只绑定随机本地端口，结束后关闭；模型完全由 Event 驱动，不访问任何外部 API。
"""

import asyncio
import json
import socket
import time
import unittest

import httpx
import uvicorn

from app.core.auth import Principal
from app.main import create_app

ALICE = {"Authorization": "Bearer test-alice"}
BOB = {"Authorization": "Bearer test-bob"}
ADMIN = {"Authorization": "Bearer test-admin"}
TOKENS = {
    "test-alice": Principal("alice"), "test-bob": Principal("bob"),
    "test-admin": Principal("operator", True),
}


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


class ControlledModel:
    def __init__(self):
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.closed = asyncio.Event()
        self.fail = False

    async def stream(self, prompt):
        try:
            self.entered.set()
            yield "first"
            await self.release.wait()
            if self.fail:
                raise RuntimeError("private-upstream-error")
            yield "second"
        finally:
            self.closed.set()


class ReadyServer(uvicorn.Server):
    """通过事件等待启动，不对 server.started 做 sleep 轮询。"""

    def __init__(self, config):
        super().__init__(config)
        self.ready = asyncio.Event()

    async def startup(self, sockets=None):
        await super().startup(sockets=sockets)
        self.ready.set()


class HTTPTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.model = ControlledModel()
        self.app = create_app(model=self.model, tokens=TOKENS)
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.bind(("127.0.0.1", 0))
        self.socket.setblocking(False)
        port = self.socket.getsockname()[1]
        self.server = ReadyServer(uvicorn.Config(
            self.app, log_level="error", lifespan="on", timeout_graceful_shutdown=1,
        ))
        self.server_task = asyncio.create_task(self.server.serve(sockets=[self.socket]))
        await asyncio.wait_for(self.server.ready.wait(), 5)
        self.client = httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}", timeout=8,
            trust_env=False, headers=ALICE,
        )

    async def asyncTearDown(self):
        await self.client.aclose()
        await asyncio.wait_for(self.app.state.run_control.shutdown(), 3)
        self.server.should_exit = True
        try:
            await asyncio.wait_for(self.server_task, 5)
        finally:
            self.socket.close()

    async def create_run(self, headers=None):
        response = await self.client.post("/run", json={"prompt": "test"}, headers=headers)
        self.assertEqual(response.status_code, 201, response.text)
        return response.json()["runId"]

    async def finished(self, run_id):
        async def collect():
            return [event async for event in self.app.state.store.subscribe(run_id)]
        return await asyncio.wait_for(collect(), 3)

    async def test_openapi_documents_bearer_or_cookie_and_cancellation_acceptance(self):
        schema = self.app.openapi()
        self.assertEqual(schema["paths"]["/run"]["post"]["security"], [
            {"RunBearer": []}, {"RunSession": []},
        ])
        self.assertEqual(schema["paths"]["/sse"]["get"]["security"], [
            {"RunBearer": []}, {"RunSession": []},
        ])
        self.assertEqual(schema["paths"]["/auth/session"]["post"]["security"], [{"RunBearer": []}])
        self.assertNotIn("security", schema["paths"]["/health"]["get"])
        self.assertIn("202", schema["paths"]["/run/{run_id}/cancel"]["post"]["responses"])

    async def test_health_authentication_and_cors(self):
        response = await self.client.get("/health", headers={"Origin": "http://localhost:3000"})
        self.assertEqual(response.json(), {"status": "healthy"})
        self.assertEqual(response.headers["access-control-allow-origin"], "http://localhost:3000")
        self.assertEqual(response.headers["access-control-allow-credentials"], "true")
        rejected = await self.client.get("/health", headers={"Origin": "http://untrusted.example"})
        self.assertNotIn("access-control-allow-origin", rejected.headers)
        for path in ("/run/active", "/sse"):
            response = await self.client.get(path, headers={"Authorization": ""})
            self.assertEqual(response.status_code, 401)
        preflight = await self.client.options("/run/test/cancel", headers={
            "Origin": "http://localhost:3000", "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "authorization,content-type",
        })
        self.assertEqual(preflight.status_code, 200)

    async def test_owner_admin_and_active_visibility(self):
        alice = await self.create_run()
        bob = await self.create_run(BOB)
        for path in (f"/run/{alice}", f"/run/{alice}/history", f"/run/{alice}/events"):
            self.assertEqual((await self.client.get(path, headers=BOB)).status_code, 404)
        self.assertEqual((await self.client.post(f"/run/{alice}/cancel", headers=BOB)).status_code, 404)
        visible = (await self.client.get("/run/active")).json()["runs"]
        self.assertEqual([run["runId"] for run in visible], [alice])
        all_runs = (await self.client.get("/run/active", headers=ADMIN)).json()["runs"]
        self.assertEqual({run["runId"] for run in all_runs}, {alice, bob})
        self.assertEqual((await self.client.get(f"/run/{alice}", headers=ADMIN)).status_code, 200)

    async def test_success_history_and_cancel_after_completion(self):
        run_id = await self.create_run()
        self.model.release.set()
        events = await self.finished(run_id)
        self.assertEqual([event.type for event in events], [
            "run.started", "text.delta", "text.delta", "run.completed",
        ])
        info = (await self.client.get(f"/run/{run_id}")).json()
        self.assertEqual((info["status"], info["lastSeq"]), ("completed", 4))
        history = (await self.client.get(f"/run/{run_id}/history")).json()["events"]
        self.assertEqual([event["seq"] for event in history], [1, 2, 3, 4])
        self.assertTrue(all(event["runId"] == run_id for event in history))
        response = await self.client.post(f"/run/{run_id}/cancel")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["outcome"], "already_finished")
        self.assertEqual(response.json()["status"], "completed")

    async def test_single_cancel_and_concurrent_duplicates_are_idempotent(self):
        run_id = await self.create_run()
        await asyncio.wait_for(self.model.entered.wait(), 1)
        responses = await asyncio.gather(*[
            self.client.post(f"/run/{run_id}/cancel", json={"reason": "stop"}) for _ in range(6)
        ])
        self.assertTrue(all(response.status_code in (200, 202) for response in responses))
        events = await self.finished(run_id)
        self.assertEqual([event.seq for event in events], list(range(1, len(events) + 1)))
        self.assertEqual(sum(event.type == "run.failed" for event in events), 1)
        self.assertEqual(events[-1].data.code, "CANCELLED")
        self.assertEqual(events[-1].data.message, "stop")
        self.assertTrue(self.model.closed.is_set())
        self.assertEqual((await self.client.get(f"/run/{run_id}")).json()["status"], "cancelled")

    async def test_batch_partial_authorization_and_admin(self):
        first = await self.create_run()
        second = await self.create_run()
        bob = await self.create_run(BOB)
        response = await self.client.post("/run/cancel_batch", json={
            "runIds": [first, bob, "missing", second], "reason": "batch",
        })
        self.assertEqual(response.status_code, 200)
        items = response.json()["results"]
        self.assertEqual([item["httpStatus"] for item in items], [202, 404, 404, 202])
        await self.finished(first)
        await self.finished(second)
        self.assertEqual((await self.client.get(f"/run/{bob}", headers=BOB)).json()["status"], "running")
        response = await self.client.post(f"/run/{bob}/cancel", headers=ADMIN)
        self.assertEqual(response.status_code, 202)
        await self.finished(bob)

    async def test_client_cannot_self_declare_admin_and_validation_is_bounded(self):
        bob = await self.create_run(BOB)
        forged = await self.client.post("/run/cancel_batch?admin=true", headers={
            **ALICE, "X-User": "bob", "X-Admin": "true",
        }, json={"runIds": [bob]})
        self.assertEqual(forged.json()["results"][0]["outcome"], "not_found")
        for body in ({"runIds": []}, {"runIds": [bob], "admin": True},
                     {"runIds": [bob] * 101}, {"runIds": [""]},
                     {"runIds": [bob], "reason": " "}):
            response = await self.client.post("/run/cancel_batch", json=body)
            self.assertEqual(response.status_code, 422, response.text)
        for body in ({"prompt": " "}, {"prompt": "x", "ownerId": "bob"}):
            self.assertEqual((await self.client.post("/run", json=body)).status_code, 422)
        self.assertEqual((await self.client.get(f"/run/{bob}", headers=BOB)).json()["status"], "running")

    async def test_legacy_disconnect_cancels_model_and_persists_terminal(self):
        run_id = None
        async with self.client.stream("GET", "/sse") as response:
            self.assertEqual(response.status_code, 200)
            async for kind, data in read_frames(response):
                run_id = data["runId"]
                if kind == "text.delta":
                    break
        await asyncio.wait_for(self.model.closed.wait(), 2)
        events = await self.finished(run_id)
        self.assertEqual(events[-1].data.code, "CANCELLED")
        self.assertEqual((await self.client.get(f"/run/{run_id}")).json()["status"], "cancelled")

    async def test_detached_subscription_disconnect_does_not_cancel_and_can_replay(self):
        run_id = await self.create_run()
        async with self.client.stream("GET", f"/run/{run_id}/events") as response:
            async for kind, data in read_frames(response):
                if kind == "text.delta":
                    self.assertEqual(data["seq"], 2)
                    break
        self.assertEqual((await self.client.get(f"/run/{run_id}")).json()["status"], "running")
        self.assertFalse(self.model.closed.is_set())
        # 从 seq=2 之后重连，没有新建第二个 Run，也不重复发送前两条业务事件。
        self.model.release.set()
        await self.finished(run_id)
        async with self.client.stream("GET", f"/run/{run_id}/events?after_seq=2") as response:
            replayed = []
            async for kind, data in read_frames(response):
                replayed.append(data["seq"])
                if kind == "run.completed":
                    break
        self.assertEqual(replayed, [3, 4])
        self.assertEqual((await self.client.get(f"/run/{run_id}/events?after_seq=99")).status_code, 422)

    async def test_real_five_second_idle_and_heartbeat_after_cancel(self):
        async with asyncio.timeout(18):
            async with self.client.stream("GET", "/sse") as response:
                self.assertEqual(response.status_code, 200)
                self.assertIn("text/event-stream", response.headers["content-type"])
                self.assertEqual(response.headers["cache-control"], "no-cache, no-transform")
                frames = read_frames(response)
                kind, started = await anext(frames)
                self.assertEqual(kind, "run.started")
                self.assertEqual((await anext(frames))[0], "text.delta")
                last = time.monotonic()
                kind, heartbeat = await anext(frames)
                self.assertEqual(kind, "heartbeat")
                self.assertGreaterEqual(time.monotonic() - last, 4.8)
                self.assertLess(time.monotonic() - last, 7.5)
                self.assertEqual(set(heartbeat), {"timestamp"})
                self.assertFalse(self.model.closed.is_set(), "心跳不能取消模型")
                cancelled = await self.client.post(f"/run/{started['runId']}/cancel")
                self.assertEqual(cancelled.status_code, 202)
                kind, failed = await anext(frames)
                self.assertEqual((kind, failed["data"]["code"]), ("run.failed", "CANCELLED"))
                last = time.monotonic()
                self.assertEqual((await anext(frames))[0], "heartbeat")
                self.assertGreaterEqual(time.monotonic() - last, 4.8)

    async def test_model_error_has_safe_terminal(self):
        self.model.fail = True
        with self.assertLogs("app.core.agent_loop", level="ERROR"):
            run_id = await self.create_run()
            self.model.release.set()
            events = await self.finished(run_id)
        self.assertEqual(events[-1].type, "run.failed")
        self.assertEqual(events[-1].data.code, "MODEL_ERROR")
        self.assertNotIn("private", events[-1].data.message)
        self.assertEqual((await self.client.get(f"/run/{run_id}")).json()["status"], "failed")

    async def test_legacy_reconnect_creates_independent_runs(self):
        ids = []
        for _ in range(2):
            async with self.client.stream("GET", "/sse") as response:
                async for kind, data in read_frames(response):
                    self.assertEqual(kind, "run.started")
                    ids.append(data["runId"])
                    break
        self.assertNotEqual(ids[0], ids[1])
