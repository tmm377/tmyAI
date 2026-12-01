"""验证前端使用的单轮 HTTP 契约；模型替身回显输入，不访问外部 API。"""

import asyncio
import unittest

import httpx

from app.core.auth import Principal
from app.main import create_app


class RecordingModel:
    def __init__(self):
        self.prompts = []

    async def stream(self, prompt):
        self.prompts.append(prompt)
        yield "收到："
        yield prompt


class SingleTurnTests(unittest.IsolatedAsyncioTestCase):
    async def test_posted_prompt_reaches_model_and_events_are_replayable(self):
        model = RecordingModel()
        app = create_app(model=model, tokens={"test-token": Principal("alice")})
        control = app.state.run_control
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://localhost:3001",
                headers={"Authorization": "Bearer test-token"},
            ) as client:
                run_ids = []
                for prompt in ("你好，世界\n这是第一轮", "只发送第二轮当前输入"):
                    response = await client.post("/run", json={"prompt": prompt})
                    self.assertEqual(response.status_code, 201)
                    run_id = response.json()["runId"]
                    run_ids.append(run_id)

                    async def collect():
                        return [event async for event in control.subscribe(run_id)]

                    events = await asyncio.wait_for(collect(), timeout=2)
                    self.assertEqual([event.type for event in events], [
                        "run.started", "text.delta", "text.delta", "run.completed",
                    ])
                    self.assertEqual([event.seq for event in events], [1, 2, 3, 4])
                    self.assertEqual("".join(
                        event.data.delta for event in events if event.type == "text.delta"
                    ), "收到：" + prompt)
                    history = await client.get(f"/run/{run_id}/history")
                    self.assertEqual(history.status_code, 200)
                    self.assertEqual(len(history.json()["events"]), 4)
                    state = await client.get(f"/run/{run_id}")
                    self.assertEqual(state.json()["status"], "completed")
                self.assertNotEqual(*run_ids)
                # 第二轮只拿到当前 prompt，服务端没有偷偷拼上第一轮或共享历史。
                self.assertEqual(model.prompts, ["你好，世界\n这是第一轮", "只发送第二轮当前输入"])
        finally:
            await control.shutdown()
