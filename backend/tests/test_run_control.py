"""存储、Agent、执行控制的离线测试；用 Event 精确控制竞态，不轮询状态。"""

import asyncio
import unittest

from app.core.agent_loop import AgentLoop
from app.core.auth import Principal
from app.core.run_control import RunControl
from app.core.run_event import (
    EmptyData, RunCompleted, RunStarted, TextDelta, TextDeltaData, now_iso,
)
from app.core.run_store import InMemoryRunStore, RunCancellationRequested, RunNotFoundError

ALICE = Principal("alice")
BOB = Principal("bob")
ADMIN = Principal("operator", True)


def started(run_id="r", seq=1):
    return RunStarted(run_id=run_id, seq=seq, timestamp=now_iso(), data=EmptyData())


def completed(run_id="r", seq=2):
    return RunCompleted(run_id=run_id, seq=seq, timestamp=now_iso(), data=EmptyData())


def delta(run_id="r", seq=2):
    return TextDelta(run_id=run_id, seq=seq, timestamp=now_iso(), data=TextDeltaData(delta="x"))


async def collect(events):
    return [event async for event in events]


class RunStoreTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = InMemoryRunStore()

    async def test_duplicate_create_preserves_history_and_owner(self):
        await self.store.create_run("r", "alice")
        await self.store.append_event("r", started())
        with self.assertRaises(ValueError):
            await self.store.create_run("r", "bob")
        self.assertEqual((await self.store.get_run("r")).owner_id, "alice")
        self.assertEqual(len(await collect(self.store.get_events("r"))), 1)

    async def test_unknown_read_does_not_create_run(self):
        with self.assertRaises(RunNotFoundError):
            await collect(self.store.get_events("missing"))
        self.assertEqual(await self.store.get_status("missing"), "not_found")
        self.assertEqual(await self.store.list_runs(), [])

    async def test_slow_reader_does_not_hold_global_lock(self):
        await self.store.create_run("r", "alice")
        await self.store.append_event("r", started())
        history = self.store.get_events("r")
        try:
            await anext(history)  # 消费者暂停在 yield，故意不继续读取。
            await asyncio.wait_for(self.store.create_run("other", "bob"), 1)
            await asyncio.wait_for(self.store.append_event("r", completed()), 1)
            self.assertEqual(await self.store.get_status("r"), "completed")
        finally:
            await history.aclose()

    async def test_caller_cannot_mutate_saved_or_returned_history(self):
        await self.store.create_run("r", "alice")
        original = started()
        await self.store.append_event("r", original)
        original.seq = 999
        fragment = delta()
        await self.store.append_event("r", fragment)
        fragment.data.delta = "changed input"
        history = await collect(self.store.get_events("r"))
        self.assertEqual(history[0].seq, 1)
        self.assertEqual(history[1].data.delta, "x")
        history[1].data.delta = "changed output"
        again = await collect(self.store.get_events("r"))
        self.assertEqual(again[1].data.delta, "x")

    async def test_seq_run_id_first_event_and_terminal_validation(self):
        await self.store.create_run("r", "alice")
        with self.assertRaises(ValueError):
            await self.store.append_event("r", delta(seq=1))
        await self.store.append_event("r", started())
        for invalid in (delta(seq=3), delta(run_id="other"), started(seq=2)):
            with self.assertRaises(ValueError):
                await self.store.append_event("r", invalid)
        await self.store.append_event("r", completed())
        with self.assertRaises(ValueError):
            await self.store.append_event("r", delta(seq=3))

    async def test_cancel_wins_and_first_reason_is_preserved(self):
        await self.store.create_run("r", "alice")
        await self.store.append_event("r", started())
        self.assertTrue(await self.store.request_cancel("r", "first reason"))
        self.assertTrue(await self.store.request_cancel("r", "second reason"))
        for event in (delta(), completed()):
            with self.assertRaises(RunCancellationRequested):
                await self.store.append_event("r", event)
        await self.store.finish_cancelled("r")
        await self.store.finish_cancelled("r")
        events = await collect(self.store.get_events("r"))
        self.assertEqual(len(events), 2)
        self.assertEqual(events[-1].data.message, "first reason")
        self.assertEqual(await self.store.get_status("r"), "cancelled")

    async def test_completion_wins_and_cannot_be_overwritten(self):
        await self.store.create_run("r", "alice")
        await self.store.append_event("r", started())
        await self.store.append_event("r", completed())
        self.assertFalse(await self.store.request_cancel("r", "too late"))
        await self.store.finish_cancelled("r")
        await self.store.finish_failed("r")
        self.assertEqual(await self.store.get_status("r"), "completed")
        self.assertEqual(len(await collect(self.store.get_events("r"))), 2)

    async def test_fallback_failure_has_started_and_respects_cancellation(self):
        for rid in ("internal", "cancelled"):
            await self.store.create_run(rid, "alice")
        await self.store.finish_failed("internal")
        await self.store.request_cancel("cancelled", "stop")
        await self.store.finish_failed("cancelled")
        for rid, code in (("internal", "INTERNAL_ERROR"), ("cancelled", "CANCELLED")):
            events = await collect(self.store.get_events(rid))
            self.assertEqual([event.type for event in events], ["run.started", "run.failed"])
            self.assertEqual(events[-1].data.code, code)

    async def test_multiple_subscribers_replay_then_wait_without_stealing(self):
        await self.store.create_run("r", "alice")
        await self.store.append_event("r", started())
        first = self.store.subscribe("r")
        second = self.store.subscribe("r", after_seq=1)
        pending = []
        try:
            self.assertEqual((await anext(first)).seq, 1)
            pending = [asyncio.create_task(anext(sub)) for sub in (first, second)]
            # 仅让已创建的两个取数任务进入 Condition 等待，不是轮询。
            await asyncio.sleep(0)
            self.assertTrue(all(not task.done() for task in pending))
            await self.store.append_event("r", delta())
            values = await asyncio.wait_for(asyncio.gather(*pending), 1)
            self.assertEqual([event.seq for event in values], [2, 2])
            await self.store.append_event("r", completed(seq=3))
            self.assertEqual((await anext(first)).seq, 3)
            self.assertEqual((await anext(second)).seq, 3)
            for sub in (first, second):
                with self.assertRaises(StopAsyncIteration):
                    await anext(sub)
            replay = await collect(self.store.subscribe("r", after_seq=2))
            self.assertEqual([event.seq for event in replay], [3])
            with self.assertRaises(ValueError):
                await collect(self.store.subscribe("r", after_seq=4))
        finally:
            for task in pending:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            await first.aclose()
            await second.aclose()


class BlockingModel:
    """默认阻塞生成；cleanup_allowed 可单独延迟 finally 来验证 cancelling。"""

    def __init__(self, fail=False):
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.cleanup_started = asyncio.Event()
        self.cleanup_allowed = asyncio.Event()
        self.cleanup_allowed.set()
        self.closed = asyncio.Event()
        self.fail = fail

    async def stream(self, prompt):
        try:
            self.entered.set()
            yield "first"
            await self.release.wait()
            if self.fail:
                raise RuntimeError("private exception")
            yield "second"
        finally:
            self.cleanup_started.set()
            await self.cleanup_allowed.wait()
            self.closed.set()


class RunControlTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.controls = []
        self.models = []

    def make_control(self, model=None):
        model = model or BlockingModel()
        control = RunControl(AgentLoop(model), InMemoryRunStore())
        self.controls.append(control)
        self.models.append(model)
        return control, model

    async def asyncTearDown(self):
        for model in self.models:
            model.cleanup_allowed.set()
        await asyncio.wait_for(asyncio.gather(*[control.shutdown() for control in self.controls]), 3)
        self.assertTrue(all(not control._active for control in self.controls))

    async def finished(self, control, run_id):
        events = await asyncio.wait_for(collect(control.subscribe(run_id)), 2)
        self.assertEqual([event.seq for event in events], list(range(1, len(events) + 1)))
        terminals = [event for event in events if event.type in ("run.completed", "run.failed")]
        self.assertEqual(len(terminals), 1)
        self.assertIs(events[-1], terminals[0])
        return events

    async def test_success_and_safe_model_failure(self):
        for fail, terminal, status in ((False, "run.completed", "completed"), (True, "run.failed", "failed")):
            control, model = self.make_control(BlockingModel(fail))
            run = await control.start("hello", ALICE)
            if fail:
                with self.assertLogs("app.core.agent_loop", level="ERROR"):
                    model.release.set()
                    events = await self.finished(control, run.run_id)
                self.assertEqual(events[-1].data.code, "MODEL_ERROR")
                self.assertNotIn("private", events[-1].data.message)
            else:
                model.release.set()
                events = await self.finished(control, run.run_id)
            self.assertEqual(events[-1].type, terminal)
            self.assertEqual(await control.store.get_status(run.run_id), status)
            self.assertTrue(model.closed.is_set())

    async def test_immediate_cancel_before_runner_is_scheduled(self):
        control, model = self.make_control()
        run = await control.start("hello", ALICE)
        self.assertFalse(model.entered.is_set())
        result = await control.cancel(run.run_id, ALICE)
        self.assertEqual(result.outcome, "cancel_requested")
        events = await self.finished(control, run.run_id)
        self.assertFalse(model.entered.is_set(), "提前取消不应再调用模型")
        self.assertEqual([event.type for event in events], ["run.started", "run.failed"])
        self.assertEqual(events[-1].data.code, "CANCELLED")

    async def test_concurrent_cancel_during_model_wait_has_one_terminal(self):
        control, model = self.make_control()
        run = await control.start("hello", ALICE)
        await asyncio.wait_for(model.entered.wait(), 1)
        results = await asyncio.wait_for(asyncio.gather(*[
            control.cancel(run.run_id, ALICE) for _ in range(10)
        ]), 2)
        self.assertTrue(all(item.outcome in ("cancel_requested", "already_finished") for item in results))
        events = await self.finished(control, run.run_id)
        self.assertEqual(events[-1].data.code, "CANCELLED")
        self.assertTrue(model.closed.is_set())
        again = await control.cancel(run.run_id, ALICE)
        self.assertEqual((again.outcome, again.run.status), ("already_finished", "cancelled"))

    async def test_cancelling_until_cleanup_really_finishes(self):
        control, model = self.make_control()
        model.cleanup_allowed.clear()
        run = await control.start("hello", ALICE)
        await asyncio.wait_for(model.entered.wait(), 1)
        await control.cancel(run.run_id, ALICE, "first")
        await asyncio.wait_for(model.cleanup_started.wait(), 1)
        self.assertEqual(await control.store.get_status(run.run_id), "cancelling")
        self.assertFalse(model.closed.is_set())
        await control.cancel(run.run_id, ALICE, "second")
        # 再次取消不能中断正在 await 的 finally，也不覆盖原因。
        self.assertFalse(model.closed.is_set())
        model.cleanup_allowed.set()
        events = await self.finished(control, run.run_id)
        self.assertEqual(events[-1].data.message, "first")
        self.assertTrue(model.closed.is_set())

    async def test_completed_then_cancel_retains_success(self):
        control, model = self.make_control()
        model.release.set()
        run = await control.start("hello", ALICE)
        await self.finished(control, run.run_id)
        result = await control.cancel(run.run_id, ALICE)
        self.assertEqual((result.outcome, result.run.status), ("already_finished", "completed"))

    async def test_completion_cancel_race_keeps_one_terminal(self):
        for _ in range(10):
            control, model = self.make_control()
            run = await control.start("hello", ALICE)
            await asyncio.wait_for(model.entered.wait(), 1)
            model.release.set()
            cancel_task = asyncio.create_task(control.cancel(run.run_id, ALICE))
            await asyncio.wait_for(cancel_task, 1)
            await self.finished(control, run.run_id)
            self.assertIn(await control.store.get_status(run.run_id), ("completed", "cancelled"))

    async def test_subscription_close_does_not_cancel_independent_run(self):
        control, model = self.make_control()
        run = await control.start("hello", ALICE)
        await asyncio.wait_for(model.entered.wait(), 1)
        subscription = control.subscribe(run.run_id)
        self.assertEqual((await anext(subscription)).type, "run.started")
        await subscription.aclose()
        self.assertFalse(model.closed.is_set())
        self.assertEqual(await control.store.get_status(run.run_id), "running")
        await control.cancel(run.run_id, ALICE)
        await self.finished(control, run.run_id)

    async def test_owner_admin_active_filtering_and_shutdown(self):
        control, model = self.make_control()
        alice = await control.start("alice", ALICE)
        bob = await control.start("bob", BOB)
        self.assertEqual([run.run_id for run in await control.list_active(ALICE)], [alice.run_id])
        self.assertEqual({run.run_id for run in await control.list_active(ADMIN)}, {alice.run_id, bob.run_id})
        with self.assertRaises(RunNotFoundError):
            await control.cancel(alice.run_id, BOB)
        with self.assertRaises(RunNotFoundError):
            await control.get_run(alice.run_id, BOB)
        await control.cancel(alice.run_id, ADMIN)
        await control.shutdown()
        self.assertEqual(await control.list_active(ADMIN), [])
        self.assertEqual(control._active, {})
        with self.assertRaises(RuntimeError):
            await control.start("too late", ALICE)

    async def test_agent_close_propagates_to_retained_model_generator(self):
        closed = asyncio.Event()

        class RetainedModel:
            def stream(self, prompt):
                async def fragments():
                    try:
                        yield "text"
                        await asyncio.Event().wait()
                    finally:
                        closed.set()
                # 保留引用，排除“仅因为 GC 才关闭生成器”的假阳性。
                self.iterator = fragments()
                return self.iterator

        model = RetainedModel()
        events = AgentLoop(model).loop("hello", run_id="retained")
        try:
            self.assertEqual((await anext(events)).type, "run.started")
            self.assertEqual((await anext(events)).type, "text.delta")
        finally:
            await events.aclose()
        self.assertTrue(closed.is_set())
