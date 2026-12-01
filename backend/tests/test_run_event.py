import json
import unittest

from pydantic import ValidationError

from app.core.run_event import now_iso, run_event_adapter
from app.core.sse import encode_sse_batch, encode_sse_event, encode_sse_heartbeat


class RunEventTests(unittest.TestCase):
    def setUp(self):
        self.base = {
            "runId": "run-example",
            "seq": 1,
            "timestamp": "2026-11-28T08:00:00.000Z",
        }

    def test_all_four_wire_shapes_round_trip(self):
        cases = [
            ("run.started", {}),
            ("text.delta", {"delta": "你好🌍\n\n第二行\r\n"}),
            ("run.completed", {}),
            ("run.failed", {"code": "MODEL_ERROR", "message": "模型请求失败"}),
        ]
        events = []
        for kind, data in cases:
            with self.subTest(kind=kind):
                wire = {**self.base, "type": kind, "data": data}
                event = run_event_adapter.validate_python(wire)
                encoded = encode_sse_event(event)
                self.assertTrue(encoded.startswith("data: "))
                self.assertTrue(encoded.endswith("\n\n"))
                self.assertEqual(encoded.count("\n\n"), 1)
                self.assertEqual(json.loads(encoded[6:]), wire)
                self.assertNotIn("run_id", event.model_dump(by_alias=True))
                events.append(event)
        self.assertEqual(encode_sse_batch(events), "".join(map(encode_sse_event, events)))
        self.assertEqual(encode_sse_batch([]), "")

    def test_invalid_events_are_rejected(self):
        valid = {**self.base, "type": "text.delta", "data": {"delta": "hi"}}
        invalid = [
            {**valid, "type": "run.unknown"},
            {**valid, "data": {}},
            {**valid, "data": {"delta": 123}},
            {**valid, "type": "run.started", "data": {"unexpected": "value"}},
            {**valid, "type": "run.failed", "data": {"code": "ERROR"}},
            {**valid, "seq": 0},
            {**valid, "seq": "1"},
            {**valid, "seq": True},
            {**valid, "timestamp": "not-a-date"},
            {**valid, "timestamp": "2026-11-28T08:00:00"},
            {**valid, "unexpected": True},
            {key: value for key, value in valid.items() if key != "runId"},
            {key: value for key, value in valid.items() if key != "timestamp"},
        ]
        for wire in invalid:
            with self.subTest(wire=wire), self.assertRaises(ValidationError):
                run_event_adapter.validate_python(wire)

    def test_heartbeat_is_named_and_has_no_run_seq(self):
        timestamp = now_iso()
        encoded = encode_sse_heartbeat(timestamp)
        self.assertEqual(
            encoded,
            f'event: heartbeat\ndata: {{"timestamp":"{timestamp}"}}\n\n',
        )
        self.assertNotIn('"seq"', encoded)
        self.assertNotIn('"runId"', encoded)
