import json
import tempfile
import unittest
from unittest.mock import Mock, patch
from uuid import UUID

from app.consumer import PoisonEvent, handle, process
from app.sink import Sink
from app.verify import analyze


class SinkTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.sink = Sink(f"{self.directory.name}/sink.sqlite")

    def tearDown(self):
        self.sink.close()
        self.directory.cleanup()

    def test_restart_reuses_pending_event_without_sequence_gap(self):
        event = self.sink.next_event(1, 2)
        self.assertEqual(event, self.sink.next_event(1, 2))
        self.sink.delivered(event["event_id"])
        second = self.sink.next_event(1, 2)
        self.sink.delivered(second["event_id"])
        third = self.sink.next_event(1, 2)
        self.assertEqual((event["user_id"], event["seq"]), ("p1-u1", 1))
        self.assertEqual((third["user_id"], third["seq"]), ("p1-u1", 2))
        self.assertNotEqual(second["user_id"], event["user_id"])
        self.assertEqual(str(UUID(event["event_id"])), event["event_id"])

    def test_producer_ownership_and_two_percent_poison(self):
        events = []
        for pod in (1, 2, 3):
            for _ in range(100):
                event = self.sink.next_event(pod, 5)
                events.append(event)
                self.sink.delivered(event["event_id"])
                self.assertTrue(event["user_id"].startswith(f"p{pod}-"))
        self.assertEqual(sum(event["payload"]["poison"] for event in events), 6)

    def test_duplicate_is_counted_without_second_business_effect(self):
        event = self.sink.next_event(1, 1)
        self.assertTrue(self.sink.save(event, 1, "events", 0, 0))
        self.assertFalse(self.sink.save(event, 2, "events", 0, 0))
        self.assertEqual(self.sink.db.execute("SELECT COUNT(*) FROM processed").fetchone()[0], 1)
        self.assertEqual(self.sink.db.execute("SELECT value FROM counters").fetchone()[0], 1)

    def test_failed_write_does_not_acknowledge_event(self):
        message = Mock()
        message.value.return_value = json.dumps(self.sink.next_event(1, 1)).encode()
        sink = Mock()
        sink.save.side_effect = OSError("disk full")
        with self.assertRaisesRegex(OSError, "disk full"):
            process(message, sink, 1, 0, Mock())


class ProcessingTests(unittest.TestCase):
    def test_poison_raises_every_time(self):
        for _ in range(3):
            with self.assertRaises(PoisonEvent):
                handle({"payload": {"poison": True}}, 0)

    def test_dlt_is_confirmed_after_exactly_three_failed_attempts(self):
        message = Mock()
        message.value.return_value = b'{"event_id":"dead","payload":{"poison":true}}'
        message.topic.return_value = "events"
        message.partition.return_value = 2
        message.offset.return_value = 42
        message.key.return_value = b"user"
        sink = Mock()
        with patch("app.consumer.handle", side_effect=PoisonEvent("bad")) as handler:
            with patch("app.consumer.deliver") as publish:
                process(message, sink, 1, 0, Mock())
        self.assertEqual(handler.call_count, 3)
        sink.save.assert_not_called()
        headers = dict(publish.call_args.args[4])
        self.assertEqual(headers["source_topic"], b"events")
        self.assertEqual(headers["source_partition"], b"2")
        self.assertEqual(headers["source_offset"], b"42")

    def test_failed_dlt_delivery_propagates_without_success(self):
        message = Mock()
        message.value.return_value = b'{"event_id":"dead","payload":{"poison":true}}'
        with patch("app.consumer.handle", side_effect=PoisonEvent("bad")):
            with patch("app.consumer.deliver", side_effect=RuntimeError("broker unavailable")):
                with self.assertRaisesRegex(RuntimeError, "broker unavailable"):
                    process(message, Mock(), 1, 0, Mock())


class VerificationTests(unittest.TestCase):
    def generated(self, seq, poison=False, delivered=True):
        event = {"event_id": str(seq), "user_id": "user", "seq": seq, "payload": {"poison": poison}}
        return {"event_id": str(seq), "body": json.dumps(event), "delivered": delivered}

    def processed(self, seq):
        return {"event_id": str(seq), "user_id": "user", "seq": seq}

    def test_missing_last_event_is_detected(self):
        result = analyze([self.generated(1), self.generated(2)], [self.processed(1)], [], 0)
        self.assertEqual(result["users"]["user"]["missing"], [2])
        self.assertFalse(result["ok"])

    def test_sequence_gap_is_detected_even_if_inventory_also_has_a_gap(self):
        result = analyze([self.generated(1), self.generated(3)],
                         [self.processed(1), self.processed(3)], [], 0)
        self.assertEqual(result["users"]["user"]["missing"], [2])
        self.assertFalse(result["ok"])

    def test_poison_in_dlt_closes_sequence_gap(self):
        generated = [self.generated(1), self.generated(2, poison=True), self.generated(3)]
        dead = json.loads(generated[1]["body"])
        headers = {"error": "poison", "source_topic": "events", "source_partition": "0", "source_offset": "1"}
        result = analyze(generated, [self.processed(1), self.processed(3)], [(dead, headers)], 7)
        self.assertTrue(result["ok"])
        self.assertEqual(result["missing"], 0)
        self.assertEqual(result["duplicates"], 7)

    def test_counts_each_late_lower_sequence(self):
        result = analyze([self.generated(i) for i in range(1, 5)],
                         [self.processed(i) for i in (1, 4, 2, 3)], [], 0)
        self.assertTrue(result["ok"])
        self.assertEqual(result["order_violations"], 2)

    def test_healthy_event_in_dlt_is_invalid(self):
        generated = self.generated(1)
        result = analyze([generated], [], [(json.loads(generated["body"]), {})], 0)
        self.assertFalse(result["ok"])
        self.assertEqual(result["invalid"], 1)

    def test_empty_run_or_pending_publishes_cannot_pass(self):
        self.assertFalse(analyze([], [], [], 0)["ok"])
        self.assertFalse(analyze([self.generated(1, delivered=False)], [self.processed(1)], [], 0)["ok"])


if __name__ == "__main__":
    unittest.main()
