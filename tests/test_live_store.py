import tempfile
import unittest
from pathlib import Path

from infra.live.store import LiveStore


def event(offset=0, **changes):
    return dict({"topic": "pos", "partition": 0, "offset": offset, "kafka_ms": 1000 + offset,
                 "result": "SUCCESS", "amount_vnd": 25_000}, **changes)


class LiveStoreTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "live.db"
        self.store = LiveStore(self.path)

    def test_empty_then_mixed_batch(self):
        self.assertIsNone(self.store.summary("pos")["updated_at"])
        self.store.append([event(), event(1, amount_vnd=-10_000),
                           event(2, result="POS_ERROR", amount_vnd=None),
                           event(3, result="FRAUD", amount_vnd=None)])
        summary = self.store.summary("pos")
        self.assertTrue(summary.pop("updated_at").endswith("+00:00"))
        self.assertEqual(summary, dict(topic="pos", attempt_count=4, success_count=2,
                                       return_count=1, net_amount_vnd=15_000, fraud_count=1,
                                       pos_error_count=1, latest_kafka_ms=1003))

    def test_retry_across_restart_and_topic_isolation(self):
        self.assertEqual(self.store.append([event(), event(), event(partition=1),
                                            event(topic="other")]), 3)
        before = self.store.summary("pos")
        restarted = LiveStore(self.path)
        self.assertEqual(restarted.append([event()]), 0)
        self.assertEqual(restarted.summary("pos"), before)
        self.assertEqual(before["success_count"], 2)
        self.assertEqual(restarted.summary("other")["success_count"], 1)
        self.assertEqual(restarted.receipts("other"), [{"partition": 0, "offset": 0, "kafka_ms": 1000}])

    def test_invalid_row_rolls_back_entire_batch(self):
        for change in ({"amount_vnd": True}, {"amount_vnd": 10**28}, {"offset": -1},
                       {"result": "FRAUD"}, {"result": "INVALID_RECORD"}, {"card": "private"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.store.append([event(), {**event(1), **change}])
            self.assertEqual(self.store.receipts("pos"), [])

    def test_exact_sum_beyond_sqlite_integer_range(self):
        amount = 10**28 - 1
        self.store.append([event(amount_vnd=amount), event(1, amount_vnd=amount)])
        self.assertEqual(self.store.summary("pos")["net_amount_vnd"], 2 * amount)


if __name__ == "__main__":
    unittest.main()
