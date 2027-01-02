import csv
import io
import json
import tempfile
import unittest
from decimal import Decimal
from functools import partial
from http.server import ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import urlopen

from infra.live.server import Dashboard, Ingestion
from infra.live.store import LiveStore
from spark.streaming.live_stream import Settings, prepare_events, send_batch


SAMPLES = Path(__file__).resolve().parents[1] / "data/sample"


def rows(filename):
    with (SAMPLES / filename).open(encoding="utf-8-sig", newline="") as source:
        for offset, row in enumerate(csv.DictReader(source)):
            yield SimpleNamespace(topic="test", partition=0, offset=offset,
                                  kafka_ms=1000 + offset, value=json.dumps(row).encode())


class LiveStreamTests(unittest.TestCase):
    def test_silver_rules_and_no_sensitive_fields(self):
        rate = Mock(return_value=Decimal("25000"))
        events = prepare_events(rows("sample_pos_transactions.csv"), rate)
        rate.assert_called_once_with()
        self.assertEqual(len(events), 11)
        self.assertEqual(sum(e["amount_vnd"] or 0 for e in events), 10_084_500)
        self.assertEqual([e["result"] for e in events].count("FRAUD"), 2)
        self.assertEqual([e["result"] for e in events].count("POS_ERROR"), 1)
        for event in events:
            self.assertEqual(set(event), {"topic", "partition", "offset", "kafka_ms",
                                          "amount_vnd", "result"})

    def test_no_fx_for_rejections_or_malformed_input(self):
        rate = Mock()
        invalid = SimpleNamespace(value=b"malformed")
        events = prepare_events([invalid, *list(rows("sample_pos_transactions.csv"))[8:]], rate)
        rate.assert_not_called()
        self.assertEqual([e["amount_vnd"] for e in events], [None] * 3)

    def test_failed_delivery_stops_batch_after_bounded_retries(self):
        settings = Settings("http://test", 1, 1, 2)
        with patch("spark.streaming.live_stream.time.sleep"), \
                patch("spark.streaming.live_stream.urlopen", side_effect=TimeoutError) as send:
            with self.assertRaises(TimeoutError):
                send_batch([{}], settings)
            self.assertEqual(send.call_count, 3)

    def test_invalid_acknowledgement_fails_the_batch(self):
        settings = Settings("http://test", 1, 1, 0)
        for receipt in (None, {}, {"inserted": False}, {"inserted": -1}, {"inserted": 2}):
            with self.subTest(receipt=receipt), patch("spark.streaming.live_stream.urlopen") as send:
                response = io.BytesIO(json.dumps(receipt).encode())
                response.status = 200
                send.return_value = response
                with self.assertRaisesRegex(RuntimeError, "Invalid batch acknowledgement"):
                    send_batch([{}], settings)

    def test_retry_accepts_duplicate_after_a_transient_error(self):
        settings = Settings("http://test", 1, 1, 1)
        response = io.BytesIO(b'{"inserted": 0}')
        response.status = 200
        busy = HTTPError(settings.api_url, 429, "Busy", {}, None)
        with patch("spark.streaming.live_stream.time.sleep"), \
                patch("spark.streaming.live_stream.urlopen", side_effect=[busy, response]) as send:
            self.assertEqual(send_batch([{}], settings), 0)
            self.assertEqual(send.call_count, 2)

    def test_config_rejects_invalid_settings(self):
        for key, value in (("LIVE_TRIGGER_SECONDS", "0"), ("LIVE_HTTP_MAX_RETRIES", "-1"),
                           ("LIVE_HTTP_TIMEOUT_SECONDS", "0"), ("LIVE_API_INTERNAL_URL", "")):
            env = {"LIVE_API_INTERNAL_URL": "http://test", key: value}
            with self.subTest(key=key), self.assertRaises(ValueError):
                Settings.from_env(env)

    def listener(self, handler):
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        Thread(target=server.serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{server.server_port}"

    def test_real_http_delivery_replay_and_read_only_boundary(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        store = LiveStore(Path(folder.name) / "events.db")
        writer = self.listener(partial(Ingestion, store=store))
        reader = self.listener(partial(Dashboard, store=store, topic="test"))
        settings = Settings(writer, 1, 3, 0)
        events = prepare_events(rows("synthetic_pos_transactions.csv"), lambda: Decimal("25000"))
        self.assertEqual(send_batch(events, settings), 54)
        self.assertEqual(send_batch(events, settings), 0)
        with urlopen(reader + "/api/v1/summary") as response:
            summary = json.load(response)
        expected = json.loads((SAMPLES / "synthetic_expected_results.json").read_text())["total"]
        self.assertEqual(summary["success_count"], expected["success"])
        self.assertEqual(summary["net_amount_vnd"], expected["net_vnd"])
        self.assertEqual(summary["fraud_count"], expected["FRAUD"])
        self.assertEqual(summary["pos_error_count"], expected["POS_ERROR"])
        self.assertEqual(summary["return_count"], 1)
        with self.assertRaises(HTTPError) as error:
            send_batch([{"card": "private"}], settings)
        self.assertEqual(error.exception.code, 400)
        with self.assertRaises(HTTPError):
            urlopen(reader + "/internal/batches", data=b"[]")
        with self.assertRaises(HTTPError):
            urlopen(reader + "/api/v1/receipts")


if __name__ == "__main__":
    unittest.main()
