import io
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import check_s203_live as probe


class LiveProbeTests(unittest.TestCase):
    def test_settings_precedence(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(probe, "ROOT", Path(folder)), \
                patch.dict(os.environ, {"KAFKA_BOOTSTRAP_SERVERS_HOST": "host:9000"}, clear=True):
            (probe.ROOT / ".env.example").write_text("LIVE_API_HOST_PORT=8090\nLIVE_TARGET_LATENCY_SECONDS=3\n")
            (probe.ROOT / ".env").write_text(
                "LIVE_API_HOST_PORT=8100\nKAFKA_BOOTSTRAP_SERVERS_HOST=local:9000\n")
            topic = ["--topic", "s203-test-probe"]
            args = probe.parse_args(topic)
            self.assertEqual(args.url, "http://127.0.0.1:8100")
            self.assertEqual(args.brokers, "host:9000")
            self.assertEqual(args.target_seconds, 3)
            self.assertEqual(probe.parse_args(topic + ["--target-seconds", "2.5"]).target_seconds, 2.5)

    def test_rejects_unusable_latency_targets(self):
        for value in ("nan", "inf", "0", "-1"):
            with self.subTest(value=value), patch("sys.stderr", new=io.StringIO()), \
                    self.assertRaises(SystemExit):
                probe.parse_args(["--topic", "s203-test-probe", "--target-seconds", value])


if __name__ == "__main__":
    unittest.main()
