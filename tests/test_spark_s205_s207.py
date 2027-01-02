"""S2-05 and S2-07 on Spark 3.5.4, checked against S2-01 and an independent burst search.

    docker exec odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/tests/test_spark_s205_s207.py
"""
import contextlib
import csv
import io
import os
import random
import sys
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

try:
    import pyspark  # noqa: F401
except ModuleNotFoundError:
    raise unittest.SkipTest("Run with spark-submit in odap-spark-master")

ROOT = Path(__file__).resolve().parents[1]
DOCKER = Path("/opt/spark-apps").is_dir()
sys.path.insert(0, "/opt/spark-apps/batch" if DOCKER else str(ROOT / "spark/batch"))
SAMPLE = Path("/opt/spark-data" if DOCKER else ROOT / "data") / "sample/synthetic_pos_transactions.csv"

import q5_user_bursts as q5  # noqa: E402
import q7_q9_fraud_users as q79  # noqa: E402
import transaction_tables as tables  # noqa: E402

RESULT = ("topic string, partition int, offset long, user_id string, card string, "
          "transaction_date string, transaction_time string, result string")


def expected_bursts(seconds, window, minimum):
    """Plain reference: collect qualifying index ranges, then merge those sharing a row."""
    seconds = sorted(seconds)
    merged = []
    for first in range(len(seconds) - minimum + 1):
        last = first + minimum - 1
        if seconds[last] - seconds[first] <= window:
            if merged and first <= merged[-1][1]:
                merged[-1][1] = last
            else:
                merged.append([first, last])
    return [(seconds[a], seconds[b], b - a + 1,
             max(sum(0 <= end - s <= window for s in seconds) for end in seconds[a:b + 1]))
            for a, b in merged]


class AnalyticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = tables.open_session("test-s205-s207")
        cls.spark.conf.set("spark.sql.shuffle.partitions", 4)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.out = Path(temp.name) / "out"

    def read(self, name):
        with (self.out / name).open(encoding="utf-8", newline="") as stream:
            return list(csv.DictReader(stream))

    def run_q5(self, *options):
        q5.run(self.spark, q5.parse_args(
            ["--pos-csv", str(SAMPLE), "--output-dir", str(self.out), *options]))
        return self.read("q5_user_bursts.csv")

    def results(self, rows):
        return self.spark.createDataFrame(rows, RESULT)

    def test_q5_sample_and_admin_window(self):
        rows = self.run_q5("--window-minutes", "5", "--min-transactions", "3")
        self.assertEqual([tuple(r.values()) for r in rows], [
            ("101", "2027-01-01 10:00:00", "2027-01-01 10:04:00", "240", "3", "3", "2"),
            ("103", "2027-01-02 16:00:00", "2027-01-02 16:05:00", "300", "3", "3", "1")])
        self.assertEqual(self.read("q5_summary.csv")[0], dict(
            window_minutes="5", min_transactions="3", user_count="4",
            successful_transaction_count="47", flagged_user_count="2", burst_count="2",
            burst_transaction_count="6"))
        first = (self.out / "q5_user_bursts.csv").read_bytes()
        # A rerun replaces the file with the same bytes.
        self.run_q5("--window-minutes", "5", "--min-transactions", "3")
        self.assertEqual((self.out / "q5_user_bursts.csv").read_bytes(), first)
        # Six minutes also admits the 301 second case. Three minutes admits none.
        self.assertEqual(len(self.run_q5("--window-minutes", "6", "--min-transactions", "3")), 3)
        self.assertEqual(self.run_q5("--window-minutes", "3", "--min-transactions", "3"), [])
        self.assertTrue((self.out / "q5_user_bursts.csv").read_text().startswith("user_id,"))
        self.assertEqual(self.read("q5_summary.csv")[0]["burst_transaction_count"], "0")

    def test_q5_settings(self):
        with mock.patch.dict(os.environ, Q5_WINDOW_MINUTES="7", Q5_MIN_TRANSACTIONS="4"):
            args = q5.parse_args([])
            self.assertEqual((args.window_minutes, args.min_transactions), (7, 4))
            self.assertEqual(q5.parse_args(["--window-minutes", "2"]).window_minutes, 2)
        with mock.patch.dict(os.environ, Q5_WINDOW_MINUTES="", Q5_MIN_TRANSACTIONS=""):
            args = q5.parse_args([])
            self.assertEqual((args.window_minutes, args.min_transactions), (5, 3))
        for key, value in (("Q5_WINDOW_MINUTES", "0"), ("Q5_WINDOW_MINUTES", "x"),
                           ("Q5_MIN_TRANSACTIONS", "1")):
            with mock.patch.dict(os.environ, {key: value}), self.assertRaises(SystemExit), \
                    contextlib.redirect_stderr(io.StringIO()):
                q5.parse_args([])

    def test_q5_matches_reference(self):
        rng, start = random.Random(5), datetime(2027, 1, 1, 23, 30)  # crosses midnight
        seconds = {f"u{u}": [rng.randrange(3600) for _ in range(rng.randrange(1, 60))]
                   for u in range(12)}
        seconds["ties"] = [60, 60, 60, 60, 500]
        rows = []
        for user, values in seconds.items():
            for value in values:
                when = start + timedelta(seconds=value)
                rows.append(("t", len(rows) % 2, len(rows), user, "0", f"{when:%d/%m/%Y}",
                             f"{when:%H:%M:%S}", "SUCCESS"))
                # Rejected attempts at the same moment must change nothing.
                rows.append(("t", 2, len(rows), user, "9", *rows[-1][5:7], "POS_ERROR"))
        frame = self.results(rows).repartition(3)
        for window, minimum in ((60, 2), (180, 3), (300, 3), (300, 5)):
            actual = sorted(
                (r.user_id, r.burst_start, r.burst_end, r.transaction_count,
                 r.max_transactions_in_window)
                for r in q5.find_bursts(frame, window, minimum).collect())
            expected = sorted(
                (user, str(start + timedelta(seconds=a)), str(start + timedelta(seconds=b)), n, m)
                for user, values in seconds.items()
                for a, b, n, m in expected_bursts(values, window, minimum))
            self.assertTrue(expected)
            self.assertEqual(actual, expected, (window, minimum))

    def test_q7_q9_sample_from_parquet(self):
        # Use the same Parquet layout as HDFS instead of the CSV shortcut.
        source = tables.tables_from_pos_csv(self.spark, str(SAMPLE))
        options = ["--output-dir", str(self.out), "--min-attempts", "5"]
        for name in ("results", "quarantine", "silver"):
            path = str(self.out / name)
            getattr(source, name).write.parquet("file://" + path)
            options += [f"--{name}-path", path]
        q79.run(self.spark, q79.parse_args(options))

        hours = self.read("q7_fraud_by_hour.csv")
        self.assertEqual([h["hour_of_day"] for h in hours], [str(i) for i in range(24)])
        self.assertEqual(sum(int(h["attempt_count"]) for h in hours), 54)
        self.assertEqual(list(hours[21].values()),
                         ["21", "9", "5", "55.5556", "100.0", "ABNORMAL_REVIEW"])
        self.assertEqual(list(hours[0].values()), ["0", "0", "0", "", "0.0", "INSUFFICIENT_SAMPLE"])
        cells = self.read("q7_fraud_by_hour_city.csv")
        self.assertEqual([(c["hour_of_day"], c["merchant_city"], c["fraud_count"])
                          for c in cells if c["fraud_count"] != "0"],
                         [("21", "Seattle", "4"), ("21", "Austin", "1")])
        self.assertEqual([tuple(u.values()) for u in self.read("q9_user_distribution.csv")], [
            ("102", "15", "13", "0", "2", "0", "0.0", "13.3333",
             "NORMAL_SUFFICIENT_SAMPLE", "ABNORMAL_REVIEW"),
            ("104", "13", "8", "5", "1", "1", "38.4615", "7.6923",
             "ABNORMAL_REVIEW", "ABNORMAL_REVIEW"),
            ("101", "12", "12", "0", "0", "0", "0.0", "0.0",
             "NORMAL_SUFFICIENT_SAMPLE", "NORMAL_SUFFICIENT_SAMPLE"),
            ("103", "14", "14", "0", "0", "0", "0.0", "0.0",
             "NORMAL_SUFFICIENT_SAMPLE", "NORMAL_SUFFICIENT_SAMPLE")])
        self.assertEqual(self.read("q9_summary.csv")[0], dict(
            user_count="4", min_attempts="5", attempt_count="54", fraud_count="5",
            raw_error_count="3", mean_fraud_per_user="1.25", mean_error_per_user="0.75",
            baseline_fraud_rate_pct="9.2593", baseline_error_rate_pct="5.5556",
            high_fraud_user_count="1", high_error_user_count="2"))

    def test_no_failures_blank_user_and_missing_quarantine(self):
        ok = ("t", 0, 0, "1", "0", "01/01/2027", "10:00:00", "SUCCESS")
        blank = ("t", 0, 1, "", "0", "01/01/2027", "10:00:00", "SUCCESS")
        rejected = q79.rejected_attempts(self.spark.createDataFrame(
            [], "topic string, partition int, offset long, raw_value binary, reason string"))
        silver = self.spark.createDataFrame([("10:00:00", "ONLINE")],
                                            "transaction_time string, merchant_city string")
        hours, _ = q79.analyze_q7(q79.fraud_by_hour_city(silver, rejected), 1)
        row = hours.collect()[10]
        self.assertEqual((row.fraud_rate_pct, row.fraud_share_pct, row.review_status),
                         (0.0, None, "NORMAL_SUFFICIENT_SAMPLE"))
        users, _ = q79.analyze_q9(tables.known_users(self.results([ok, blank])), rejected, 1)
        self.assertEqual([r.user_id for r in users.collect()], ["1"])
        with self.assertRaisesRegex(ValueError, "no quarantine row"):
            q79.analyze_q9(self.results([ok, (*blank[:3], "1", *blank[4:7], "FRAUD")]), rejected, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2, warnings="ignore")
