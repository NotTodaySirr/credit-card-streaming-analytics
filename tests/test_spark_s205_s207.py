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
from decimal import Decimal
from pathlib import Path
from unittest import mock

# A host may have pyspark but not the Java and Hadoop versions of the image.
if not Path("/opt/spark-apps").is_dir():
    raise unittest.SkipTest("Run with spark-submit in odap-spark-master")

sys.path.insert(0, "/opt/spark-apps/batch")
SAMPLE = Path("/opt/spark-data/sample/synthetic_pos_transactions.csv")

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

    def attempt(self, offset, user, fraud=False, error=False, merchant="m", city="ONLINE"):
        result = "FRAUD" if fraud else "POS_ERROR" if error else "SUCCESS"
        return ("t", 0, offset, user, "0", "01/01/2027", "10:00:00", result, merchant, city, "",
                "", "5411", "Chip Transaction", Decimal("1.00"), "Bad PIN" if error else "",
                fraud, error)

    def attempts(self, rows):
        return self.spark.createDataFrame(rows, tables.contract("transaction_results.schema.json"))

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

    def test_invalid_settings_stop_before_spark(self):
        bad = ("0", "-5", "1441", "x", "5.5", "1_0", " ", "5 # minutes", '"5"', "9" * 30)
        cases = [(q5, "Q5_WINDOW_MINUTES", "--window-minutes", v) for v in bad]
        cases += [(q5, "Q5_MIN_TRANSACTIONS", "--min-transactions", v) for v in ("1", "1001", "x")]
        cases += [(q79, "FRAUD_MIN_ATTEMPTS", "--min-attempts", v) for v in ("0", "-1", "x")]
        for module, key, option, value in cases:
            for env, argv in (({key: value}, []), ({}, [f"{option}={value}"])):
                with self.subTest(key=key, value=value, argv=argv), \
                        mock.patch.dict(os.environ, env), \
                        mock.patch.object(tables, "open_session") as session, \
                        contextlib.redirect_stderr(io.StringIO()) as err:
                    with self.assertRaises(SystemExit) as stop:
                        module.main(argv)
                    self.assertEqual(stop.exception.code, 2)
                    session.assert_not_called()
                    self.assertIn(key, err.getvalue())
                    self.assertIn(repr(value), err.getvalue())
        # A valid option still wins over a bad .env value.
        with mock.patch.dict(os.environ, Q5_WINDOW_MINUTES="x"):
            self.assertEqual(q5.parse_args(["--window-minutes", "4"]).window_minutes, 4)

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
        source = tables.results_from_pos_csv(self.spark, str(SAMPLE))
        options = ["--output-dir", str(self.out), "--min-attempts", "5"]
        silver = source.filter("result = 'SUCCESS'").selectExpr(
            "card", "transaction_date", "transaction_time", "merchant_name", "merchant_city",
            "cast(amount_usd * 25000 as decimal(28,0)) amount_vnd")
        for name, frame in (("results", source), ("silver", silver)):
            path = str(self.out / name)
            frame.write.parquet("file://" + path)
            options += [f"--{name}-path", path]
        log = io.StringIO()
        with contextlib.redirect_stdout(log):
            q79.run(self.spark, q79.parse_args(options))
        self.assertNotIn("WARNING", log.getvalue())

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
        self.assertEqual([tuple(m.values()) for m in self.read("q7_fraud_by_merchant.csv")], [
            ("9001", "1", "26", "4", "15.3846", "80.0", "ABNORMAL_REVIEW"),
            ("9004", "1", "1", "1", "100.0", "20.0", "INSUFFICIENT_SAMPLE"),
            ("9002", "1", "23", "0", "0.0", "0.0", "NORMAL_SUFFICIENT_SAMPLE"),
            ("9003", "1", "4", "0", "0.0", "0.0", "INSUFFICIENT_SAMPLE")])
        pairs = self.read("q7_fraud_by_hour_merchant.csv")
        self.assertEqual(sum(int(c["attempt_count"]) for c in pairs), 54)
        self.assertEqual([(c["hour_of_day"], c["merchant_name"], c["fraud_count"])
                          for c in pairs if c["fraud_count"] != "0"],
                         [("21", "9001", "4"), ("21", "9004", "1")])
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
            overall_fraud_rate_pct="9.2593", overall_error_rate_pct="5.5556",
            # (5/13) / 4 Users, and (2/15 + 1/13) / 4 Users
            mean_user_fraud_rate_pct="9.6154", mean_user_error_rate_pct="5.2564",
            high_fraud_user_count="1", high_error_user_count="2"))

    def test_q9_average_rates_differ(self):
        # u1: 1 fraud in 10 attempts. u2: 1 fraud in 2 attempts, which also has a POS error.
        rows = [self.attempt(i, "u1", fraud=i == 0) for i in range(10)]
        rows += [self.attempt(10, "u2", fraud=True, error=True), self.attempt(11, "u2")]
        users, summary = q79.analyze_q9(self.attempts(rows), 1)
        row = summary.first()
        self.assertEqual((row.overall_fraud_rate_pct, row.mean_user_fraud_rate_pct),
                         (16.6667, 30.0))  # 2/12 and (10% + 50%) / 2
        self.assertEqual((row.overall_error_rate_pct, row.mean_user_error_rate_pct),
                         (8.3333, 25.0))  # 1/12 and (0% + 50%) / 2
        self.assertEqual({r.user_id: r.fraud_status for r in users.collect()},
                         {"u1": "NORMAL_SUFFICIENT_SAMPLE", "u2": "ABNORMAL_REVIEW"})

    def test_q7_merchant_with_several_cities(self):
        rows = [self.attempt(0, "1", fraud=True, merchant="m1", city="A"),
                self.attempt(1, "1", merchant="m1", city="B"),
                self.attempt(2, "1", merchant="m2", city="A")]
        merchants = q79.analyze_q7(self.attempts(rows), 2)["q7_fraud_by_merchant"].collect()
        self.assertEqual([tuple(r) for r in merchants], [
            ("m1", 2, 2, 1, 50.0, 100.0, "ABNORMAL_REVIEW"),
            ("m2", 1, 1, 0, 0.0, 0.0, "INSUFFICIENT_SAMPLE")])

    def test_no_fraud_blank_user_and_old_files(self):
        frame = self.attempts([self.attempt(0, "1"), self.attempt(1, "")])
        row = q79.analyze_q7(frame, 1)["q7_fraud_by_hour"].collect()[10]
        self.assertEqual((row.fraud_rate_pct, row.fraud_share_pct, row.review_status),
                         (0.0, None, "NORMAL_SUFFICIENT_SAMPLE"))
        users, _ = q79.analyze_q9(tables.known_users(frame), 1)
        self.assertEqual([r.user_id for r in users.collect()], ["1"])
        # A file from before S2-02 was extended has only the first eight columns.
        old, silver = str(self.out / "old"), str(self.out / "silver")
        frame.select(*frame.columns[:8]).write.parquet("file://" + old)
        self.spark.createDataFrame([], tables.contract("silver.schema.json")).write.parquet(
            "file://" + silver)
        args = q79.parse_args(["--results-path", old, "--silver-path", silver,
                               "--output-dir", str(self.out)])
        log = io.StringIO()
        with contextlib.redirect_stdout(log), self.assertRaisesRegex(ValueError, "2 .* no flags"):
            q79.run(self.spark, args)
        self.assertIn("Silver has 0 rows but transaction_results has 2", log.getvalue())


if __name__ == "__main__":
    unittest.main(verbosity=2, warnings="ignore")
