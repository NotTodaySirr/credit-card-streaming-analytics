"""SCRUM-25: verify the synthetic POS handoff without starting Kafka or Spark."""

import json
import tempfile
import unittest
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from producer.generate_synthetic_data import DEFAULT_OUTPUT, DEFAULT_SEED, generate_rows, write_csv
from producer.pos_producer import ROOT, records
from spark.streaming.kafka_reader import classify as validate_message, load_fields
from spark.streaming.silver_stream import classify, convert


def event_time(row):
    return datetime.strptime(
        f"{row['Year']}-{row['Month']}-{row['Day']} {row['Time']}", "%Y-%m-%d %H:%M:%S"
    )


class SyntheticDataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        columns = json.loads((ROOT / "schemas/kafka.schema.json").read_text(encoding="utf-8"))
        with DEFAULT_OUTPUT.open(encoding="utf-8", newline="") as stream:
            cls.rows = list(records(stream, columns["required"]))
        path = DEFAULT_OUTPUT.with_name("synthetic_expected_results.json")
        cls.expected = json.loads(path.read_text(encoding="utf-8"))

    def test_reproducible_csv_matches_checked_in_sample(self):
        with tempfile.TemporaryDirectory() as folder:
            target = Path(folder) / "generated.csv"
            for _ in range(2):
                write_csv(target, DEFAULT_SEED)
                self.assertEqual(target.read_bytes(), DEFAULT_OUTPUT.read_bytes())
            write_csv(target, DEFAULT_SEED + 1)
            self.assertNotEqual(target.read_bytes(), DEFAULT_OUTPUT.read_bytes())

    def test_contract_and_reconciliation_across_seeds(self):
        fields = load_fields()
        rate = Decimal(self.expected["vnd_per_usd"])
        for rows in (self.rows, generate_rows(0), generate_rows(100)):
            users = defaultdict(Counter)
            cities = defaultdict(Counter)
            for row in rows:
                payload = json.dumps(row).encode()
                self.assertEqual(validate_message(payload, fields), ("SCHEMA_OK", ""))
                user = users[row["User"]]
                city = cities[row["Merchant City"]]
                self.assertEqual(row["Merchant Name"], self.expected["cities"][row["Merchant City"]]["merchant"])
                user["attempts"] += 1
                city["attempts"] += 1
                user["raw_errors"] += bool(row["Errors?"])
                city["fraud"] += row["Is Fraud?"] == "Yes"
                result = classify(payload)
                if isinstance(result, str):
                    self.assertIn(result, ("FRAUD", "POS_ERROR"))
                    user[result] += 1
                else:
                    amount = convert(result[-1], rate)
                    for group in (user, city):
                        group["success"] += 1
                        group["net_vnd"] += amount

            self.assertEqual(users, {k: Counter(v) for k, v in self.expected["users"].items()})
            self.assertEqual(sum(users.values(), Counter()), Counter(self.expected["total"]))
            for name, expected in self.expected["cities"].items():
                counts = {k: v for k, v in expected.items() if k != "merchant"}
                self.assertEqual(cities[name], Counter(counts))

    def test_q5_interleaving_cards_and_window_boundaries(self):
        times = [event_time(r) for r in self.rows]
        self.assertEqual(times, sorted(times))
        burst = [(r["Time"], r["User"], r["Card"]) for r in self.rows if r["Merchant City"] == "ONLINE"]
        self.assertEqual(burst, [
            ("10:00:00", "101", "01"), ("10:01:00", "102", "01"),
            ("10:02:00", "101", "02"), ("10:04:00", "101", "01"),
        ])
        for day, span in [("2", 300), ("3", 301)]:
            events = [event_time(r) for r in self.rows
                      if r["Day"] == day and r["User"] == "103" and r["Time"].startswith("16:")]
            self.assertEqual(len(events), 3)
            self.assertEqual((events[-1] - events[0]).total_seconds(), span)

    def test_time_patterns_purchases_and_returns(self):
        accepted = [r for r in self.rows if not r["Errors?"] and r["Is Fraud?"] == "No"]
        hours = Counter(event_time(r).hour for r in accepted)
        self.assertEqual(hours.most_common(1), [(12, 16)])
        counts = Counter()
        net_usd = Counter()
        for row in accepted:
            group = "weekend" if event_time(row).weekday() >= 5 else "weekday"
            counts[group] += 1
            net_usd[group] += Decimal(row["Amount"].lstrip("$"))
        self.assertEqual(counts, {"weekday": 21, "weekend": 26})
        self.assertEqual(net_usd, {"weekday": 265, "weekend": 2510})
        amounts = [(Decimal(r["Amount"].lstrip("$")), r["Time"], r["Merchant City"]) for r in accepted]
        self.assertEqual([a for a in amounts if a[0] >= 500], [
            (1000, "19:00:00", "Miami"), (1200, "19:00:00", "Miami"),
        ])
        self.assertEqual([a[0] for a in amounts if a[0] < 0], [-25])
        fraud = [r for r in self.rows if r["Is Fraud?"] == "Yes"]
        self.assertEqual({event_time(r).hour for r in fraud}, {21})
        self.assertEqual(sum(event_time(r).hour == 21 for r in self.rows), 9)
        self.assertEqual(sum(bool(r["Errors?"]) for r in fraud), 1)
