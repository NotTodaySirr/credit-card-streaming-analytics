import csv
import json
import unittest
from collections import Counter
from decimal import Decimal
from pathlib import Path

from spark.streaming.silver_stream import SCHEMAS, Attempt, classify, convert, examine


class SilverTests(unittest.TestCase):
    def test_rounding(self):
        for usd, expected in [("0.01", 251), ("-0.01", -251), ("0", 0)]:
            self.assertEqual(convert(Decimal(usd), Decimal("25050")), expected)

    def test_sample(self):
        root = Path(__file__).resolve().parents[1] / "data/sample"
        actual, reasons = Counter(), Counter()
        with (root / "sample_pos_transactions.csv").open(encoding="utf-8-sig") as stream:
            for row in csv.DictReader(stream):
                result = classify(json.dumps(row).encode())
                if isinstance(result, str):
                    reasons[result] += 1
                else:
                    actual[(*result[:-1], str(convert(result[-1], Decimal("25000"))))] += 1
        with (root / "sample_silver.csv").open(encoding="utf-8-sig") as stream:
            rows = csv.reader(stream)
            next(rows)
            self.assertEqual(actual, Counter(map(tuple, rows)))
        self.assertEqual(reasons, {"FRAUD": 2, "POS_ERROR": 1, "INVALID_RECORD": 2})

    def test_attempts(self):
        path = Path(__file__).resolve().parents[1] / "data/sample/sample_pos_transactions.csv"
        with path.open(encoding="utf-8-sig") as stream:
            rows = [{**row, "User": f" u{i} "} for i, row in enumerate(csv.DictReader(stream))]
        # The last two sample rows have an invalid date and an invalid amount.
        attempts = [examine(json.dumps(row).encode())[1] for row in rows]
        self.assertEqual([a and a[:5] for a in attempts], [
            ("u0", "0", "01/09/2002", "06:21:00", "SUCCESS"),
            ("u1", "0", "01/09/2002", "06:42:00", "SUCCESS"),
            ("u2", "0", "01/09/2002", "06:45:07", "SUCCESS"),
            ("u3", "0", "02/09/2002", "06:22:00", "SUCCESS"),
            ("u4", "0", "01/10/2002", "06:56:00", "SUCCESS"),
            ("u5", "0", "03/01/2003", "05:32:00", "SUCCESS"),
            ("u6", "0", "05/09/2002", "20:41:00", "SUCCESS"),
            ("u7", "0", "11/09/2002", "13:17:00", "SUCCESS"),
            ("u8", "0", "15/11/2015", "12:55:00", "FRAUD"),
            ("u9", "0", "28/12/2003", "12:54:00", "POS_ERROR"),
            ("u10", "0", "01/09/2002", "06:46:00", "FRAUD"),
            None, None])

    def test_attempt_matches_schema_and_keeps_both_flags(self):
        schema = json.loads((SCHEMAS / "transaction_results.schema.json").read_text())
        names = [field["name"] for field in schema["fields"]]
        self.assertEqual(names, ["topic", "partition", "offset", *Attempt._fields])
        cases = json.loads((SCHEMAS / "acceptance_cases.json").read_text(encoding="utf-8"))["cases"]
        both, = (c["value"] for c in cases
                 if c["id"] == "fraud_synthetic_takes_priority_over_pos_error")
        self.assertEqual(examine(json.dumps(both).encode())[1], (
            "0", "0", "01/09/2002", "06:46:00", "FRAUD", "-727612092139916043", "Monterey Park",
            "CA", "91754.0", "5411", "Swipe Transaction", Decimal("99.00"), "Bad PIN", True, True))
        for fraud, errors, flags, result in (
                ("No", " ", (False, False), "SUCCESS"), ("No", "Bad PIN", (False, True), "POS_ERROR"),
                ("Yes", "", (True, False), "FRAUD")):
            row = {**both, "Is Fraud?": fraud, "Errors?": errors}
            attempt = examine(json.dumps(row).encode())[1]
            self.assertEqual((attempt[-2:], attempt.result), (flags, result))

    def test_invalid_bytes(self):
        for raw in (None, b"", bytes([255]), b"NaN"):
            self.assertEqual(classify(raw), "MALFORMED_JSON")
