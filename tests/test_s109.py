import csv
import json
import unittest
from collections import Counter
from decimal import Decimal
from pathlib import Path

from spark.streaming.silver_stream import classify, convert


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

    def test_invalid_bytes(self):
        for raw in (None, b"", bytes([255]), b"NaN"):
            self.assertEqual(classify(raw), "MALFORMED_JSON")
