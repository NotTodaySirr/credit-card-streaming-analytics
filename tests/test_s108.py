import json
import unittest
from pathlib import Path

from spark.streaming.kafka_reader import classify, load_fields


class KafkaReaderTests(unittest.TestCase):
    def setUp(self):
        self.fields = load_fields()
        fixture = Path(__file__).resolve().parents[1] / "schemas/acceptance_cases.json"
        self.cases = json.loads(fixture.read_text(encoding="utf-8"))["cases"]

    def test_contract(self):
        self.assertEqual(len(self.fields), 15)
        for case in self.cases:
            with self.subTest(case=case["id"]):
                raw = case.get("raw_value", json.dumps(case.get("value"))).encode()
                expected = {
                    "invalid_synthetic_missing_keys": "INVALID_RECORD",
                    "invalid_synthetic_json_syntax": "MALFORMED_JSON",
                }.get(case["id"], "SCHEMA_OK")
                self.assertEqual(classify(raw, self.fields)[0], expected)

    def test_malformed(self):
        for value in (None, b"", bytes([255]), b"NaN", b"Infinity", b"{"):
            self.assertEqual(classify(value, self.fields)[0], "MALFORMED_JSON")

    def test_wrong_structure(self):
        row = self.cases[0]["value"]
        for obj in (None, [], {}, dict(row, extra="x"), dict(row, Card=123)):
            self.assertEqual(classify(json.dumps(obj).encode(), self.fields)[0], "INVALID_RECORD")

    def test_details_do_not_include_values(self):
        row = dict(self.cases[0]["value"], Card=["sensitive"])
        self.assertEqual(classify(json.dumps(row).encode(), self.fields),
                         ("INVALID_RECORD", "expected_string=Card"))
