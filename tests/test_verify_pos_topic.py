import csv
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

from verify_pos_topic import SCHEMA, check


COLUMNS = json.loads(SCHEMA.read_text(encoding="utf-8"))["required"]
TOPIC = "verifier-regression"
BROKER = "localhost:9092"


class VerifierTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.fixture = Path(temp.name) / "sample.csv"
        consumer = patch("verify_pos_topic.Consumer")
        self.consumer = consumer.start().return_value
        self.addCleanup(consumer.stop)
        self.consumer.list_topics.return_value = SimpleNamespace(topics={
            TOPIC: SimpleNamespace(error=None, partitions={0: Mock()}),
        })
        self.consumer.get_watermark_offsets.return_value = (0, 1)
        self.row = ["1"] + [""] * (len(COLUMNS) - 1)
        self.values = dict(zip(COLUMNS, self.row))
        self.write_fixture(COLUMNS, self.row)

    def write_fixture(self, header, row):
        with self.fixture.open("w", newline="", encoding="utf-8-sig") as handle:
            csv.writer(handle).writerows([header, row])

    def mock_record(self, value):
        self.consumer.poll.return_value = Mock(
            **{"offset.return_value": 0, "error.return_value": None, "value.return_value": value}
        )

    def test_single_partition_check_rejects_other_partitions(self):
        metadata = self.consumer.list_topics.return_value.topics[TOPIC]
        metadata.partitions[1] = Mock()
        self.mock_record(json.dumps(self.values).encode())
        with self.assertRaisesRegex(ValueError, "single-partition"):
            check(self.fixture, BROKER, TOPIC)
        self.consumer.get_watermark_offsets.assert_not_called()
        self.consumer.poll.assert_not_called()
        self.consumer.close.assert_called_once()

    def test_one_column_csv_rejected_even_if_kafka_matches(self):
        self.write_fixture(["Wrong"], ["one"])
        self.mock_record(b'{"Wrong":"one"}')
        with self.assertRaisesRegex(ValueError, "header must match"):
            check(self.fixture, BROKER, TOPIC)
        self.consumer.poll.assert_not_called()

    def test_schema_width_cannot_be_inferred_from_csv_row(self):
        for row in (self.row[:-1], self.row + [""], []):
            with self.subTest(width=len(row)):
                self.write_fixture(COLUMNS, row)
                with self.assertRaisesRegex(ValueError, "line 2: expected 15 fields"):
                    check(self.fixture, BROKER, TOPIC)
        self.consumer.poll.assert_not_called()

    def test_value_types_duplicate_keys_and_tombstone_are_rejected(self):
        non_string = json.dumps({**self.values, "User": 1}).encode()
        duplicate = b'{"User":"1",' + json.dumps(self.values).encode()[1:]
        for value, reason in ((non_string, "CSV/JSON"), (duplicate, "duplicate"), (None, "Null Kafka")):
            with self.subTest(reason=reason):
                self.mock_record(value)
                with self.assertRaisesRegex(ValueError, reason):
                    check(self.fixture, BROKER, TOPIC)

    def test_valid_single_partition_fixture_is_accepted(self):
        self.mock_record(json.dumps(self.values).encode())
        with patch("builtins.print") as output:
            check(self.fixture, BROKER, TOPIC)
        self.assertIn("PASS: 1 ordered UTF-8 JSON records", output.call_args.args[0])
        self.consumer.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
