import argparse
import csv
import io
import json
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from confluent_kafka import KafkaError, KafkaException

from producer.kafka_sink import KafkaSink
from producer.pos_producer import ROOT, Settings, publish, records, settings_from


COLUMNS = json.loads((ROOT / "schemas/kafka.schema.json").read_text(encoding="utf-8"))["required"]
ENV = {"RAW_CSV_PATH": "data/raw/test.csv", "KAFKA_TOPIC": "pos_transactions",
       "KAFKA_BOOTSTRAP_SERVERS_HOST": "localhost:9092", "PRODUCER_MIN_DELAY_SEC": "1",
       "PRODUCER_MAX_DELAY_SEC": "5"}
ARGS = argparse.Namespace(csv=None, brokers=None, topic=None)


def csv_stream(*rows, header=COLUMNS):
    stream = io.StringIO(newline="")
    csv.writer(stream).writerows([header, *rows])
    stream.seek(0)
    return stream


class ProducerTests(unittest.TestCase):
    def test_csv_values_are_raw_strings_not_silver(self):
        row = dict.fromkeys(COLUMNS, "")
        row.update({"Card": "001", "Merchant Name": "-90071992547409931",
                    "Merchant City": " Đà Nẵng ", "Amount": "$-1.10",
                    "Errors?": "Bad PIN,Insufficient Balance", "Is Fraud?": "Yes"})
        payload = list(records(csv_stream(list(row.values())), COLUMNS))
        self.assertEqual(payload, [row])
        sent = Mock(return_value=(0, 7))
        publish(payload, sent, settings_from(ARGS, ENV))
        self.assertEqual(json.loads(sent.call_args.args[0]), row)
        self.assertIn("Đà Nẵng".encode("utf-8"), sent.call_args.args[0])

    def test_header_contract(self):
        for header in (COLUMNS[:-1], COLUMNS[::-1], [COLUMNS[0], *COLUMNS[:-1]], []):
            with self.subTest(header=header), self.assertRaisesRegex(ValueError, "line 1"):
                list(records(csv_stream(header=header), COLUMNS))

    def test_rejects_truncated_overwide_blank_and_broken_csv(self):
        for row in ([""] * 14, [""] * 16, []):
            with self.subTest(columns=len(row)), self.assertRaisesRegex(ValueError, "line 2"):
                list(records(csv_stream(row), COLUMNS))
        malformed = io.StringIO(",".join(COLUMNS) + '\n"unterminated')
        with self.assertRaisesRegex(ValueError, "line 2"):
            list(records(malformed, COLUMNS))

    def test_pacing_is_only_between_acknowledged_records(self):
        for size in (0, 1, 13):
            with self.subTest(size=size):
                events = []
                def send(payload):
                    events.append(json.loads(payload)["User"])
                    return 0, 5
                def wait(seconds):
                    events.append(seconds)
                choose = Mock(return_value=2.375)
                n = publish(({"User": str(x)} for x in range(size)), send,
                            settings_from(ARGS, ENV), wait=wait, choose_delay=choose)
                expected = [part for i in range(size) for part in (str(i), 2.375)][:-1]
                self.assertEqual((n, events), (size, expected))
                self.assertEqual(choose.call_count, max(0, size - 1))
                for call in choose.call_args_list:
                    self.assertEqual(call.args, (1.0, 5.0))

    def test_delivery_failure_stops_without_sleeping_for_later_rows(self):
        sender = Mock(side_effect=[(0, 4), TimeoutError("no ack")])
        wait = Mock()
        with self.assertRaises(TimeoutError):
            publish([{}] * 3, sender, settings_from(ARGS, ENV), wait=wait)
        self.assertEqual((sender.call_count, wait.call_count), (2, 1))

    def test_cli_overrides_repo_configuration(self):
        settings = settings_from(ARGS, ENV)
        self.assertEqual(settings.csv_path, ROOT / "data/raw/test.csv")
        overrides = argparse.Namespace(csv=Path("fixture.csv"), brokers="test:9092", topic="alternate")
        self.assertEqual(settings_from(overrides, ENV),
                         Settings(Path("fixture.csv"), "test:9092", "alternate", 1, 5))

    def test_configuration_bounds_and_topic_name(self):
        for low, high in (("0", "5"), ("2", "1"), ("1", "6"), ("nan", "5"), ("", "5")):
            with self.subTest(low=low, high=high), self.assertRaises(ValueError):
                settings_from(ARGS, {**ENV, "PRODUCER_MIN_DELAY_SEC": low, "PRODUCER_MAX_DELAY_SEC": high})
        for topic in ("", ".", "..", "bad topic", "x" * 250):
            with self.subTest(topic=topic), self.assertRaises(ValueError):
                settings_from(ARGS, {**ENV, "KAFKA_TOPIC": topic})


class KafkaSinkTests(unittest.TestCase):
    @patch("producer.kafka_sink.Producer")
    @patch("producer.kafka_sink.AdminClient")
    def test_existing_topic_is_ok_other_admin_errors_stop(self, admin, producer):
        result = Mock()
        admin.return_value.create_topics.return_value = {"test": result}
        result.result.side_effect = KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS))
        KafkaSink("test:9092", "test")
        self.assertTrue(producer.called)
        producer.reset_mock()
        result.result.side_effect = KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
        with self.assertRaises(KafkaException):
            KafkaSink("test:9092", "test")
        producer.assert_not_called()

    @patch("producer.kafka_sink.Producer")
    @patch("producer.kafka_sink.AdminClient")
    def test_offset_returned_only_on_confirmed_delivery(self, admin, producer):
        admin.return_value.create_topics.return_value = {"test": Mock()}
        sink = KafkaSink("test:9092", "test")
        client = producer.return_value
        message = Mock()
        message.partition.return_value, message.offset.return_value = 0, 23
        for error in (None, KafkaError(KafkaError._MSG_TIMED_OUT)):
            def flush(timeout):
                client.produce.call_args.kwargs["on_delivery"](error, message)
                return 0
            client.flush.side_effect = flush
            if error is None:
                self.assertEqual(sink.send(b"{}"), (0, 23))
            else:
                with self.assertRaises(KafkaException):
                    sink.send(b"{}")
        client.flush.side_effect = None
        client.flush.return_value = 1
        with self.assertRaises(TimeoutError):
            sink.send(b"{}")


if __name__ == "__main__":
    unittest.main()
