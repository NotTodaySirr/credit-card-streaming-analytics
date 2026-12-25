"""Read-only acceptance check for a fresh, single-partition S1-05 test topic."""

import argparse
import csv
import json
from collections.abc import Iterator
from pathlib import Path
from typing import TextIO

from confluent_kafka import Consumer, KafkaException, TopicPartition


SCHEMA = Path(__file__).resolve().parents[1] / "schemas" / "kafka.schema.json"


def expected_records(source: TextIO) -> Iterator[dict[str, str]]:
    # Compare against the shared schema, independently of the producer parser.
    columns = json.loads(SCHEMA.read_text(encoding="utf-8"))["required"]
    reader = csv.reader(source, strict=True)
    if next(reader, None) != columns:
        raise ValueError("CSV header must match schemas/kafka.schema.json exactly.")
    for row in reader:
        if len(row) != len(columns):
            raise ValueError(f"CSV line {reader.line_num}: expected {len(columns)} fields, got {len(row)}.")
        yield dict(zip(columns, row))


def unique_json_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Kafka JSON contains duplicate field names.")
    return result


def check(csv_path: Path, brokers: str, topic: str) -> None:
    consumer = Consumer({"bootstrap.servers": brokers, "group.id": "hd10-pos-verification",
                         "enable.auto.commit": False, "allow.auto.create.topics": False})
    try:
        metadata = consumer.list_topics(timeout=10).topics.get(topic)
        if metadata is None:
            raise ValueError(f"Kafka topic not found: {topic}.")
        if metadata.error is not None:
            raise KafkaException(metadata.error)
        if set(metadata.partitions) != {0}:
            raise ValueError("Expected a single-partition test topic (partition 0 only).")
        partition = TopicPartition(topic, 0)
        low, high = consumer.get_watermark_offsets(partition, timeout=10)
        if low != 0:
            raise ValueError("Expected a fresh test topic starting at offset zero.")
        consumer.assign([TopicPartition(topic, 0, 0)])
        count = 0
        with csv_path.open(encoding="utf-8-sig", newline="") as source:
            for expected in expected_records(source):
                if count >= high:
                    raise ValueError(f"Missing Kafka record at offset {count}.")
                msg = consumer.poll(10)
                if msg is None:
                    raise TimeoutError(f"No record at offset {count} within 10 seconds.")
                if msg.error():
                    raise KafkaException(msg.error())
                value = msg.value()
                if value is None:
                    raise ValueError(f"Null Kafka value at offset {count}; expected a JSON object.")
                actual = json.loads(value.decode("utf-8"), object_pairs_hook=unique_json_fields)
                if msg.offset() != count or actual != expected:
                    raise ValueError(f"CSV/JSON or order mismatch at offset {count}.")
                count += 1
        if not count or count != high:
            raise ValueError(f"CSV rows={count}, Kafka end offset={high}; expected equal nonzero counts.")
        print(f"PASS: {count} ordered UTF-8 JSON records match the source; partition=0 offsets=0..{high - 1}.")
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", required=True, type=Path)
    parser.add_argument("--brokers", required=True)
    parser.add_argument("--topic", required=True)
    options = parser.parse_args()
    try:
        check(options.csv, options.brokers, options.topic)
    except (ValueError, OSError, csv.Error, KafkaException) as error:
        parser.exit(1, f"FAIL: {error}\n")
