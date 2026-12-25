"""Stream raw POS CSV records to Kafka. Run from the repository root with -m."""

import argparse
import csv
import json
import logging
import os
import random
import re
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from itertools import chain
from pathlib import Path
from typing import TextIO

from confluent_kafka import KafkaException
from dotenv import dotenv_values

from .kafka_sink import KafkaSink


ROOT = Path(__file__).resolve().parents[1]
LOG = logging.getLogger("pos-producer")


@dataclass(frozen=True)
class Settings:
    csv_path: Path
    brokers: str
    topic: str
    min_delay: float
    max_delay: float


def settings_from(args, env: Mapping[str, str | None]) -> Settings:
    def required(key):
        value = env.get(key)
        if not value:
            raise ValueError(f"Missing configuration: {key}")
        return value

    csv_path = args.csv if args.csv is not None else ROOT / required("RAW_CSV_PATH")
    brokers = args.brokers if args.brokers is not None else required("KAFKA_BOOTSTRAP_SERVERS_HOST")
    topic = args.topic if args.topic is not None else required("KAFKA_TOPIC")
    if not brokers.strip():
        raise ValueError("Kafka bootstrap servers must not be empty.")
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,249}", topic) or topic in {".", ".."}:
        raise ValueError("Invalid Kafka topic name.")
    low, high = (float(required(k)) for k in ("PRODUCER_MIN_DELAY_SEC", "PRODUCER_MAX_DELAY_SEC"))
    if not 1 <= low <= high <= 5:
        raise ValueError("Delays must satisfy 1 <= PRODUCER_MIN_DELAY_SEC <= PRODUCER_MAX_DELAY_SEC <= 5.")
    return Settings(csv_path, brokers, topic, low, high)


def records(stream: TextIO, columns: list[str]) -> Iterator[dict[str, str]]:
    """Reject invalid CSV structure, but leave business validation to Spark."""
    reader = csv.reader(stream, strict=True)
    try:
        if next(reader, None) != columns:
            raise ValueError("CSV header (line 1) must match schemas/kafka.schema.json exactly.")
        for row in reader:
            if len(row) != len(columns):
                raise ValueError(f"CSV line {reader.line_num}: expected {len(columns)} fields, got {len(row)}.")
            yield dict(zip(columns, row))
    except csv.Error as exc:
        raise ValueError(f"Invalid CSV at line {reader.line_num}: {exc}") from exc


def publish(rows: Iterable[dict[str, str]], send: Callable[[bytes], tuple[int, int]],
            settings: Settings, *, wait=time.sleep, choose_delay=random.uniform) -> int:
    count = 0
    for row in rows:
        if count:
            delay = choose_delay(settings.min_delay, settings.max_delay)
            LOG.info("next_record=%d wait_seconds=%.3f", count + 1, delay)
            wait(delay)
        payload = json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        partition, offset = send(payload)
        count += 1
        LOG.info("ack=%d topic=%s partition=%d offset=%d", count, settings.topic, partition, offset)
    return count


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, help="Source CSV (overrides RAW_CSV_PATH).")
    parser.add_argument("--topic", help="Override KAFKA_TOPIC; use a fresh topic for verification.")
    parser.add_argument("--brokers", help="Override KAFKA_BOOTSTRAP_SERVERS_HOST.")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    try:
        config = {**dotenv_values(ROOT / ".env.example", encoding="utf-8-sig"),
                  **dotenv_values(ROOT / ".env", encoding="utf-8-sig"), **os.environ}
        settings = settings_from(args, config)
        schema = json.loads((ROOT / "schemas/kafka.schema.json").read_text(encoding="utf-8"))
        with settings.csv_path.open(encoding="utf-8-sig", newline="") as source:
            rows = records(source, schema["required"])
            first = next(rows, None)
            if first is None:
                raise ValueError("CSV contains a header but no POS records.")
            sink = KafkaSink(settings.brokers, settings.topic)
            count = publish(chain((first,), rows), sink.send, settings)
        LOG.info("complete topic=%s acknowledged=%d", settings.topic, count)
        return 0
    except (ValueError, OSError, KafkaException, BufferError) as exc:
        LOG.error("Stopped: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
