"""Durable per-topic dashboard metrics. One SQLite connection per request."""

import re
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone


def validate_topic(topic):
    if (not isinstance(topic, str) or topic in (".", "..")
            or not re.fullmatch(r"[A-Za-z0-9._-]{1,249}", topic)):
        raise ValueError("Invalid Kafka topic")
    return topic


def event_values(event):
    fields = {"topic", "partition", "offset", "kafka_ms", "result", "amount_vnd"}
    if not isinstance(event, dict) or event.keys() != fields:
        raise ValueError("Expected a sanitized event")
    topic = validate_topic(event["topic"])
    position = (event["partition"], event["offset"], event["kafka_ms"])
    if any(type(n) is not int or not 0 <= n < 2**63 for n in position):
        raise ValueError("Invalid Kafka metadata")
    result, amount = event["result"], event["amount_vnd"]
    if result == "SUCCESS":
        if type(amount) is not int or abs(amount) >= 10**28:
            raise ValueError("Expected whole VND within decimal(28,0)")
    elif result not in ("FRAUD", "POS_ERROR") or amount is not None:
        raise ValueError("Expected a rejection with no amount")
    # SQLite INTEGER is only 64 bits. Preserve the full Silver decimal as text.
    return (topic, *position, result, str(amount) if amount is not None else None)


class LiveStore:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path)) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    topic TEXT NOT NULL, partition_id INTEGER NOT NULL,
                    offset_id INTEGER NOT NULL, kafka_ms INTEGER NOT NULL,
                    result TEXT NOT NULL, amount_vnd TEXT, received_ms INTEGER NOT NULL,
                    PRIMARY KEY (topic, partition_id, offset_id)
                ) WITHOUT ROWID
            """)

    def check(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("SELECT 1 FROM events LIMIT 1")

    def append(self, events):
        if not isinstance(events, list) or not 1 <= len(events) <= 500:
            raise ValueError("Expected 1 to 500 events")
        received_ms = time.time_ns() // 1_000_000
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executemany("""
                INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(topic, partition_id, offset_id) DO NOTHING
            """, ((*event_values(event), received_ms) for event in events))
            return db.total_changes

    def summary(self, topic):
        counts = {"SUCCESS": 0, "FRAUD": 0, "POS_ERROR": 0}
        net = returns = 0
        latest = updated = None
        with closing(sqlite3.connect(self.path)) as db:
            rows = db.execute("""
                SELECT result, amount_vnd, kafka_ms, received_ms
                FROM events WHERE topic = ?
            """, (validate_topic(topic),))
            for result, amount, kafka_ms, received_ms in rows:
                counts[result] += 1
                if result == "SUCCESS":
                    vnd = int(amount)
                    net += vnd
                    returns += vnd < 0
                latest = max(latest or 0, kafka_ms)
                updated = max(updated or 0, received_ms)
        return {
            "topic": topic, "attempt_count": sum(counts.values()),
            "success_count": counts["SUCCESS"], "net_amount_vnd": net,
            "fraud_count": counts["FRAUD"], "pos_error_count": counts["POS_ERROR"],
            "return_count": returns, "latest_kafka_ms": latest,
            "updated_at": None if updated is None else datetime.fromtimestamp(
                updated / 1000, timezone.utc).isoformat(timespec="milliseconds"),
        }

    def receipts(self, topic):
        """Bounded diagnostics for the isolated latency test, without POS fields."""
        with closing(sqlite3.connect(self.path)) as db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute("""
                SELECT partition_id AS partition, offset_id AS offset, kafka_ms
                FROM events WHERE topic = ? ORDER BY received_ms DESC LIMIT 500
            """, (validate_topic(topic),))]
