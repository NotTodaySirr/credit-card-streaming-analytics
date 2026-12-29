"""S1-08: observe POS Kafka messages without exposing card data."""
import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path


def load_fields():
    path = Path(__file__).resolve().parents[2] / "schemas/kafka.schema.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    fields = frozenset(schema["required"])
    if (schema["type"] != "object" or schema["additionalProperties"]
            or fields != schema["properties"].keys()
            or any(p["type"] != "string" for p in schema["properties"].values())):
        raise ValueError("Unsupported Kafka schema: expected required string fields only")
    return fields


def reject_constant(value):
    raise ValueError(value)


def classify(value, fields):
    if not value:
        return "MALFORMED_JSON", "empty"
    try:
        record = json.loads(value.decode("utf-8"), parse_constant=reject_constant)
    except (ValueError, RecursionError):
        return "MALFORMED_JSON", "invalid_utf8_or_json"
    if not isinstance(record, dict):
        return "INVALID_RECORD", "expected_object"
    if missing := sorted(fields - record.keys()):
        return "INVALID_RECORD", "missing=" + ",".join(missing)
    if record.keys() - fields:
        return "INVALID_RECORD", "unexpected_fields"
    wrong = sorted(k for k in fields if not isinstance(record[k], str))
    if wrong:
        return "INVALID_RECORD", "expected_string=" + ",".join(wrong)
    return "SCHEMA_OK", ""


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--available-now", action="store_true", help="Drain pending offsets and exit")
    mode.add_argument("--seconds", type=int, help="Run a timed streaming demo")
    args = parser.parse_args()
    if args.seconds is not None and args.seconds <= 0:
        parser.error("--seconds must be positive")

    fields = load_fields()
    topic = os.environ["KAFKA_TOPIC"]
    brokers = os.environ["KAFKA_BOOTSTRAP_SERVERS_INTERNAL"]
    root = os.environ["HDFS_NAMENODE_URL"].rstrip("/")
    directory = os.environ["HDFS_CHECKPOINT_DIR"].strip("/")
    checkpoint = f"{root}/{directory}/s1-08/{topic}"

    def log_batch(batch, batch_id):
        for row in batch.toLocalIterator():
            status, detail = classify(row.value, fields)
            print(json.dumps(dict(
                read_at=datetime.now(timezone.utc).isoformat(),
                kafka_ms=row.kafka_ms, batch=batch_id, topic=row.topic,
                partition=row.partition, offset=row.offset,
                status=status, detail=detail,
            )), flush=True)

    spark = SparkSession.builder.appName("pos-kafka-reader").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        events = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", brokers)
                  .option("subscribe", topic)
                  .option("startingOffsets", "earliest")
                  .option("maxOffsetsPerTrigger", 500)
                  .load()
                  .selectExpr("topic", "partition", "offset", "value",
                              "unix_millis(timestamp) AS kafka_ms"))
        writer = (events.writeStream.foreachBatch(log_batch)
                  .option("checkpointLocation", checkpoint))
        trigger = {"availableNow": True} if args.available_now else {"processingTime": "1 second"}
        query = writer.trigger(**trigger).start()
        print(f"Streaming topic={topic} checkpoint={checkpoint}", flush=True)
        if args.seconds is None:
            query.awaitTermination()
        elif not query.awaitTermination(args.seconds):
            query.processAllAvailable()
            query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
