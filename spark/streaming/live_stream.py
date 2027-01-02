"""S2-03: independent, checkpointed Kafka feed for the live dashboard."""

import argparse
import json
import os
import time
from dataclasses import dataclass
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

if __package__:
    from . import silver_stream as silver
else:
    import silver_stream as silver


@dataclass(frozen=True)
class Settings:
    api_url: str
    trigger_seconds: int
    timeout_seconds: int
    retries: int

    @classmethod
    def from_env(cls, env):
        config = cls(env["LIVE_API_INTERNAL_URL"].rstrip("/"),
                     int(env.get("LIVE_TRIGGER_SECONDS", 1)),
                     int(env.get("LIVE_HTTP_TIMEOUT_SECONDS", 3)),
                     int(env.get("LIVE_HTTP_MAX_RETRIES", 3)))
        url = urlsplit(config.api_url)
        if url.scheme not in ("http", "https") or not url.hostname or url.query or url.fragment:
            raise ValueError("Invalid LIVE_API_INTERNAL_URL")
        if config.trigger_seconds < 1 or config.timeout_seconds < 1 or config.retries < 0:
            raise ValueError("Expected positive trigger and timeout, non-negative retries")
        return config


def prepare_events(rows, load_rate):
    """Reuse Silver rules. Resolve FX at most once and only for successes."""
    rate = None
    events = []
    for row in rows:
        outcome, attempt = silver.examine(row.value)
        if attempt is None:
            continue
        result = attempt.result
        amount = None
        if result == "SUCCESS":
            if rate is None:
                rate = load_rate()
            amount = int(silver.convert(outcome[-1], rate))
        events.append(dict(topic=row.topic, partition=row.partition, offset=row.offset,
                           kafka_ms=row.kafka_ms, result=result, amount_vnd=amount))
    return events


def send_batch(events, settings):
    request = Request(settings.api_url + "/internal/batches", data=json.dumps(events).encode(),
                      headers={"Content-Type": "application/json"})
    for attempt in range(settings.retries + 1):
        try:
            with urlopen(request, timeout=settings.timeout_seconds) as response:
                if response.status != 200:
                    raise RuntimeError("Expected a committed batch acknowledgement")
                receipt = json.load(response)
                inserted = receipt.get("inserted") if isinstance(receipt, dict) else None
                # A replay may legitimately insert zero rows. Never checkpoint
                # a batch on a malformed or impossible acknowledgement.
                if type(inserted) is not int or not 0 <= inserted <= len(events):
                    raise RuntimeError("Invalid batch acknowledgement")
                return inserted
        except (OSError, HTTPException) as exc:
            if isinstance(exc, HTTPError) and exc.code < 500 and exc.code not in (408, 429):
                raise
            if attempt == settings.retries:
                raise  # Spark must retry this batch on restart.
            time.sleep(min(2 ** attempt, 5))


def start(spark, available_now=False):
    settings = Settings.from_env(os.environ)
    topic = os.environ["KAFKA_TOPIC"]
    checkpoint = silver.path("HDFS_CHECKPOINT_DIR") + "/s2-03/" + topic
    store = silver.HadoopStore(spark)

    def process(batch, batch_id):
        events = prepare_events(batch.toLocalIterator(),
                                lambda: silver.batch_rate(store, checkpoint, batch_id))
        inserted = send_batch(events, settings) if events else 0
        print(f"live batch={batch_id} attempts={len(events)} inserted={inserted}", flush=True)

    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS_INTERNAL"])
              .option("subscribe", topic).option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 500).load()
              .selectExpr("topic", "partition", "offset", "value",
                          "unix_millis(timestamp) AS kafka_ms"))
    writer = source.writeStream.foreachBatch(process).option("checkpointLocation", checkpoint)
    trigger = ({"availableNow": True} if available_now
               else {"processingTime": f"{settings.trigger_seconds} seconds"})
    print(f"Starting live feed topic={topic} trigger={trigger} checkpoint={checkpoint}", flush=True)
    return writer.trigger(**trigger).start()


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--available-now", action="store_true", help="Drain pending offsets and exit")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("pos-live").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        start(spark, args.available_now).awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
