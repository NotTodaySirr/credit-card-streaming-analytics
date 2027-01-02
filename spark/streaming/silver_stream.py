"""S1-09: bounded Kafka micro-batches to Silver, quarantine and transaction results on HDFS."""
import json
import os
import re
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import NamedTuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from fx.fetch_fx_rate import HadoopStore, last_valid

SCHEMAS = ROOT.parent / "schemas"
FIELDS = set(json.loads((SCHEMAS / "kafka.schema.json").read_text())["required"])
VN = timezone(timedelta(hours=7))


class Attempt(NamedTuple):
    """A valid transaction before filtering. Order follows transaction_results.schema.json."""
    user_id: str
    card: str
    transaction_date: str
    transaction_time: str
    result: str
    merchant_name: str
    merchant_city: str
    merchant_state: str
    zip: str
    mcc: str
    use_chip: str
    amount_usd: Decimal
    pos_errors: str
    is_fraud: bool
    has_pos_error: bool


def reject_constant(token):
    raise ValueError(token)


def examine(raw):
    """Return (outcome, attempt).

    outcome is a rejection reason or the Silver fields with the USD amount.
    attempt is an Attempt, or None for an invalid record. Its two flags are independent,
    while result keeps only the primary reason.
    """
    try:
        row = json.loads((raw or b"").decode("utf8"), parse_constant=reject_constant)
    except (ValueError, RecursionError):
        return "MALFORMED_JSON", None
    if (not isinstance(row, dict) or row.keys() != FIELDS
            or not all(isinstance(v, str) for v in row.values())):
        return "INVALID_RECORD", None
    r = {k: v.strip() for k, v in row.items()}
    year, month, day = r["Year"], r["Month"], r["Day"]
    clock, amount, fraud = r["Time"], r["Amount"], r["Is Fraud?"].lower()
    if (not all(r[k] for k in ("Card", "Merchant Name", "Merchant City"))
            or not re.fullmatch(r"[0-9]{4}-[0-9]{1,2}-[0-9]{1,2}", f"{year}-{month}-{day}")
            or not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9](?::[0-5][0-9])?", clock)
            or not re.fullmatch(r"\$?-?[0-9]{1,14}(?:\.[0-9]{1,2})?", amount)
            or fraud not in ("yes", "no")):
        return "INVALID_RECORD", None
    try:
        d = date(int(year), int(month), int(day))
    except ValueError:
        return "INVALID_RECORD", None
    when = (f"{d.day:02}/{d.month:02}/{year}", clock + ":00" if len(clock) == 5 else clock)
    is_fraud, has_pos_error = fraud == "yes", bool(r["Errors?"])
    result = "FRAUD" if is_fraud else "POS_ERROR" if has_pos_error else "SUCCESS"
    usd = Decimal(amount.lstrip("$"))
    attempt = Attempt(r["User"], r["Card"], *when, result, r["Merchant Name"],
                      r["Merchant City"], r["Merchant State"], r["Zip"], r["MCC"], r["Use Chip"],
                      usd, r["Errors?"], is_fraud, has_pos_error)
    if result != "SUCCESS":
        return result, attempt
    return (r["Card"], *when, r["Merchant Name"], r["Merchant City"], usd), attempt


def classify(raw):
    return examine(raw)[0]


def convert(usd, rate):
    return (usd * rate).quantize(Decimal(1), rounding=ROUND_HALF_UP)


def path(key):
    return os.environ["HDFS_NAMENODE_URL"].rstrip("/") + "/" + os.environ[key].strip("/")


def batch_rate(store, checkpoint, batch_id):
    name = f"{checkpoint}/rates/{batch_id}.json"
    if not store.fs.exists(store.path(name)):
        quote = last_valid(store, datetime.now(VN).date())
        if not quote:
            raise RuntimeError("No valid USD/VND rate. Run S1-07 then restart.")
        effective, rate = quote
        store.fs.mkdirs(store.path(checkpoint + "/rates"))
        store.write(name, json.dumps(dict(effective_date=str(effective), rate=rate)))
    return Decimal(str(json.loads(store.read(name))["rate"]))


def publish(spark, store, directory, key, rows, schema):
    """Publish one complete file atomically. Replay can finish any missing sink."""
    if not rows:
        return
    target = store.path(f"{directory}/{key}.parquet")
    if store.fs.exists(target):
        return
    stage = store.path(f"{directory}/_stage-{key}")
    spark.createDataFrame(rows, schema).coalesce(1).write.mode("overwrite").parquet(str(stage))
    part, = store.fs.globStatus(store.path(stage, "part-*.parquet"))
    if not store.fs.rename(part.getPath(), target):
        raise IOError(f"Cannot publish {target}")
    store.fs.delete(stage, True)


def start(spark, available_now=False):
    from pyspark.sql.types import StructType

    topic = os.environ["KAFKA_TOPIC"]
    checkpoint = path("HDFS_CHECKPOINT_DIR") + "/s1-09/" + topic
    silver = StructType.fromJson(json.loads((SCHEMAS / "silver.schema.json").read_text()))
    results = StructType.fromJson(
        json.loads((SCHEMAS / "transaction_results.schema.json").read_text()))
    # Older .env files do not have this key yet.
    os.environ.setdefault("HDFS_TRANSACTION_RESULTS_DIR",
                          os.environ.get("HDFS_BASE_DIR", "/credit_card") + "/transaction_results")
    quarantine = "topic string, partition int, offset long, raw_value binary, reason string"
    store = HadoopStore(spark)

    def process(batch, batch_id):
        accepted, rejected, attempts = [], [], []
        # The source caps each trigger at 500 messages for the low-volume POS feed.
        for event in batch.toLocalIterator():
            result, attempt = examine(event.value)
            if attempt:
                attempts.append((event.topic, event.partition, event.offset, *attempt))
            if isinstance(result, str):
                rejected.append((event.topic, event.partition, event.offset, event.value, result))
            else:
                accepted.append(result)
        key = f"{topic}-{batch_id:020d}"
        publish(spark, store, path("HDFS_QUARANTINE_DIR"), key, rejected, quarantine)
        publish(spark, store, path("HDFS_TRANSACTION_RESULTS_DIR"), key, attempts, results)
        if accepted:
            rate = batch_rate(store, checkpoint, batch_id)
            rows = [(*r[:-1], convert(r[-1], rate))
                    for r in accepted]
            publish(spark, store, path("HDFS_SILVER_DIR"), key, rows, silver)
        print(f"batch={batch_id} silver={len(accepted)} quarantine={len(rejected)} "
              f"results={len(attempts)}", flush=True)

    events = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS_INTERNAL"])
              .option("subscribe", topic).option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 500).load()
              .select("topic", "partition", "offset", "value"))
    writer = events.writeStream.foreachBatch(process).option("checkpointLocation", checkpoint)
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="30 seconds")
    return writer.start()


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("pos-silver").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        start(spark).awaitTermination()
    finally:
        spark.stop()
