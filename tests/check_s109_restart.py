"""Run with spark-submit twice, using an isolated, single-partition Kafka topic."""
import json
import os
import sys
from collections import Counter
from decimal import Decimal

sys.path.insert(0, "/opt/spark-apps/streaming")
import silver_stream as job
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType


def check(spark, phase):
    topic = os.environ["KAFKA_TOPIC"]
    assert topic.startswith("s109-test-") and phase in ("first", "restart")
    for key in ("FX", "CHECKPOINT", "SILVER", "QUARANTINE", "TRANSACTION_RESULTS"):
        os.environ[f"HDFS_{key}_DIR"] = f"/tmp/{topic}/{key.lower()}"
    fixture = json.loads((job.SCHEMAS / "acceptance_cases.json").read_text())
    cases = fixture["cases"]
    # Keep one success and one rejection for the second process.
    ordered = cases[1:-1] + [cases[0], cases[-1]]
    split = len(ordered) - 2
    if phase == "first":
        today = job.datetime.now(job.VN).date().isoformat()
        job.HadoopStore(spark).write(today + ".json", json.dumps(dict(
            processing_date=today, effective_date=today, source="api",
            currency="USD/VND", rate=fixture["usd_vnd_rate"])))
        ordered = ordered[:split]

    def payload(case):
        return (case["raw_value"] if "raw_value" in case else json.dumps(case["value"])).encode()

    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS_INTERNAL"])
    for field in ("key", "value"):
        props.put(field + ".serializer", "org.apache.kafka.common.serialization.ByteArraySerializer")
    api = jvm.org.apache.kafka.clients.producer
    producer = api.KafkaProducer(props)
    try:
        for c in ordered[0 if phase == "first" else split:]:
            producer.send(api.ProducerRecord(topic, payload(c))).get()
    finally:
        producer.close()
    query = job.start(spark, available_now=True)
    query.awaitTermination(120) or sys.exit("Timed out")
    assert query.lastProgress["batchId"] == (0 if phase == "first" else 1)
    silver = spark.read.parquet(job.path("HDFS_SILVER_DIR"))
    schema = StructType.fromJson(json.loads((job.SCHEMAS / "silver.schema.json").read_text()))
    assert silver.schema.simpleString() == schema.simpleString()
    assert Counter(map(tuple, silver.collect())) == Counter(
        tuple(c["expected_silver"]) for c in ordered if "expected_silver" in c)
    rejected = spark.read.parquet(job.path("HDFS_QUARANTINE_DIR")).collect()
    assert Counter((r.topic, r.partition, r.offset, bytes(r.raw_value), r.reason)
                   for r in rejected) == Counter(
        (topic, 0, i, payload(c), c["expected_quarantine"])
        for i, c in enumerate(ordered) if "expected_quarantine" in c)
    results = spark.read.parquet(job.path("HDFS_TRANSACTION_RESULTS_DIR"))
    schema = StructType.fromJson(
        json.loads((job.SCHEMAS / "transaction_results.schema.json").read_text()))
    assert results.schema.simpleString() == schema.simpleString()
    expected = []
    for i, c in enumerate(ordered):
        result = c.get("expected_quarantine", "SUCCESS")
        if result in ("SUCCESS", "FRAUD", "POS_ERROR"):
            v = c["value"]
            clock = v["Time"] if len(v["Time"]) == 8 else v["Time"] + ":00"
            expected.append((topic, 0, i, v["User"], v["Card"],
                             f"{int(v['Day']):02}/{int(v['Month']):02}/{v['Year']}", clock, result,
                             *(v[k].strip() for k in ("Merchant Name", "Merchant City",
                                                      "Merchant State", "Zip", "MCC", "Use Chip")),
                             Decimal(v["Amount"].strip().lstrip("$")), v["Errors?"].strip(),
                             v["Is Fraud?"].strip().lower() == "yes", bool(v["Errors?"].strip())))
    assert Counter(map(tuple, results.collect())) == Counter(expected)
    print(f"PASS {phase}: silver={len(ordered)-len(rejected)} quarantine={len(rejected)} "
          f"results={len(expected)}")


if __name__ == "__main__":
    session = SparkSession.builder.appName("check-s109").getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    try:
        check(session, sys.argv[1])
    finally:
        session.stop()
