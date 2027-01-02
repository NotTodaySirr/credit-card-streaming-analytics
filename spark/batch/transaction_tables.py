"""Shared input and output for the S2-05 and S2-07 analytics jobs.

Both jobs read the tables that S1-09 and S2-02 publish on HDFS. With --pos-csv they
build the same tables from a POS CSV using the S1-09 rules, so a full dataset can be
analysed without replaying it through Kafka.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import uuid
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

_THIS_DIR = Path(__file__).resolve().parent
for _path in (_THIS_DIR, _THIS_DIR.parent / "streaming"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from aggregate_merchant_totals import build_spark_session, normalize_spark_path  # noqa: E402

KEY = ["topic", "partition", "offset"]


@dataclass(frozen=True)
class Tables:
    results: DataFrame  # schemas/transaction_results.schema.json
    quarantine: DataFrame  # topic, partition, offset, raw_value, reason
    silver: DataFrame  # transaction_time and merchant_city are enough here


def add_common_arguments(parser: argparse.ArgumentParser) -> None:
    base = os.getenv("HDFS_BASE_DIR", "/credit_card").rstrip("/")
    namenode = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000").rstrip("/")

    def location(key: str, name: str) -> str:
        return f"{namenode}/{os.getenv(key, f'{base}/{name}').strip('/')}"

    parser.add_argument("--results-path",
                        default=location("HDFS_TRANSACTION_RESULTS_DIR", "transaction_results"))
    parser.add_argument("--quarantine-path", default=location("HDFS_QUARANTINE_DIR", "quarantine"))
    parser.add_argument("--silver-path", default=location("HDFS_SILVER_DIR", "silver"))
    parser.add_argument("--output-dir", default=location("HDFS_GOLD_DIR", "gold") + "/analytics")
    parser.add_argument("--pos-csv", help="Analyse this local POS CSV instead of the HDFS tables")


def open_session(app_name: str) -> SparkSession:
    spark = build_spark_session(app_name)
    # Source clocks have no timezone. UTC keeps every second and has no DST gaps.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def load_tables(spark: SparkSession, args: argparse.Namespace) -> Tables:
    if args.pos_csv:
        return tables_from_pos_csv(spark, args.pos_csv)
    # Do not cache frames built on these. Nested cached plans can hang in Spark 3.5.4
    # with adaptive execution. Spark lists the files once here, so recomputing is safe.
    # S1-09 publishes quarantine, then results, then Silver. List results first so
    # every failed result already has its quarantine payload.
    results = spark.read.parquet(normalize_spark_path(args.results_path))
    quarantine = spark.read.parquet(normalize_spark_path(args.quarantine_path))
    silver = spark.read.parquet(normalize_spark_path(args.silver_path))
    return Tables(results, quarantine, silver)


def tables_from_pos_csv(spark: SparkSession, path: str) -> Tables:
    from silver_stream import examine

    results, quarantine, silver = [], [], []
    with open(path, encoding="utf-8-sig", newline="") as stream:
        for offset, row in enumerate(csv.DictReader(stream)):
            raw = json.dumps(row).encode()
            outcome, attempt = examine(raw)
            key = ("csv", 0, offset)
            if attempt:
                results.append((*key, *attempt))
            if isinstance(outcome, str):
                quarantine.append((*key, raw, outcome))
            else:
                silver.append((outcome[2], outcome[4]))
    key_ddl = "topic string, partition int, offset long, "
    return Tables(
        spark.createDataFrame(results, key_ddl + "user_id string, card string, "
                              "transaction_date string, transaction_time string, result string"),
        spark.createDataFrame(quarantine, key_ddl + "raw_value binary, reason string"),
        spark.createDataFrame(silver, "transaction_time string, merchant_city string"),
    )


def known_users(results: DataFrame) -> DataFrame:
    """Drop blank User values. They may belong to unrelated people."""
    blank = results.filter(F.col("user_id") == "").count()
    if blank:
        print(f"[analytics] WARNING: skipped {blank} attempts with a blank User", flush=True)
    return results.filter(F.col("user_id") != "")


def publish_csv(spark: SparkSession, output_dir: str, name: str, frame: DataFrame) -> list:
    """Replace one small UTF-8 CSV atomically. An empty result still has a header."""
    rows = frame.collect()
    text = io.StringIO()
    writer = csv.writer(text, lineterminator="\n")
    writer.writerow(frame.columns)
    writer.writerows(rows)

    hadoop = spark._jvm.org.apache.hadoop.fs
    conf = spark._jsc.hadoopConfiguration()
    parent = hadoop.Path(normalize_spark_path(output_dir))
    fs = parent.getFileSystem(conf)
    fs.mkdirs(parent)
    target, stage = hadoop.Path(parent, name), hadoop.Path(parent, f"._{uuid.uuid4().hex}")
    try:
        stream = fs.create(stage, False)
        try:
            stream.write(bytearray(text.getvalue().encode("utf-8")))
        finally:
            stream.close()
        overwrite = spark.sparkContext._gateway.new_array(hadoop.Options.Rename, 1)
        overwrite[0] = hadoop.Options.Rename.OVERWRITE
        hadoop.FileContext.getFileContext(parent.toUri(), conf).rename(stage, target, overwrite)
    finally:
        fs.delete(stage, False)
    print(f"[analytics] wrote {len(rows)} rows to {target.toString()}", flush=True)
    return rows
