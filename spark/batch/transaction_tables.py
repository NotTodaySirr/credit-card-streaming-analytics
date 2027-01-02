"""Shared input and output for the S2-05 and S2-07 analytics jobs.

Both jobs read the transaction_results table that S1-09 publishes on HDFS (S2-02). With
--pos-csv they build the same table from a POS CSV using the S1-09 rules, so a full dataset can be
analysed without replaying it through Kafka.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import re
import sys
import uuid
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

_THIS_DIR = Path(__file__).resolve().parent
for _path in (_THIS_DIR, _THIS_DIR.parent / "streaming"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from aggregate_merchant_totals import build_spark_session, normalize_spark_path  # noqa: E402

KEY = ["topic", "partition", "offset"]


def whole_number(env_key: str, low: int, high: int):
    """argparse type for an admin setting. A bad value names the .env key to fix."""
    def parse(text: str) -> int:
        # int() alone would also accept forms such as 1_0.
        if re.fullmatch(r"[0-9]{1,9}", text.strip()) and low <= int(text) <= high:
            return int(text)
        raise argparse.ArgumentTypeError(
            f"expected a whole number from {low} to {high}, got {text!r} (.env key: {env_key})")
    return parse


def add_common_arguments(parser: argparse.ArgumentParser) -> None:
    base = os.getenv("HDFS_BASE_DIR", "/credit_card").rstrip("/")
    namenode = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000").rstrip("/")

    def location(key: str, name: str) -> str:
        return f"{namenode}/{os.getenv(key, f'{base}/{name}').strip('/')}"

    parser.add_argument("--results-path",
                        default=location("HDFS_TRANSACTION_RESULTS_DIR", "transaction_results"))
    parser.add_argument("--silver-path", default=location("HDFS_SILVER_DIR", "silver"),
                        help="Only used to check that the results table is complete")
    parser.add_argument("--output-dir", default=location("HDFS_GOLD_DIR", "gold") + "/analytics")
    parser.add_argument("--pos-csv", help="Analyse this local POS CSV instead of the HDFS tables")


def open_session(app_name: str) -> SparkSession:
    spark = build_spark_session(app_name)
    # Source clocks have no timezone. UTC keeps every second and has no DST gaps.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def contract(name: str) -> StructType:
    from silver_stream import SCHEMAS

    return StructType.fromJson(json.loads((SCHEMAS / name).read_text(encoding="utf-8")))


def load_results(spark: SparkSession, args: argparse.Namespace) -> DataFrame:
    """Every valid transaction before filtering, as in transaction_results.schema.json."""
    if args.pos_csv:
        return results_from_pos_csv(spark, args.pos_csv)
    # Do not cache frames built on these. Nested cached plans can hang in Spark 3.5.4
    # with adaptive execution. Spark lists the files once here, so recomputing is safe.
    # The explicit schema reads columns that an older file lacks as null.
    results = (spark.read.schema(contract("transaction_results.schema.json"))
               .parquet(normalize_spark_path(args.results_path)))
    silver = (spark.read.schema(contract("silver.schema.json"))
              .parquet(normalize_spark_path(args.silver_path))).count()
    success = results.filter(F.col("result") == "SUCCESS").count()
    if silver != success:
        print(f"[analytics] WARNING: Silver has {silver} rows but transaction_results has "
              f"{success} successes. S1-09 may be publishing a batch, or its checkpoint "
              "predates transaction_results and those batches are missing here.", flush=True)
    return results


def results_from_pos_csv(spark: SparkSession, path: str) -> DataFrame:
    from silver_stream import examine

    rows = []
    with open(path, encoding="utf-8-sig", newline="") as stream:
        for offset, row in enumerate(csv.DictReader(stream)):
            attempt = examine(json.dumps(row).encode())[1]
            if attempt:
                rows.append(("csv", 0, offset, *attempt))
    return spark.createDataFrame(rows, contract("transaction_results.schema.json"))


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
