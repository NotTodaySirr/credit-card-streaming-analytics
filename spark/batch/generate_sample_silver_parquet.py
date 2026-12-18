"""Helper CLI to materialize `data/sample/sample_silver.csv` as typed Silver Parquet.

Useful for testing `aggregate_merchant_totals.py` in Parquet mode locally or on HDFS
before TV2's Spark Streaming job (`S1-09`) produces live Silver data.

Example (inside odap-spark-master):
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      /opt/spark-apps/batch/generate_sample_silver_parquet.py \
      --csv-path /opt/spark-data/sample/sample_silver.csv \
      --output-path /tmp/sample_silver_parquet
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from contracts import load_contract_schema  # noqa: E402


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Convert sample_silver.csv into typed Silver Parquet matching S1-02."
    )
    parser.add_argument(
        "--csv-path",
        default="/opt/spark-data/sample/sample_silver.csv",
        help="Path to sample_silver.csv",
    )
    parser.add_argument(
        "--output-path",
        default="/tmp/sample_silver_parquet",
        help="Destination Parquet directory (local path or hdfs://... URI)",
    )
    parser.add_argument(
        "--schema-dir",
        default=None,
        help="Optional directory containing silver.schema.json",
    )
    return parser.parse_args(argv)


def _normalize_spark_path(path_str: str) -> str:
    if "://" in path_str:
        return path_str
    return Path(path_str).resolve().as_uri()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    builder = SparkSession.builder.appName("HD10-Generate-Sample-Silver-Parquet")
    if args.output_path.startswith("hdfs://"):
        builder = builder.config(
            "spark.hadoop.fs.defaultFS",
            os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000"),
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        silver_schema, source = load_contract_schema("silver", args.schema_dir)
        print(f"[sample-parquet] Using Silver schema from: {source}")
        df = (
            spark.read.schema(silver_schema)
            .option("header", "true")
            .option("encoding", "UTF-8")
            .option("mode", "FAILFAST")
            .csv(_normalize_spark_path(args.csv_path))
        )
        row_count = df.count()
        df.write.mode("overwrite").parquet(_normalize_spark_path(args.output_path))
        print(f"[sample-parquet] Wrote {row_count} Silver rows to {args.output_path}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
