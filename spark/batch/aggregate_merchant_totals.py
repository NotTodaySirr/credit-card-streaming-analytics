"""S1-10 / S1-12: PySpark Batch job computing merchant SUM(VND) and COUNT by day, month, year.

Reads valid Silver transactions (Parquet by default, or CSV for sample testing),
aggregates per `(period_grain, period_start, merchant_name)` across `day`, `month`,
and `year` based on original `transaction_date` (`dd/MM/yyyy`), reconciles totals
against Silver, and writes an idempotent single UTF-8 CSV file with header.

Example (inside odap-spark-master against sample CSV):
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      /opt/spark-apps/batch/aggregate_merchant_totals.py \
      --silver-path /opt/spark-data/sample/sample_silver.csv \
      --input-format csv \
      --gold-path /tmp/merchant_totals.csv \
      --expected-gold-csv /opt/spark-data/sample/sample_gold_merchant_totals.csv

Example (inside odap-spark-master against HDFS):
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      /opt/spark-apps/batch/aggregate_merchant_totals.py
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
import uuid
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

# Allow running both via `spark-submit /opt/spark-apps/batch/aggregate_merchant_totals.py`
# and via package import `from spark.batch import aggregate_merchant_totals`.
_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from contracts import GOLD_COLUMNS, SILVER_COLUMNS, load_contract_schema  # noqa: E402

DATE_REGEX = r"^\d{2}/\d{2}/\d{4}$"
GRAINS = ("day", "month", "year")


@dataclass(frozen=True)
class ReconciliationReport:
    silver_count: int
    silver_sum_vnd: Decimal
    grain_rows: dict[str, int]
    grain_counts: dict[str, int]
    grain_sums_vnd: dict[str, Decimal]


def normalize_spark_path(path_str: str) -> str:
    """Keep URI paths (hdfs://, file://, etc.) intact; qualify local paths as file:// URIs."""
    if "://" in path_str:
        return path_str
    return Path(path_str).resolve().as_uri()


def build_spark_session(app_name: str, namenode_url: str | None = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.ansi.enabled", "true")
    )
    if namenode_url:
        builder = builder.config("spark.hadoop.fs.defaultFS", namenode_url)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_silver(
    spark: SparkSession,
    silver_path: str,
    input_format: str = "parquet",
    schema_dir: str | None = None,
) -> DataFrame:
    """Read Silver input and enforce required columns & types per S1-02."""
    silver_schema, schema_source = load_contract_schema("silver", schema_dir)
    print(f"[batch] Silver schema loaded from: {schema_source}")

    resolved_path = normalize_spark_path(silver_path)
    fmt = input_format.strip().lower()
    if fmt == "parquet":
        df = spark.read.parquet(resolved_path)
    elif fmt == "csv":
        df = (
            spark.read.schema(silver_schema)
            .option("header", "true")
            .option("encoding", "UTF-8")
            .option("mode", "FAILFAST")
            .csv(resolved_path)
        )
    else:
        raise ValueError(f"Unsupported input_format '{input_format}'. Use 'parquet' or 'csv'.")

    missing = [col for col in SILVER_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(
            f"Silver dataset at '{silver_path}' is missing required columns: {missing}"
        )

    return df.select(
        F.col("card").cast("string").alias("card"),
        F.col("transaction_date").cast("string").alias("transaction_date"),
        F.col("transaction_time").cast("string").alias("transaction_time"),
        F.col("merchant_name").cast("string").alias("merchant_name"),
        F.col("merchant_city").cast("string").alias("merchant_city"),
        F.col("amount_vnd").cast(DecimalType(28, 0)).alias("amount_vnd"),
    )


def validate_silver_records(silver_df: DataFrame) -> DataFrame:
    """Validate Silver fields and attach parsed `tx_date` (`dd/MM/yyyy`)."""
    checked = silver_df.withColumn(
        "_tx_date_format_ok",
        F.col("transaction_date").isNotNull()
        & F.col("transaction_date").rlike(DATE_REGEX),
    ).withColumn(
        "_tx_date",
        F.when(
            F.col("_tx_date_format_ok"),
            F.try_to_timestamp(F.col("transaction_date"), F.lit("dd/MM/yyyy")).cast("date"),
        ),
    )

    stats = checked.agg(
        F.sum(F.when(F.col("_tx_date").isNull(), 1).otherwise(0)).alias("bad_dates"),
        F.sum(
            F.when(
                F.col("merchant_name").isNull() | (F.trim(F.col("merchant_name")) == ""),
                1,
            ).otherwise(0)
        ).alias("bad_merchants"),
        F.sum(F.when(F.col("amount_vnd").isNull(), 1).otherwise(0)).alias("bad_amounts"),
    ).first()

    bad_dates = int(stats["bad_dates"] or 0)
    bad_merchants = int(stats["bad_merchants"] or 0)
    bad_amounts = int(stats["bad_amounts"] or 0)

    if bad_dates or bad_merchants or bad_amounts:
        raise ValueError(
            "Invalid Silver records detected before Gold aggregation: "
            f"bad_dates={bad_dates}, bad_merchants={bad_merchants}, bad_amounts={bad_amounts}"
        )

    return checked.drop("_tx_date_format_ok")


def compute_merchant_totals(silver_df: DataFrame) -> DataFrame:
    """Compute SUM(amount_vnd) and COUNT(*) per merchant across day, month, year."""
    prepared = validate_silver_records(silver_df)

    day_df = (
        prepared.groupBy(
            F.lit("day").alias("period_grain"),
            F.col("_tx_date").alias("period_start"),
            F.col("merchant_name"),
        )
        .agg(
            F.sum(F.col("amount_vnd")).cast(DecimalType(38, 0)).alias("total_amount_vnd"),
            F.count(F.lit(1)).cast("long").alias("transaction_count"),
        )
    )

    month_df = (
        prepared.groupBy(
            F.lit("month").alias("period_grain"),
            F.trunc(F.col("_tx_date"), "month").alias("period_start"),
            F.col("merchant_name"),
        )
        .agg(
            F.sum(F.col("amount_vnd")).cast(DecimalType(38, 0)).alias("total_amount_vnd"),
            F.count(F.lit(1)).cast("long").alias("transaction_count"),
        )
    )

    year_df = (
        prepared.groupBy(
            F.lit("year").alias("period_grain"),
            F.trunc(F.col("_tx_date"), "year").alias("period_start"),
            F.col("merchant_name"),
        )
        .agg(
            F.sum(F.col("amount_vnd")).cast(DecimalType(38, 0)).alias("total_amount_vnd"),
            F.count(F.lit(1)).cast("long").alias("transaction_count"),
        )
    )

    unioned = day_df.unionByName(month_df).unionByName(year_df)

    # Guard against silent decimal overflow if ANSI mode is ever overridden externally
    overflow_rows = unioned.filter(F.col("total_amount_vnd").isNull()).count()
    if overflow_rows > 0:
        raise OverflowError(
            f"Decimal(38,0) overflow detected in {overflow_rows} Gold aggregated row(s)."
        )

    grain_rank = (
        F.when(F.col("period_grain") == "day", F.lit(0))
        .when(F.col("period_grain") == "month", F.lit(1))
        .when(F.col("period_grain") == "year", F.lit(2))
        .otherwise(F.lit(9))
    )

    return (
        unioned.withColumn("_grain_rank", grain_rank)
        .orderBy(F.col("_grain_rank"), F.col("period_start"), F.col("merchant_name"))
        .select(*GOLD_COLUMNS)
    )


def reconcile_gold(silver_df: DataFrame, gold_df: DataFrame) -> ReconciliationReport:
    """Verify every Gold grain sums to identical COUNT and SUM(amount_vnd) as Silver."""
    silver_stats = silver_df.agg(
        F.count(F.lit(1)).alias("cnt"),
        F.coalesce(F.sum(F.col("amount_vnd")), F.lit(0).cast(DecimalType(38, 0))).alias("total"),
    ).first()
    silver_count = int(silver_stats["cnt"] or 0)
    silver_sum = Decimal(silver_stats["total"])

    grain_stats_rows = (
        gold_df.groupBy("period_grain")
        .agg(
            F.count(F.lit(1)).alias("row_cnt"),
            F.coalesce(F.sum("transaction_count"), F.lit(0)).alias("tx_cnt"),
            F.coalesce(
                F.sum("total_amount_vnd"), F.lit(0).cast(DecimalType(38, 0))
            ).alias("total_vnd"),
        )
        .collect()
    )
    by_grain = {row["period_grain"]: row for row in grain_stats_rows}

    grain_rows: dict[str, int] = {}
    grain_counts: dict[str, int] = {}
    grain_sums: dict[str, Decimal] = {}

    for grain in GRAINS:
        row = by_grain.get(grain)
        g_rows = int(row["row_cnt"]) if row else 0
        g_cnt = int(row["tx_cnt"]) if row else 0
        g_sum = Decimal(row["total_vnd"]) if row else Decimal(0)

        grain_rows[grain] = g_rows
        grain_counts[grain] = g_cnt
        grain_sums[grain] = g_sum

        if g_cnt != silver_count or g_sum != silver_sum:
            raise AssertionError(
                f"Reconciliation mismatch for grain='{grain}': "
                f"gold(count={g_cnt}, sum={g_sum}) != silver(count={silver_count}, sum={silver_sum})"
            )

    return ReconciliationReport(
        silver_count=silver_count,
        silver_sum_vnd=silver_sum,
        grain_rows=grain_rows,
        grain_counts=grain_counts,
        grain_sums_vnd=grain_sums,
    )


def write_single_gold_csv(
    spark: SparkSession, gold_df: DataFrame, output_path: str
) -> None:
    """Atomically write Gold DataFrame as a single UTF-8 CSV file with header.

    Supports both HDFS URIs (`hdfs://namenode:9000/credit_card/gold/merchant_totals.csv`)
    and local filesystem paths. Re-running produces the exact same single CSV file.
    """
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()

    target = jvm.org.apache.hadoop.fs.Path(normalize_spark_path(output_path))
    fs = target.getFileSystem(hadoop_conf)
    parent = target.getParent()
    if parent is not None and not fs.exists(parent):
        fs.mkdirs(parent)

    staging_name = f"._tmp_{target.getName()}_{uuid.uuid4().hex}"
    staging = (
        jvm.org.apache.hadoop.fs.Path(parent, staging_name)
        if parent is not None
        else jvm.org.apache.hadoop.fs.Path(staging_name)
    )

    try:
        (
            gold_df.coalesce(1)
            .write.mode("overwrite")
            .option("header", "true")
            .option("encoding", "UTF-8")
            .option("dateFormat", "yyyy-MM-dd")
            .option("emptyValue", "")
            .csv(staging.toString())
        )

        part_files = [
            status.getPath()
            for status in fs.listStatus(staging)
            if status.isFile()
            and status.getPath().getName().startswith("part-")
            and status.getPath().getName().endswith(".csv")
        ]

        if fs.exists(target):
            fs.delete(target, True)

        if part_files:
            if len(part_files) != 1:
                raise RuntimeError(
                    f"Expected exactly 1 CSV part file in {staging}, found {len(part_files)}"
                )
            if not fs.rename(part_files[0], target):
                raise RuntimeError(f"Failed to move {part_files[0]} -> {target}")
        else:
            # Empty Silver input edge case: write header-only UTF-8 CSV file
            out_stream = fs.create(target, True)
            try:
                header_bytes = (",".join(GOLD_COLUMNS) + "\n").encode("utf-8")
                out_stream.write(header_bytes)
            finally:
                out_stream.close()

        # Make Gold CSV readable by WebHDFS / Power BI clients
        try:
            perm = jvm.org.apache.hadoop.fs.permission.FsPermission("666")
            fs.setPermission(target, perm)
        except Exception:
            pass
    finally:
        if fs.exists(staging):
            fs.delete(staging, True)


def verify_against_expected_csv(
    spark: SparkSession, actual_gold_path: str, expected_csv_path: str
) -> None:
    """Read back the written Gold CSV and verify exact row-for-row match."""
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    target = jvm.org.apache.hadoop.fs.Path(normalize_spark_path(actual_gold_path))
    fs = target.getFileSystem(hadoop_conf)

    in_stream = fs.open(target)
    try:
        raw_bytes = bytes(in_stream.readAllBytes())
    finally:
        in_stream.close()

    actual_text = raw_bytes.decode("utf-8")
    actual_rows = list(csv.reader(actual_text.splitlines()))
    expected_text = Path(expected_csv_path).read_text(encoding="utf-8")
    expected_rows = list(csv.reader(expected_text.splitlines()))

    if actual_rows != expected_rows:
        raise AssertionError(
            "Written Gold CSV does not match expected CSV.\n"
            f"  Actual rows:   {len(actual_rows)}\n"
            f"  Expected rows: {len(expected_rows)}\n"
            f"  First actual:   {actual_rows[:5]}\n"
            f"  First expected: {expected_rows[:5]}"
        )
    print(
        f"[batch] Verified written Gold CSV ({len(actual_rows) - 1} data rows) "
        f"matches expected CSV: {expected_csv_path}"
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000").rstrip("/")
    default_silver = f"{namenode_url}{os.getenv('HDFS_SILVER_DIR', '/credit_card/silver')}"
    default_gold = (
        f"{namenode_url}{os.getenv('HDFS_GOLD_DIR', '/credit_card/gold').rstrip('/')}"
        "/merchant_totals.csv"
    )

    parser = argparse.ArgumentParser(
        description="Aggregate Silver transactions into Gold merchant SUM/COUNT CSV (day/month/year)."
    )
    parser.add_argument(
        "--silver-path",
        default=default_silver,
        help=f"Input Silver path (default: {default_silver})",
    )
    parser.add_argument(
        "--gold-path",
        default=default_gold,
        help=f"Output single Gold CSV path (default: {default_gold})",
    )
    parser.add_argument(
        "--input-format",
        choices=("parquet", "csv"),
        default="parquet",
        help="Input Silver format: 'parquet' (default, HDFS Silver) or 'csv' (sample test).",
    )
    parser.add_argument(
        "--schema-dir",
        default=None,
        help="Optional directory containing silver.schema.json and gold.schema.json.",
    )
    parser.add_argument(
        "--expected-gold-csv",
        default=None,
        help="Optional local path to expected Gold CSV for strict row-by-row assertion.",
    )
    return parser.parse_args(argv)


def run_job(args: argparse.Namespace) -> ReconciliationReport:
    uses_hdfs = args.silver_path.startswith("hdfs://") or args.gold_path.startswith("hdfs://")
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000") if uses_hdfs else None

    spark = build_spark_session("HD10-Gold-Merchant-Totals-Batch", namenode_url=namenode_url)
    try:
        print(f"[batch] Reading Silver ({args.input_format}) from: {args.silver_path}")
        silver_df = read_silver(
            spark,
            silver_path=args.silver_path,
            input_format=args.input_format,
            schema_dir=args.schema_dir,
        ).cache()

        gold_df = compute_merchant_totals(silver_df).cache()
        report = reconcile_gold(silver_df, gold_df)

        print(
            f"[batch] Reconciliation OK | silver_count={report.silver_count:,} "
            f"| silver_sum_vnd={report.silver_sum_vnd:,.0f} "
            f"| gold_rows(day={report.grain_rows['day']:,}, "
            f"month={report.grain_rows['month']:,}, year={report.grain_rows['year']:,})"
        )

        print(f"[batch] Writing single UTF-8 Gold CSV to: {args.gold_path}")
        write_single_gold_csv(spark, gold_df, args.gold_path)

        if args.expected_gold_csv:
            verify_against_expected_csv(spark, args.gold_path, args.expected_gold_csv)

        print("[batch] DONE: Gold merchant totals exported successfully.")
        return report
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    run_job(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
