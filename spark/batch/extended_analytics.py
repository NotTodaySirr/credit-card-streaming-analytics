"""S1-20: Optional extended analytics (*) — Q1 (hourly peaks/anomalies), Q3 (merchant ranking), Q4 (fraud rate).

Outputs are written as separate single UTF-8 CSV files under `${HDFS_GOLD_DIR}/analytics/`
so they never modify or conflict with the core Gold CSV (`${HDFS_GOLD_DIR}/merchant_totals.csv`):
  - `hourly_transactions.csv`   (Q1: hourly count, VND sum, share, z-score, peak/anomaly flags)
  - `merchant_ranking.csv`      (Q3: dense ranks by VND amount and transaction count)
  - `fraud_rate_by_city.csv`    (Q4: fraud rate per Merchant City using pre-filter denominator)
  - `fraud_rate_by_merchant.csv`(Q4: fraud rate per Merchant Name using pre-filter denominator)

Example (inside odap-spark-master against sample CSVs):
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master local[*] \
      /opt/spark-apps/batch/extended_analytics.py \
      --silver-path /opt/spark-data/sample/sample_silver.csv \
      --silver-format csv \
      --quarantine-path /opt/spark-data/sample/sample_quarantine_expected.csv \
      --quarantine-format csv \
      --output-dir /tmp/s1_20_analytics

Example (inside odap-spark-master against live HDFS):
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      /opt/spark-apps/batch/extended_analytics.py \
      --min-tx-threshold 20
"""

from __future__ import annotations

import argparse
import os
import sys
import uuid
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import BinaryType, DecimalType

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from aggregate_merchant_totals import (  # noqa: E402
    build_spark_session,
    normalize_spark_path,
    read_silver,
)

TIME_REGEX = r"^\d{2}:\d{2}:\d{2}$"

HOURLY_COLUMNS = (
    "hour_of_day",
    "transaction_count",
    "total_amount_vnd",
    "avg_amount_vnd",
    "share_of_tx_pct",
    "z_score_count",
    "is_peak_hour",
    "is_abnormal_hour",
)

RANKING_COLUMNS = (
    "rank_by_amount",
    "rank_by_count",
    "merchant_name",
    "total_amount_vnd",
    "transaction_count",
    "avg_amount_vnd",
    "share_of_amount_pct",
    "share_of_count_pct",
)

FRAUD_CITY_COLUMNS = (
    "merchant_city",
    "fraud_count",
    "pos_error_count",
    "valid_count",
    "total_pre_filter_tx",
    "fraud_rate_pct",
    "meets_min_tx_threshold",
)

FRAUD_MERCHANT_COLUMNS = (
    "merchant_name",
    "fraud_count",
    "pos_error_count",
    "valid_count",
    "total_pre_filter_tx",
    "fraud_rate_pct",
    "meets_min_tx_threshold",
)


def write_single_csv(
    spark: SparkSession, df: DataFrame, output_path: str, columns: tuple[str, ...]
) -> None:
    """Atomically write a DataFrame as a single UTF-8 CSV file with header."""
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
            df.select(*columns)
            .coalesce(1)
            .write.mode("overwrite")
            .option("header", "true")
            .option("encoding", "UTF-8")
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
                    f"Expected 1 CSV part file in {staging}, found {len(part_files)}"
                )
            if not fs.rename(part_files[0], target):
                raise RuntimeError(f"Failed to move {part_files[0]} -> {target}")
        else:
            out_stream = fs.create(target, True)
            try:
                out_stream.write((",".join(columns) + "\n").encode("utf-8"))
            finally:
                out_stream.close()

        try:
            perm = jvm.org.apache.hadoop.fs.permission.FsPermission("666")
            fs.setPermission(target, perm)
        except Exception:
            pass
    finally:
        if fs.exists(staging):
            fs.delete(staging, True)


def compute_hourly_transactions(
    spark: SparkSession, silver_df: DataFrame, anomaly_z_threshold: float = 2.0
) -> DataFrame:
    """Q1: Hourly distribution across all 24 hours (0..23) with peak and z-score anomaly flags."""
    parsed = silver_df.withColumn(
        "_time_ok",
        F.col("transaction_time").isNotNull() & F.col("transaction_time").rlike(TIME_REGEX),
    ).withColumn(
        "hour_of_day",
        F.when(F.col("_time_ok"), F.substring(F.col("transaction_time"), 1, 2).cast("int")),
    )

    bad_times = parsed.filter(
        F.col("hour_of_day").isNull()
        | (F.col("hour_of_day") < 0)
        | (F.col("hour_of_day") > 23)
    ).count()
    if bad_times > 0:
        raise ValueError(
            f"Invalid transaction_time values found in Silver before Q1: bad_times={bad_times}"
        )

    agg_df = parsed.groupBy("hour_of_day").agg(
        F.count(F.lit(1)).cast("long").alias("transaction_count"),
        F.sum(F.col("amount_vnd")).cast(DecimalType(38, 0)).alias("total_amount_vnd"),
    )

    hour_spine = spark.range(0, 24).select(F.col("id").cast("int").alias("hour_of_day"))
    joined = (
        hour_spine.join(agg_df, on="hour_of_day", how="left")
        .withColumn("transaction_count", F.coalesce(F.col("transaction_count"), F.lit(0)).cast("long"))
        .withColumn(
            "total_amount_vnd",
            F.coalesce(F.col("total_amount_vnd"), F.lit(0).cast(DecimalType(38, 0))),
        )
        .withColumn(
            "avg_amount_vnd",
            F.when(
                F.col("transaction_count") > 0,
                F.round(
                    F.col("total_amount_vnd") / F.col("transaction_count"), 2
                ).cast(DecimalType(38, 2)),
            ).otherwise(F.lit(0).cast(DecimalType(38, 2))),
        )
    )

    global_w = Window.partitionBy()
    with_stats = (
        joined.withColumn("_total_tx", F.sum("transaction_count").over(global_w))
        .withColumn("_mean_cnt", F.avg(F.col("transaction_count").cast("double")).over(global_w))
        .withColumn("_std_cnt", F.stddev_pop(F.col("transaction_count").cast("double")).over(global_w))
        .withColumn("_max_cnt", F.max("transaction_count").over(global_w))
        .withColumn(
            "share_of_tx_pct",
            F.when(
                F.col("_total_tx") > 0,
                F.round(F.col("transaction_count") * F.lit(100.0) / F.col("_total_tx"), 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "z_score_count",
            F.when(
                F.col("_std_cnt").isNotNull() & (F.col("_std_cnt") > 0),
                F.round((F.col("transaction_count") - F.col("_mean_cnt")) / F.col("_std_cnt"), 4),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "is_peak_hour",
            (F.col("transaction_count") == F.col("_max_cnt")) & (F.col("_max_cnt") > 0),
        )
        .withColumn(
            "is_abnormal_hour",
            (F.abs(F.col("z_score_count")) >= F.lit(float(anomaly_z_threshold)))
            & (F.col("_max_cnt") > 0),
        )
    )

    return with_stats.orderBy(F.col("hour_of_day").asc()).select(*HOURLY_COLUMNS)


def compute_merchant_ranking(silver_df: DataFrame) -> DataFrame:
    """Q3: Rank merchants by total VND value and successful transaction count."""
    agg_df = (
        silver_df.groupBy("merchant_name")
        .agg(
            F.sum(F.col("amount_vnd")).cast(DecimalType(38, 0)).alias("total_amount_vnd"),
            F.count(F.lit(1)).cast("long").alias("transaction_count"),
        )
        .withColumn(
            "avg_amount_vnd",
            F.round(F.col("total_amount_vnd") / F.col("transaction_count"), 2).cast(
                DecimalType(38, 2)
            ),
        )
    )

    global_w = Window.partitionBy()
    amt_rank_w = Window.orderBy(F.col("total_amount_vnd").desc())
    cnt_rank_w = Window.orderBy(F.col("transaction_count").desc())

    ranked = (
        agg_df.withColumn("_grand_amt", F.sum("total_amount_vnd").over(global_w))
        .withColumn("_grand_cnt", F.sum("transaction_count").over(global_w))
        .withColumn("rank_by_amount", F.dense_rank().over(amt_rank_w))
        .withColumn("rank_by_count", F.dense_rank().over(cnt_rank_w))
        .withColumn(
            "share_of_amount_pct",
            F.when(
                F.col("_grand_amt") != 0,
                F.round(
                    F.col("total_amount_vnd").cast("double")
                    * F.lit(100.0)
                    / F.col("_grand_amt").cast("double"),
                    2,
                ),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "share_of_count_pct",
            F.when(
                F.col("_grand_cnt") > 0,
                F.round(F.col("transaction_count") * F.lit(100.0) / F.col("_grand_cnt"), 2),
            ).otherwise(F.lit(0.0)),
        )
    )

    return ranked.orderBy(
        F.col("rank_by_amount").asc(),
        F.col("rank_by_count").asc(),
        F.col("merchant_name").asc(),
    ).select(*RANKING_COLUMNS)


def _pick_first_column(df: DataFrame, candidates: tuple[str, ...]) -> str | None:
    lower_map = {c.lower(): c for c in df.columns}
    for cand in candidates:
        if cand in df.columns:
            return cand
        if cand.lower() in lower_map:
            return lower_map[cand.lower()]
    return None


def read_quarantine(
    spark: SparkSession, quarantine_path: str, quarantine_format: str = "parquet"
) -> DataFrame:
    """Read Quarantine dataset (Parquet, CSV, or JSON) for Q4 pre-filter fraud analysis."""
    resolved = normalize_spark_path(quarantine_path)
    fmt = quarantine_format.strip().lower()
    if fmt == "parquet":
        return spark.read.parquet(resolved)
    if fmt == "csv":
        return (
            spark.read.option("header", "true")
            .option("encoding", "UTF-8")
            .option("quote", '"')
            .option("escape", '"')
            .csv(resolved)
        )
    if fmt == "json":
        return spark.read.json(resolved)
    raise ValueError(
        f"Unsupported quarantine_format '{quarantine_format}'. Use 'parquet', 'csv', or 'json'."
    )


def normalize_quarantine_for_fraud_rate(quarantine_df: DataFrame) -> tuple[DataFrame, int]:
    """Normalize Quarantine records to (merchant_name, merchant_city, record_status).

    Matches TV2's S1-09 Quarantine schema (`topic`, `partition`, `offset`, `raw_value: binary`,
    `reason: string`) as well as CSV / string JSON fixtures (`merchant_name`/`merchant_city`
    or `raw_payload`). Filters to business-valid pre-filter reasons (`FRAUD`, `POS_ERROR`)
    *before* decoding `raw_value` bytes so invalid UTF-8 in `MALFORMED_JSON` rows never fails
    decoding under ANSI mode.
    """
    reason_col = _pick_first_column(
        quarantine_df,
        ("reason", "quarantine_reason", "reason_code", "expected_reason", "error_reason", "status"),
    )
    if reason_col is None:
        raise ValueError(
            f"Quarantine dataset is missing a reason column. Found columns: {quarantine_df.columns}"
        )

    payload_col = _pick_first_column(
        quarantine_df, ("raw_value", "raw_payload", "payload", "kafka_value", "value")
    )
    merchant_col = _pick_first_column(quarantine_df, ("merchant_name", "Merchant Name"))
    city_col = _pick_first_column(quarantine_df, ("merchant_city", "Merchant City"))

    total_rows = quarantine_df.count()
    business_q = quarantine_df.withColumn(
        "record_status",
        F.upper(F.trim(F.col(f"`{reason_col}`").cast("string"))),
    ).filter(F.col("record_status").isin("FRAUD", "POS_ERROR"))

    payload_map = None
    if payload_col and (not merchant_col or not city_col):
        is_binary = isinstance(quarantine_df.schema[payload_col].dataType, BinaryType)
        payload_text = (
            F.decode(F.col(f"`{payload_col}`"), "UTF-8")
            if is_binary
            else F.col(f"`{payload_col}`").cast("string")
        )
        payload_map = F.from_json(payload_text, "map<string, string>")

    merchant_expr = (
        F.col(f"`{merchant_col}`").cast("string")
        if merchant_col
        else (
            F.coalesce(
                payload_map.getItem("Merchant Name"),
                payload_map.getItem("merchant_name"),
            )
            if payload_map is not None
            else F.lit(None).cast("string")
        )
    )
    city_expr = (
        F.col(f"`{city_col}`").cast("string")
        if city_col
        else (
            F.coalesce(
                payload_map.getItem("Merchant City"),
                payload_map.getItem("merchant_city"),
            )
            if payload_map is not None
            else F.lit(None).cast("string")
        )
    )

    valid_business_q = (
        business_q.select(
            F.trim(merchant_expr).alias("merchant_name"),
            F.trim(city_expr).alias("merchant_city"),
            F.col("record_status"),
        )
        .filter(
            F.col("merchant_name").isNotNull()
            & (F.col("merchant_name") != "")
            & F.col("merchant_city").isNotNull()
            & (F.col("merchant_city") != "")
        )
    )
    excluded_count = total_rows - valid_business_q.count()
    return valid_business_q, int(excluded_count)


def compute_fraud_rates(
    silver_df: DataFrame, quarantine_df: DataFrame, min_tx_threshold: int = 1
) -> tuple[DataFrame, DataFrame, int]:
    """Q4: Compute fraud rates by Merchant City and Merchant Name using pre-filter denominators.

    Denominator: `total_pre_filter_tx = valid_count (Silver) + fraud_count + pos_error_count`.
    Rows with `INVALID_RECORD` or `MALFORMED_JSON` are excluded because they fail structural
    or business-key validation, and their count is returned for audit logging.
    """
    silver_labeled = silver_df.select(
        F.col("merchant_name"),
        F.col("merchant_city"),
        F.lit("VALID").alias("record_status"),
    )
    quarantine_labeled, excluded_malformed = normalize_quarantine_for_fraud_rate(quarantine_df)
    combined = silver_labeled.unionByName(quarantine_labeled)

    def _agg_by(group_col: str, out_cols: tuple[str, ...]) -> DataFrame:
        return (
            combined.groupBy(group_col)
            .agg(
                F.sum(F.when(F.col("record_status") == "FRAUD", 1).otherwise(0))
                .cast("long")
                .alias("fraud_count"),
                F.sum(F.when(F.col("record_status") == "POS_ERROR", 1).otherwise(0))
                .cast("long")
                .alias("pos_error_count"),
                F.sum(F.when(F.col("record_status") == "VALID", 1).otherwise(0))
                .cast("long")
                .alias("valid_count"),
                F.count(F.lit(1)).cast("long").alias("total_pre_filter_tx"),
            )
            .withColumn(
                "fraud_rate_pct",
                F.when(
                    F.col("total_pre_filter_tx") > 0,
                    F.round(
                        F.col("fraud_count") * F.lit(100.0) / F.col("total_pre_filter_tx"), 2
                    ),
                ).otherwise(F.lit(0.0)),
            )
            .withColumn(
                "meets_min_tx_threshold",
                F.col("total_pre_filter_tx") >= F.lit(int(min_tx_threshold)),
            )
            .orderBy(
                F.col("meets_min_tx_threshold").desc(),
                F.col("fraud_rate_pct").desc(),
                F.col("fraud_count").desc(),
                F.col(group_col).asc(),
            )
            .select(*out_cols)
        )

    by_city = _agg_by("merchant_city", FRAUD_CITY_COLUMNS)
    by_merchant = _agg_by("merchant_name", FRAUD_MERCHANT_COLUMNS)
    return by_city, by_merchant, excluded_malformed


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000").rstrip("/")
    default_silver = f"{namenode_url}{os.getenv('HDFS_SILVER_DIR', '/credit_card/silver')}"
    default_quarantine = (
        f"{namenode_url}{os.getenv('HDFS_QUARANTINE_DIR', '/credit_card/quarantine')}"
    )
    default_out = (
        f"{namenode_url}{os.getenv('HDFS_GOLD_DIR', '/credit_card/gold').rstrip('/')}/analytics"
    )

    parser = argparse.ArgumentParser(
        description="S1-20 extended analytics: Q1 (hourly), Q3 (merchant ranking), Q4 (fraud rate)."
    )
    parser.add_argument("--silver-path", default=default_silver)
    parser.add_argument("--silver-format", choices=("parquet", "csv"), default="parquet")
    parser.add_argument(
        "--quarantine-path",
        default=default_quarantine,
        help="Quarantine path for Q4. Pass empty string '' to skip Q4.",
    )
    parser.add_argument(
        "--quarantine-format", choices=("parquet", "csv", "json"), default="parquet"
    )
    parser.add_argument(
        "--skip-q4",
        action="store_true",
        help="Run only Q1 and Q3 from Silver (useful before S1-09 Quarantine is available).",
    )
    parser.add_argument("--output-dir", default=default_out)
    parser.add_argument("--schema-dir", default=None)
    parser.add_argument(
        "--anomaly-z-threshold",
        type=float,
        default=2.0,
        help="Absolute z-score threshold for Q1 abnormal hour flag (default: 2.0).",
    )
    parser.add_argument(
        "--min-tx-threshold",
        type=int,
        default=1,
        help="Minimum pre-filter transaction count for Q4 reliability flag (default: 1; use 20 on full data).",
    )
    return parser.parse_args(argv)


def run_analytics(args: argparse.Namespace) -> None:
    uses_hdfs = any(
        p.startswith("hdfs://")
        for p in (args.silver_path, args.output_dir, args.quarantine_path or "")
    )
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000") if uses_hdfs else None
    spark = build_spark_session("HD10-S1-20-Extended-Analytics", namenode_url=namenode_url)

    try:
        out_base = args.output_dir.rstrip("/")
        silver_df = read_silver(
            spark,
            silver_path=args.silver_path,
            input_format=args.silver_format,
            schema_dir=args.schema_dir,
        ).cache()

        # Q1: Hourly distribution & abnormal hours
        hourly_df = compute_hourly_transactions(
            spark, silver_df, anomaly_z_threshold=args.anomaly_z_threshold
        )
        hourly_path = f"{out_base}/hourly_transactions.csv"
        write_single_csv(spark, hourly_df, hourly_path, HOURLY_COLUMNS)
        print(
            f"[S1-20][Q1] Exported 24-hour distribution (z_threshold={args.anomaly_z_threshold}) -> {hourly_path}"
        )

        # Q3: Merchant ranking
        ranking_df = compute_merchant_ranking(silver_df)
        ranking_path = f"{out_base}/merchant_ranking.csv"
        write_single_csv(spark, ranking_df, ranking_path, RANKING_COLUMNS)
        print(
            f"[S1-20][Q3] Exported merchant ranking ({ranking_df.count():,} merchants) -> {ranking_path}"
        )

        # Q4: Fraud rate by city and merchant (pre-filter denominator)
        if not args.skip_q4 and args.quarantine_path:
            quarantine_df = read_quarantine(
                spark, args.quarantine_path, quarantine_format=args.quarantine_format
            )
            city_df, merchant_df, excluded_malformed = compute_fraud_rates(
                silver_df, quarantine_df, min_tx_threshold=args.min_tx_threshold
            )
            city_path = f"{out_base}/fraud_rate_by_city.csv"
            merchant_path = f"{out_base}/fraud_rate_by_merchant.csv"
            write_single_csv(spark, city_df, city_path, FRAUD_CITY_COLUMNS)
            write_single_csv(spark, merchant_df, merchant_path, FRAUD_MERCHANT_COLUMNS)
            print(
                f"[S1-20][Q4] Exported fraud rates (min_tx_threshold={args.min_tx_threshold}, "
                f"excluded_invalid_or_malformed={excluded_malformed}) -> {city_path}, {merchant_path}"
            )
        else:
            print("[S1-20][Q4] Skipped (requested via --skip-q4 or empty --quarantine-path).")

        print("[S1-20] DONE: Extended analytics exported cleanly.")
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    run_analytics(parse_args(argv))
    return 0


if __name__ == "__main__":
    sys.exit(main())
