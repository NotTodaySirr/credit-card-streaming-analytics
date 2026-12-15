"""S1-10: Automated PySpark verification tests for Gold merchant totals batch job.

Run inside the spark-master container:
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      /opt/tests/test_spark_batch_s1_10.py

Include `--with-hdfs` when `odap-namenode` and `odap-datanode` are running to also
verify HDFS Parquet -> single Gold CSV export + idempotency + cleanup:
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      /opt/tests/test_spark_batch_s1_10.py --with-hdfs
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession

# Support both Docker mounts (/opt/spark-apps/batch) and local repo layout
for candidate in (
    Path("/opt/spark-apps/batch"),
    Path(__file__).resolve().parent.parent / "spark" / "batch",
):
    if candidate.is_dir() and str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))

import aggregate_merchant_totals as batch  # noqa: E402
from contracts import GOLD_COLUMNS, load_contract_schema  # noqa: E402


def _resolve_sample_dir() -> Path:
    for candidate in (
        Path("/opt/spark-data/sample"),
        Path(__file__).resolve().parent.parent / "data" / "sample",
    ):
        if (candidate / "sample_silver.csv").is_file():
            return candidate
    raise FileNotFoundError("Could not locate data/sample/sample_silver.csv")


def _temp_base_dir(spark: SparkSession) -> str | None:
    """Use a shared mount directory when running on a multi-container Spark cluster."""
    master = spark.sparkContext.master or ""
    if not master.startswith("local") and Path("/opt/spark-data").is_dir():
        return "/opt/spark-data"
    return None


def test_sample_parquet_reconciliation_and_idempotency(
    spark: SparkSession, sample_dir: Path
) -> None:
    silver_csv = sample_dir / "sample_silver.csv"
    expected_gold_csv = sample_dir / "sample_gold_merchant_totals.csv"
    silver_schema, _ = load_contract_schema("silver")

    with tempfile.TemporaryDirectory(
        prefix=".tmp_s1_10_batch_test_", dir=_temp_base_dir(spark)
    ) as tmp_dir:
        tmp_path = Path(tmp_dir)
        parquet_dir = tmp_path / "silver_parquet"
        gold_file = tmp_path / "gold" / "merchant_totals.csv"

        # 1. Materialize sample_silver.csv into strictly typed Parquet (decimal(28,0))
        sample_df = (
            spark.read.schema(silver_schema)
            .option("header", "true")
            .option("encoding", "UTF-8")
            .option("mode", "FAILFAST")
            .csv(batch.normalize_spark_path(str(silver_csv)))
        )
        sample_df.write.mode("overwrite").parquet(
            batch.normalize_spark_path(str(parquet_dir))
        )

        # 2. Run aggregation + export twice to verify idempotency
        first_bytes: bytes | None = None
        for run_idx in (1, 2):
            silver_df = batch.read_silver(spark, str(parquet_dir), input_format="parquet")
            gold_df = batch.compute_merchant_totals(silver_df)
            report = batch.reconcile_gold(silver_df, gold_df)

            assert report.silver_count == 8, f"Expected 8 Silver rows, got {report.silver_count}"
            assert report.silver_sum_vnd == Decimal("10084500"), (
                f"Expected sum 10084500, got {report.silver_sum_vnd}"
            )
            assert report.grain_rows == {"day": 7, "month": 6, "year": 5}, (
                f"Unexpected grain row counts: {report.grain_rows}"
            )

            batch.write_single_gold_csv(spark, gold_df, str(gold_file))
            assert gold_file.is_file(), f"Expected a single file at {gold_file}"
            batch.verify_against_expected_csv(spark, str(gold_file), str(expected_gold_csv))

            current_bytes = gold_file.read_bytes()
            if run_idx == 1:
                first_bytes = current_bytes
            else:
                assert current_bytes == first_bytes, "Idempotency check failed: run 2 differed!"

    print("[S1-10] PASS: Sample Parquet aggregation, reconciliation, and idempotency verified.")


def test_empty_silver_produces_header_only_csv(spark: SparkSession) -> None:
    silver_schema, _ = load_contract_schema("silver")
    empty_silver = spark.createDataFrame([], schema=silver_schema)
    gold_df = batch.compute_merchant_totals(empty_silver)
    report = batch.reconcile_gold(empty_silver, gold_df)
    assert report.silver_count == 0
    assert report.silver_sum_vnd == Decimal(0)
    assert report.grain_rows == {"day": 0, "month": 0, "year": 0}

    with tempfile.TemporaryDirectory(
        prefix=".tmp_s1_10_empty_test_", dir=_temp_base_dir(spark)
    ) as tmp_dir:
        gold_file = Path(tmp_dir) / "merchant_totals.csv"
        batch.write_single_gold_csv(spark, gold_df, str(gold_file))
        assert gold_file.is_file()
        content = gold_file.read_text(encoding="utf-8").strip()
        assert content == ",".join(GOLD_COLUMNS), f"Unexpected empty CSV content: {content!r}"

    print("[S1-10] PASS: Empty Silver produces header-only Gold CSV with no empty groups.")


def test_invalid_date_rejected(spark: SparkSession) -> None:
    silver_schema, _ = load_contract_schema("silver")
    bad_df = spark.createDataFrame(
        [("0", "31/09/2002", "06:47:00", "-727612092139916043", "Monterey Park", Decimal(2475000))],
        schema=silver_schema,
    )
    try:
        batch.compute_merchant_totals(bad_df).collect()
    except ValueError as exc:
        assert "bad_dates=1" in str(exc), f"Unexpected ValueError message: {exc}"
        print("[S1-10] PASS: Invalid calendar date in Silver rejected cleanly.")
        return
    raise AssertionError("Expected ValueError for invalid calendar date 31/09/2002")


def test_hdfs_roundtrip(spark: SparkSession, sample_dir: Path) -> None:
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000").rstrip("/")
    base_dir = os.getenv("HDFS_BASE_DIR", "/credit_card").rstrip("/")

    silver_hdfs_path = f"{namenode_url}{base_dir}/silver/_test_s1_10_silver_parquet"
    gold_hdfs_path = f"{namenode_url}{base_dir}/gold/_test_s1_10_merchant_totals.csv"

    silver_schema, _ = load_contract_schema("silver")
    silver_csv = sample_dir / "sample_silver.csv"
    expected_gold_csv = sample_dir / "sample_gold_merchant_totals.csv"

    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        jvm.java.net.URI(namenode_url), hadoop_conf
    )

    try:
        sample_df = (
            spark.read.schema(silver_schema)
            .option("header", "true")
            .option("encoding", "UTF-8")
            .option("mode", "FAILFAST")
            .csv(batch.normalize_spark_path(str(silver_csv)))
        )
        sample_df.write.mode("overwrite").parquet(silver_hdfs_path)

        # Run twice on HDFS to verify atomic replace & idempotency
        for _ in (1, 2):
            silver_df = batch.read_silver(spark, silver_hdfs_path, input_format="parquet")
            gold_df = batch.compute_merchant_totals(silver_df)
            batch.reconcile_gold(silver_df, gold_df)
            batch.write_single_gold_csv(spark, gold_df, gold_hdfs_path)

            target_status = fs.getFileStatus(jvm.org.apache.hadoop.fs.Path(gold_hdfs_path))
            assert target_status.isFile(), f"Expected single file on HDFS at {gold_hdfs_path}"
            batch.verify_against_expected_csv(spark, gold_hdfs_path, str(expected_gold_csv))

        print("[S1-10] PASS: HDFS Parquet -> single Gold CSV round-trip and idempotency verified.")
    finally:
        for p in (silver_hdfs_path, gold_hdfs_path):
            hpath = jvm.org.apache.hadoop.fs.Path(p)
            if fs.exists(hpath):
                fs.delete(hpath, True)
        print("[S1-10] Cleaned up temporary HDFS test paths.")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run S1-10 Spark Batch verification tests.")
    parser.add_argument(
        "--with-hdfs",
        action="store_true",
        help="Also run HDFS Parquet -> single Gold CSV round-trip test.",
    )
    args = parser.parse_args(argv)

    sample_dir = _resolve_sample_dir()
    namenode_url = (
        os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000") if args.with_hdfs else None
    )
    spark = batch.build_spark_session("S1-10-Spark-Batch-Tests", namenode_url=namenode_url)
    try:
        test_sample_parquet_reconciliation_and_idempotency(spark, sample_dir)
        test_empty_silver_produces_header_only_csv(spark)
        test_invalid_date_rejected(spark)
        if args.with_hdfs:
            test_hdfs_roundtrip(spark, sample_dir)
        print("[S1-10] ALL TESTS PASSED.")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
