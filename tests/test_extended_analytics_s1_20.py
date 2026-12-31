"""S1-20: Automated PySpark tests for extended analytics (Q1 hourly, Q3 ranking, Q4 fraud rate).

Run inside odap-spark-master:
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master local[*] \
      /opt/tests/test_extended_analytics_s1_20.py
"""

from __future__ import annotations

import csv
import sys
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession

for candidate in (
    Path("/opt/spark-apps/batch"),
    Path(__file__).resolve().parent.parent / "spark" / "batch",
):
    if candidate.is_dir() and str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))

import aggregate_merchant_totals as batch  # noqa: E402
import extended_analytics as ext  # noqa: E402


def _resolve_sample_dir() -> Path:
    for candidate in (
        Path("/opt/spark-data/sample"),
        Path(__file__).resolve().parent.parent / "data" / "sample",
    ):
        if (candidate / "sample_silver.csv").is_file():
            return candidate
    raise FileNotFoundError("Could not locate data/sample/sample_silver.csv")


def test_q1_hourly_distribution(spark: SparkSession, sample_dir: Path) -> None:
    silver_df = batch.read_silver(
        spark, str(sample_dir / "sample_silver.csv"), input_format="csv"
    )
    hourly_df = ext.compute_hourly_transactions(spark, silver_df, anomaly_z_threshold=2.0)
    rows = hourly_df.collect()
    assert len(rows) == 24, f"Expected 24 hourly rows, got {len(rows)}"

    by_hour = {r["hour_of_day"]: r for r in rows}
    assert by_hour[6]["transaction_count"] == 5
    assert int(by_hour[6]["total_amount_vnd"]) == 8_120_250
    assert by_hour[6]["is_peak_hour"] is True
    assert by_hour[6]["is_abnormal_hour"] is True
    assert abs(float(by_hour[6]["share_of_tx_pct"]) - 62.5) < 1e-6

    assert by_hour[5]["transaction_count"] == 1
    assert by_hour[13]["transaction_count"] == 1
    assert by_hour[20]["transaction_count"] == 1
    assert by_hour[0]["transaction_count"] == 0
    assert sum(r["transaction_count"] for r in rows) == 8
    print("[S1-20] PASS: Q1 hourly distribution and anomaly detection verified.")


def test_q3_merchant_ranking(spark: SparkSession, sample_dir: Path) -> None:
    silver_df = batch.read_silver(
        spark, str(sample_dir / "sample_silver.csv"), input_format="csv"
    )
    ranking_df = ext.compute_merchant_ranking(silver_df)
    rows = ranking_df.collect()
    assert len(rows) == 4, f"Expected 4 distinct merchants, got {len(rows)}"

    # Top merchant by both VND amount (7,859,500) and count (5) is -727612092139916043
    assert rows[0]["merchant_name"] == "-727612092139916043"
    assert rows[0]["rank_by_amount"] == 1
    assert rows[0]["rank_by_count"] == 1
    assert int(rows[0]["total_amount_vnd"]) == 7_859_500
    assert rows[0]["transaction_count"] == 5

    # Second by amount is 3527213246127876953 (3,352,250)
    assert rows[1]["merchant_name"] == "3527213246127876953"
    assert rows[1]["rank_by_amount"] == 2

    # Last by amount is negative merchant 2027553650310142703 (-2,475,000)
    assert rows[-1]["merchant_name"] == "2027553650310142703"
    assert int(rows[-1]["total_amount_vnd"]) == -2_475_000
    print("[S1-20] PASS: Q3 merchant ranking verified.")


def test_q4_fraud_rate_from_csv_and_json_payload(
    spark: SparkSession, sample_dir: Path
) -> None:
    silver_df = batch.read_silver(
        spark, str(sample_dir / "sample_silver.csv"), input_format="csv"
    )
    quarantine_df = ext.read_quarantine(
        spark, str(sample_dir / "sample_quarantine_expected.csv"), quarantine_format="csv"
    )

    city_df, merchant_df, excluded_cnt = ext.compute_fraud_rates(
        silver_df, quarantine_df, min_tx_threshold=2
    )
    assert excluded_cnt == 4, f"Expected 4 invalid/malformed excluded, got {excluded_cnt}"

    cities = {r["merchant_city"]: r for r in city_df.collect()}
    assert cities["ONLINE"]["fraud_count"] == 1
    assert cities["ONLINE"]["total_pre_filter_tx"] == 2
    assert abs(float(cities["ONLINE"]["fraud_rate_pct"]) - 50.0) < 1e-6
    assert abs(float(cities["ONLINE"]["baseline_fraud_rate_pct"]) - 18.18) < 1e-2
    assert cities["ONLINE"]["meets_min_tx_threshold"] is True
    assert cities["ONLINE"]["is_abnormal_fraud_rate"] is True
    assert cities["ONLINE"]["review_status"] == "ABNORMAL_REVIEW"

    assert cities["Monterey Park"]["fraud_count"] == 1
    assert cities["Monterey Park"]["total_pre_filter_tx"] == 6
    assert abs(float(cities["Monterey Park"]["fraud_rate_pct"]) - 16.67) < 1e-6
    assert cities["Monterey Park"]["is_abnormal_fraud_rate"] is False
    assert cities["Monterey Park"]["review_status"] == "NORMAL_SUFFICIENT_SAMPLE"

    assert cities["Mira Loma"]["meets_min_tx_threshold"] is False
    assert cities["Mira Loma"]["review_status"] == "INSUFFICIENT_SAMPLE"

    merchants = {r["merchant_name"]: r for r in merchant_df.collect()}
    assert merchants["-8194607650924472520"]["fraud_count"] == 1
    assert merchants["-8194607650924472520"]["total_pre_filter_tx"] == 1
    assert abs(float(merchants["-8194607650924472520"]["fraud_rate_pct"]) - 100.0) < 1e-6
    assert merchants["-8194607650924472520"]["meets_min_tx_threshold"] is False
    assert merchants["-8194607650924472520"]["is_abnormal_fraud_rate"] is False
    assert merchants["-8194607650924472520"]["review_status"] == "INSUFFICIENT_SAMPLE"

    # Also verify exact S1-09 Quarantine schema:
    # topic string, partition int, offset long, raw_value binary, reason string
    # including invalid UTF-8 bytes & NULL payload in MALFORMED_JSON rows.
    s109_quarantine_schema = (
        "topic string, partition int, offset long, raw_value binary, reason string"
    )
    binary_q_df = spark.createDataFrame(
        [
            (
                "pos_transactions",
                0,
                10,
                b'{"Merchant Name":"-8194607650924472520","Merchant City":"ONLINE"}',
                "FRAUD",
            ),
            (
                "pos_transactions",
                0,
                11,
                b'{"Merchant Name":"-4500542936415012428","Merchant City":"La Verne"}',
                "POS_ERROR",
            ),
            ("pos_transactions", 0, 12, b"\xff\xfe\x00", "MALFORMED_JSON"),
            ("pos_transactions", 0, 13, None, "MALFORMED_JSON"),
            ("pos_transactions", 0, 14, b'{"Card":"0"}', "INVALID_RECORD"),
        ],
        schema=s109_quarantine_schema,
    )
    bin_city_df, bin_merchant_df, bin_excluded = ext.compute_fraud_rates(
        silver_df, binary_q_df, min_tx_threshold=1
    )
    assert bin_excluded == 3, f"Expected 3 malformed/invalid excluded, got {bin_excluded}"
    bin_cities = {r["merchant_city"]: r for r in bin_city_df.collect()}
    assert bin_cities["ONLINE"]["fraud_count"] == 1
    assert bin_cities["ONLINE"]["total_pre_filter_tx"] == 2
    assert abs(float(bin_cities["ONLINE"]["fraud_rate_pct"]) - 50.0) < 1e-6
    assert bin_cities["La Verne"]["fraud_count"] == 0
    assert bin_cities["La Verne"]["pos_error_count"] == 1
    assert bin_cities["La Verne"]["valid_count"] == 1
    assert bin_cities["La Verne"]["total_pre_filter_tx"] == 2

    bin_merchants = {r["merchant_name"]: r for r in bin_merchant_df.collect()}
    assert bin_merchants["-8194607650924472520"]["fraud_count"] == 1
    assert bin_merchants["-4500542936415012428"]["pos_error_count"] == 1
    print("[S1-20] PASS: Q4 fraud rate (CSV columns & S1-09 binary raw_value) verified.")


def _temp_base_dir(spark: SparkSession) -> str | None:
    master = spark.sparkContext.master or ""
    if not master.startswith("local") and Path("/opt/spark-data").is_dir():
        return "/opt/spark-data"
    return None


def test_single_csv_export_and_idempotency(spark: SparkSession, sample_dir: Path) -> None:
    silver_df = batch.read_silver(
        spark, str(sample_dir / "sample_silver.csv"), input_format="csv"
    )
    hourly_df = ext.compute_hourly_transactions(spark, silver_df)

    with tempfile.TemporaryDirectory(
        prefix=".tmp_s1_20_export_test_", dir=_temp_base_dir(spark)
    ) as tmp_dir:
        out_file = Path(tmp_dir) / "hourly_transactions.csv"
        ext.write_single_csv(spark, hourly_df, str(out_file), ext.HOURLY_COLUMNS)
        first = out_file.read_bytes()
        ext.write_single_csv(spark, hourly_df, str(out_file), ext.HOURLY_COLUMNS)
        second = out_file.read_bytes()
        assert first == second
        rows = list(csv.reader(out_file.read_text(encoding="utf-8").splitlines()))
        assert rows[0] == list(ext.HOURLY_COLUMNS)
        assert len(rows) == 25  # 1 header + 24 hours
    print("[S1-20] PASS: Single UTF-8 CSV export and idempotency verified.")


def main() -> int:
    sample_dir = _resolve_sample_dir()
    spark = batch.build_spark_session("S1-20-Extended-Analytics-Tests")
    try:
        test_q1_hourly_distribution(spark, sample_dir)
        test_q3_merchant_ranking(spark, sample_dir)
        test_q4_fraud_rate_from_csv_and_json_payload(spark, sample_dir)
        test_single_csv_export_and_idempotency(spark, sample_dir)
        print("[S1-20] ALL TESTS PASSED.")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
