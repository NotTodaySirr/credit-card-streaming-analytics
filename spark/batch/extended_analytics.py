"""S1-20 (SCRUM-23) & S2-09 (SCRUM-33): Q1 (hourly), Q3 (merchant ranking), Q4 (fraud rate).

Outputs are written as separate single UTF-8 CSV files under `${HDFS_GOLD_DIR}/analytics/`
so they never modify or conflict with the core Gold CSV (`${HDFS_GOLD_DIR}/merchant_totals.csv`):
  - `hourly_transactions.csv`    (Q1: 24-hour distribution, peak & z-score anomaly flags)
  - `merchant_ranking.csv`       (Q3: dense ranks by VND value & tx count, reconciled to Gold)
  - `fraud_rate_by_city.csv`     (Q4: fraud rate vs baseline, separating sample-size & anomaly)
  - `fraud_rate_by_merchant.csv` (Q4: fraud rate vs baseline, separating sample-size & anomaly)

Supports both:
  - `--engine spark`  (default: PySpark 3.5.4 + HDFS Parquet / CSV)
  - `--engine python` (zero-dependency exact Decimal execution on local Silver/POS CSV)

Examples:
    # Offline Python check on S2-01 54-row multi-user POS CSV (min_tx_threshold=20)
    python spark/batch/extended_analytics.py \
      --engine python \
      --silver-path data/sample/synthetic_pos_transactions.csv \
      --silver-format pos_csv \
      --fx-rate 25000 \
      --min-tx-threshold 20 \
      --output-dir tmp/s2_09_out

    # Spark + HDFS live run (Silver Parquet + S1-09 binary Quarantine Parquet)
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      /opt/spark-apps/batch/extended_analytics.py \
      --min-tx-threshold 20
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import re
import sys
import uuid
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import TYPE_CHECKING, Iterable, Sequence

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

TIME_REGEX = r"^\d{2}:\d{2}:\d{2}$"
_TIME_RE = re.compile(TIME_REGEX)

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
    "baseline_fraud_rate_pct",
    "rate_diff_vs_baseline_pp",
    "meets_min_tx_threshold",
    "is_abnormal_fraud_rate",
    "review_status",
)

FRAUD_MERCHANT_COLUMNS = (
    "merchant_name",
    "fraud_count",
    "pos_error_count",
    "valid_count",
    "total_pre_filter_tx",
    "fraud_rate_pct",
    "baseline_fraud_rate_pct",
    "rate_diff_vs_baseline_pp",
    "meets_min_tx_threshold",
    "is_abnormal_fraud_rate",
    "review_status",
)


@dataclass(frozen=True)
class PreFilterEvent:
    merchant_name: str
    merchant_city: str
    record_status: str  # VALID, FRAUD, POS_ERROR


@dataclass(frozen=True)
class SilverRow:
    transaction_date: str
    transaction_time: str
    merchant_name: str
    merchant_city: str
    amount_vnd: Decimal


@dataclass(frozen=True)
class Q1Q3Q4PythonResult:
    hourly_rows: list[dict[str, object]]
    ranking_rows: list[dict[str, object]]
    fraud_city_rows: list[dict[str, object]]
    fraud_merchant_rows: list[dict[str, object]]
    baseline_fraud_rate_pct: Decimal
    excluded_malformed_count: int


# ---------------------------------------------------------------------------
# Pure-Python reference engine (offline testing & exact reconciliation)
# ---------------------------------------------------------------------------


def _round_dec(value: Decimal, pattern: str = "0.01") -> Decimal:
    return value.quantize(Decimal(pattern), rounding=ROUND_HALF_UP)


def _format_cell(val: object) -> str:
    if val is None:
        return ""
    if isinstance(val, bool):
        return "true" if val else "false"
    return str(val)


def load_silver_and_quarantine_from_pos_csv(
    path: str | Path, fx_rate: Decimal = Decimal("25000")
) -> tuple[list[SilverRow], list[PreFilterEvent], int]:
    """Classify a raw 15-column POS CSV using S1-09 rules into Silver rows & Quarantine events."""
    from spark.streaming.silver_stream import classify, convert

    silver_rows: list[SilverRow] = []
    quarantine_events: list[PreFilterEvent] = []
    excluded = 0

    with Path(path).open("r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            raw_bytes = json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            outcome = classify(raw_bytes)
            if isinstance(outcome, str):
                if outcome in ("FRAUD", "POS_ERROR"):
                    m_name = row.get("Merchant Name", "").strip()
                    m_city = row.get("Merchant City", "").strip()
                    if m_name and m_city:
                        quarantine_events.append(PreFilterEvent(m_name, m_city, outcome))
                    else:
                        excluded += 1
                else:
                    excluded += 1
            else:
                _, tx_date, tx_time, m_name, m_city, amount_usd = outcome
                silver_rows.append(
                    SilverRow(
                        transaction_date=tx_date,
                        transaction_time=tx_time,
                        merchant_name=m_name,
                        merchant_city=m_city,
                        amount_vnd=convert(amount_usd, fx_rate),
                    )
                )
    return silver_rows, quarantine_events, excluded


def analyze_q1_q3_q4_python(
    silver_rows: Sequence[SilverRow],
    quarantine_events: Sequence[PreFilterEvent] = (),
    *,
    excluded_malformed_count: int = 0,
    anomaly_z_threshold: float = 2.0,
    min_tx_threshold: int = 20,
    fraud_rate_multiplier: float = 1.0,
) -> Q1Q3Q4PythonResult:
    """Compute exact Q1, Q3, and Q4 tables in pure Python (no Spark required)."""
    # --- Q1: 24-hour distribution ---
    hour_cnt = {h: 0 for h in range(24)}
    hour_vnd = {h: Decimal(0) for h in range(24)}
    for r in silver_rows:
        if not _TIME_RE.fullmatch(r.transaction_time):
            raise ValueError(f"Invalid transaction_time: {r.transaction_time!r}")
        hh = int(r.transaction_time[:2])
        if not (0 <= hh <= 23):
            raise ValueError(f"Hour out of range: {r.transaction_time!r}")
        hour_cnt[hh] += 1
        hour_vnd[hh] += r.amount_vnd

    total_silver = len(silver_rows)
    max_cnt = max(hour_cnt.values()) if hour_cnt else 0
    mean_cnt = total_silver / 24.0
    std_cnt = math.sqrt(sum((c - mean_cnt) ** 2 for c in hour_cnt.values()) / 24.0)

    hourly_rows: list[dict[str, object]] = []
    for hh in range(24):
        cnt = hour_cnt[hh]
        vnd = hour_vnd[hh]
        avg_vnd = _round_dec(vnd / Decimal(cnt), "0.01") if cnt > 0 else Decimal("0.00")
        share_pct = (
            _round_dec(Decimal(cnt * 100) / Decimal(total_silver), "0.01")
            if total_silver > 0
            else Decimal("0.00")
        )
        z_score = round((cnt - mean_cnt) / std_cnt, 4) if std_cnt > 0 else 0.0
        hourly_rows.append(
            {
                "hour_of_day": hh,
                "transaction_count": cnt,
                "total_amount_vnd": vnd,
                "avg_amount_vnd": avg_vnd,
                "share_of_tx_pct": share_pct,
                "z_score_count": Decimal(f"{z_score:.4f}"),
                "is_peak_hour": cnt == max_cnt and max_cnt > 0,
                "is_abnormal_hour": abs(z_score) >= anomaly_z_threshold and max_cnt > 0,
            }
        )

    # --- Q3: Merchant ranking (DENSE_RANK on amount & count) ---
    m_stats: dict[str, list[object]] = defaultdict(lambda: [Decimal(0), 0])
    for r in silver_rows:
        m_stats[r.merchant_name][0] = Decimal(m_stats[r.merchant_name][0]) + r.amount_vnd
        m_stats[r.merchant_name][1] = int(m_stats[r.merchant_name][1]) + 1

    grand_vnd = sum((Decimal(v[0]) for v in m_stats.values()), Decimal(0))
    grand_cnt = sum((int(v[1]) for v in m_stats.values()), 0)
    assert grand_cnt == total_silver

    distinct_amts = sorted({Decimal(v[0]) for v in m_stats.values()}, reverse=True)
    distinct_cnts = sorted({int(v[1]) for v in m_stats.values()}, reverse=True)
    amt_rank_map = {val: idx + 1 for idx, val in enumerate(distinct_amts)}
    cnt_rank_map = {val: idx + 1 for idx, val in enumerate(distinct_cnts)}

    ranking_rows: list[dict[str, object]] = []
    for merchant, (vnd_obj, cnt_obj) in m_stats.items():
        vnd = Decimal(vnd_obj)
        cnt = int(cnt_obj)
        ranking_rows.append(
            {
                "rank_by_amount": amt_rank_map[vnd],
                "rank_by_count": cnt_rank_map[cnt],
                "merchant_name": merchant,
                "total_amount_vnd": vnd,
                "transaction_count": cnt,
                "avg_amount_vnd": _round_dec(vnd / Decimal(cnt), "0.01"),
                "share_of_amount_pct": (
                    _round_dec(vnd * Decimal(100) / grand_vnd, "0.01")
                    if grand_vnd != 0
                    else Decimal("0.00")
                ),
                "share_of_count_pct": (
                    _round_dec(Decimal(cnt * 100) / Decimal(grand_cnt), "0.01")
                    if grand_cnt > 0
                    else Decimal("0.00")
                ),
            }
        )
    ranking_rows.sort(
        key=lambda r: (int(r["rank_by_amount"]), int(r["rank_by_count"]), str(r["merchant_name"]))
    )

    # --- Q4: Fraud rate vs baseline (separating sample-size threshold & anomaly criterion) ---
    all_events: list[PreFilterEvent] = [
        PreFilterEvent(r.merchant_name, r.merchant_city, "VALID") for r in silver_rows
    ] + list(quarantine_events)

    total_all_attempts = len(all_events)
    total_all_frauds = sum(1 for e in all_events if e.record_status == "FRAUD")
    baseline_pct = (
        _round_dec(Decimal(total_all_frauds * 100) / Decimal(total_all_attempts), "0.01")
        if total_all_attempts > 0
        else Decimal("0.00")
    )
    baseline_exact = (
        Decimal(total_all_frauds * 100) / Decimal(total_all_attempts)
        if total_all_attempts > 0
        else Decimal(0)
    )
    reference_cutoff = baseline_exact * Decimal(str(fraud_rate_multiplier))

    def _agg_q4(key_name: str, getter) -> list[dict[str, object]]:
        buckets: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])  # [fraud, pos_err, valid]
        for ev in all_events:
            k = getter(ev)
            if ev.record_status == "FRAUD":
                buckets[k][0] += 1
            elif ev.record_status == "POS_ERROR":
                buckets[k][1] += 1
            elif ev.record_status == "VALID":
                buckets[k][2] += 1

        out: list[dict[str, object]] = []
        for k, (f_cnt, e_cnt, v_cnt) in buckets.items():
            tot = f_cnt + e_cnt + v_cnt
            rate_exact = Decimal(f_cnt * 100) / Decimal(tot) if tot > 0 else Decimal(0)
            rate_pct = _round_dec(rate_exact, "0.01")
            diff_pp = _round_dec(rate_exact - baseline_exact, "0.01")
            meets_min = tot >= min_tx_threshold
            is_abnormal = meets_min and baseline_exact > 0 and rate_exact > reference_cutoff
            if is_abnormal:
                review = "ABNORMAL_REVIEW"
            elif meets_min:
                review = "NORMAL_SUFFICIENT_SAMPLE"
            else:
                review = "INSUFFICIENT_SAMPLE"

            out.append(
                {
                    key_name: k,
                    "fraud_count": f_cnt,
                    "pos_error_count": e_cnt,
                    "valid_count": v_cnt,
                    "total_pre_filter_tx": tot,
                    "fraud_rate_pct": rate_pct,
                    "baseline_fraud_rate_pct": baseline_pct,
                    "rate_diff_vs_baseline_pp": diff_pp,
                    "meets_min_tx_threshold": meets_min,
                    "is_abnormal_fraud_rate": is_abnormal,
                    "review_status": review,
                }
            )
        out.sort(
            key=lambda r: (
                not bool(r["is_abnormal_fraud_rate"]),
                not bool(r["meets_min_tx_threshold"]),
                -Decimal(r["fraud_rate_pct"]),
                -int(r["fraud_count"]),
                str(r[key_name]),
            )
        )
        return out

    fraud_city_rows = _agg_q4("merchant_city", lambda e: e.merchant_city)
    fraud_merchant_rows = _agg_q4("merchant_name", lambda e: e.merchant_name)

    return Q1Q3Q4PythonResult(
        hourly_rows=hourly_rows,
        ranking_rows=ranking_rows,
        fraud_city_rows=fraud_city_rows,
        fraud_merchant_rows=fraud_merchant_rows,
        baseline_fraud_rate_pct=baseline_pct,
        excluded_malformed_count=excluded_malformed_count,
    )


def _write_local_csv(
    path: Path, columns: tuple[str, ...], rows: Sequence[dict[str, object]]
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f"._tmp_{path.name}_{uuid.uuid4().hex}"
    try:
        with tmp.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(columns)
            for row in rows:
                writer.writerow([_format_cell(row.get(c)) for c in columns])
        tmp.replace(path)
    finally:
        if tmp.exists():
            tmp.unlink()


def export_q1_q3_q4_local(
    result: Q1Q3Q4PythonResult, output_dir: str | Path, *, skip_q4: bool = False
) -> dict[str, Path]:
    out = Path(output_dir)
    files: dict[str, Path] = {
        "hourly_transactions": out / "hourly_transactions.csv",
        "merchant_ranking": out / "merchant_ranking.csv",
    }
    _write_local_csv(files["hourly_transactions"], HOURLY_COLUMNS, result.hourly_rows)
    _write_local_csv(files["merchant_ranking"], RANKING_COLUMNS, result.ranking_rows)
    if not skip_q4:
        files["fraud_rate_by_city"] = out / "fraud_rate_by_city.csv"
        files["fraud_rate_by_merchant"] = out / "fraud_rate_by_merchant.csv"
        _write_local_csv(files["fraud_rate_by_city"], FRAUD_CITY_COLUMNS, result.fraud_city_rows)
        _write_local_csv(
            files["fraud_rate_by_merchant"], FRAUD_MERCHANT_COLUMNS, result.fraud_merchant_rows
        )
    return files


# ---------------------------------------------------------------------------
# PySpark 3.5.4 + HDFS engine
# ---------------------------------------------------------------------------


def write_single_csv(
    spark: SparkSession, df: DataFrame, output_path: str, columns: tuple[str, ...]
) -> None:
    """Atomically write a DataFrame as a single UTF-8 CSV file with header."""
    from aggregate_merchant_totals import normalize_spark_path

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
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType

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
        .withColumn(
            "transaction_count", F.coalesce(F.col("transaction_count"), F.lit(0)).cast("long")
        )
        .withColumn(
            "total_amount_vnd",
            F.coalesce(F.col("total_amount_vnd"), F.lit(0).cast(DecimalType(38, 0))),
        )
        .withColumn(
            "avg_amount_vnd",
            F.when(
                F.col("transaction_count") > 0,
                F.round(F.col("total_amount_vnd") / F.col("transaction_count"), 2).cast(
                    DecimalType(38, 2)
                ),
            ).otherwise(F.lit(0).cast(DecimalType(38, 2))),
        )
    )

    global_w = Window.partitionBy()
    with_stats = (
        joined.withColumn("_total_tx", F.sum("transaction_count").over(global_w))
        .withColumn("_mean_cnt", F.avg(F.col("transaction_count").cast("double")).over(global_w))
        .withColumn(
            "_std_cnt", F.stddev_pop(F.col("transaction_count").cast("double")).over(global_w)
        )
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
                F.round(
                    (F.col("transaction_count") - F.col("_mean_cnt")) / F.col("_std_cnt"), 4
                ),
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
    """Q3: Rank merchants by total VND value and successful transaction count (DENSE_RANK)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType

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
    from aggregate_merchant_totals import normalize_spark_path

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
    `reason: string`) as well as CSV / string JSON fixtures. Filters to business-valid
    pre-filter reasons (`FRAUD`, `POS_ERROR`) *before* decoding `raw_value` bytes so invalid
    UTF-8 in `MALFORMED_JSON` rows never fails decoding under ANSI mode.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import BinaryType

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
        ).filter(
            F.col("merchant_name").isNotNull()
            & (F.col("merchant_name") != "")
            & F.col("merchant_city").isNotNull()
            & (F.col("merchant_city") != "")
        )
    )
    excluded_count = total_rows - valid_business_q.count()
    return valid_business_q, int(excluded_count)


def compute_fraud_rates(
    silver_df: DataFrame,
    quarantine_df: DataFrame,
    min_tx_threshold: int = 20,
    fraud_rate_multiplier: float = 1.0,
) -> tuple[DataFrame, DataFrame, int]:
    """Q4: Fraud rate by City & Merchant vs system baseline, separating sample size & anomaly."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    silver_labeled = silver_df.select(
        F.col("merchant_name"),
        F.col("merchant_city"),
        F.lit("VALID").alias("record_status"),
    )
    quarantine_labeled, excluded_malformed = normalize_quarantine_for_fraud_rate(quarantine_df)
    combined = silver_labeled.unionByName(quarantine_labeled)

    global_w = Window.partitionBy()

    def _agg_by(group_col: str, out_cols: tuple[str, ...]) -> DataFrame:
        grouped = combined.groupBy(group_col).agg(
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
        with_rates = (
            grouped.withColumn("_all_fraud", F.sum("fraud_count").over(global_w))
            .withColumn("_all_tx", F.sum("total_pre_filter_tx").over(global_w))
            .withColumn(
                "_rate_exact",
                F.when(
                    F.col("total_pre_filter_tx") > 0,
                    F.col("fraud_count") * F.lit(100.0) / F.col("total_pre_filter_tx"),
                ).otherwise(F.lit(0.0)),
            )
            .withColumn(
                "_baseline_exact",
                F.when(
                    F.col("_all_tx") > 0,
                    F.col("_all_fraud") * F.lit(100.0) / F.col("_all_tx"),
                ).otherwise(F.lit(0.0)),
            )
            .withColumn("fraud_rate_pct", F.round(F.col("_rate_exact"), 2))
            .withColumn("baseline_fraud_rate_pct", F.round(F.col("_baseline_exact"), 2))
            .withColumn(
                "rate_diff_vs_baseline_pp",
                F.round(F.col("_rate_exact") - F.col("_baseline_exact"), 2),
            )
            .withColumn(
                "meets_min_tx_threshold",
                F.col("total_pre_filter_tx") >= F.lit(int(min_tx_threshold)),
            )
            .withColumn(
                "is_abnormal_fraud_rate",
                F.col("meets_min_tx_threshold")
                & (F.col("_baseline_exact") > 0)
                & (
                    F.col("_rate_exact")
                    > F.col("_baseline_exact") * F.lit(float(fraud_rate_multiplier))
                ),
            )
            .withColumn(
                "review_status",
                F.when(F.col("is_abnormal_fraud_rate"), F.lit("ABNORMAL_REVIEW"))
                .when(F.col("meets_min_tx_threshold"), F.lit("NORMAL_SUFFICIENT_SAMPLE"))
                .otherwise(F.lit("INSUFFICIENT_SAMPLE")),
            )
            .orderBy(
                F.col("is_abnormal_fraud_rate").desc(),
                F.col("meets_min_tx_threshold").desc(),
                F.col("fraud_rate_pct").desc(),
                F.col("fraud_count").desc(),
                F.col(group_col).asc(),
            )
            .select(*out_cols)
        )
        return with_rates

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
        description="S1-20 / SCRUM-33 analytics: Q1 (hourly), Q3 (merchant ranking), Q4 (fraud rate)."
    )
    parser.add_argument("--engine", choices=("spark", "python"), default="spark")
    parser.add_argument("--silver-path", default=default_silver)
    parser.add_argument(
        "--silver-format", choices=("parquet", "csv", "pos_csv"), default="parquet"
    )
    parser.add_argument("--fx-rate", type=Decimal, default=Decimal("25000"))
    parser.add_argument(
        "--quarantine-path",
        default=default_quarantine,
        help="Quarantine path for Q4 (Spark mode). Pass empty string '' to skip Q4.",
    )
    parser.add_argument(
        "--quarantine-format", choices=("parquet", "csv", "json"), default="parquet"
    )
    parser.add_argument("--skip-q4", action="store_true")
    parser.add_argument("--output-dir", default=default_out)
    parser.add_argument("--schema-dir", default=None)
    parser.add_argument("--anomaly-z-threshold", type=float, default=2.0)
    parser.add_argument("--min-tx-threshold", type=int, default=20)
    parser.add_argument(
        "--fraud-rate-multiplier",
        type=float,
        default=1.0,
        help="Multiplier over baseline fraud rate for Q4 anomaly flag (default: 1.0 = > baseline).",
    )
    return parser.parse_args(argv)


def run_analytics(args: argparse.Namespace) -> None:
    if args.engine == "python":
        if args.silver_format == "pos_csv":
            s_rows, q_events, excluded = load_silver_and_quarantine_from_pos_csv(
                args.silver_path, fx_rate=args.fx_rate
            )
        else:
            raise ValueError("Python engine currently supports --silver-format pos_csv.")
        result = analyze_q1_q3_q4_python(
            s_rows,
            q_events,
            excluded_malformed_count=excluded,
            anomaly_z_threshold=args.anomaly_z_threshold,
            min_tx_threshold=args.min_tx_threshold,
            fraud_rate_multiplier=args.fraud_rate_multiplier,
        )
        export_q1_q3_q4_local(result, args.output_dir, skip_q4=args.skip_q4)
        print(
            f"[S1-20/S2-09][python] Exported Q1/Q3/Q4 to {args.output_dir} | "
            f"baseline_fraud={result.baseline_fraud_rate_pct}% | "
            f"excluded_malformed={result.excluded_malformed_count}"
        )
        return

    from aggregate_merchant_totals import build_spark_session, read_silver

    uses_hdfs = any(
        p.startswith("hdfs://")
        for p in (args.silver_path, args.output_dir, args.quarantine_path or "")
    )
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000") if uses_hdfs else None
    spark = build_spark_session("HD10-S1-20-S2-09-Extended-Analytics", namenode_url=namenode_url)

    try:
        out_base = args.output_dir.rstrip("/")
        silver_df = read_silver(
            spark,
            silver_path=args.silver_path,
            input_format=args.silver_format,
            schema_dir=args.schema_dir,
        ).cache()

        hourly_df = compute_hourly_transactions(
            spark, silver_df, anomaly_z_threshold=args.anomaly_z_threshold
        )
        hourly_path = f"{out_base}/hourly_transactions.csv"
        write_single_csv(spark, hourly_df, hourly_path, HOURLY_COLUMNS)
        print(
            f"[S1-20/S2-09][Q1] Exported 24-hour distribution (z_threshold={args.anomaly_z_threshold}) -> {hourly_path}"
        )

        ranking_df = compute_merchant_ranking(silver_df)
        ranking_path = f"{out_base}/merchant_ranking.csv"
        write_single_csv(spark, ranking_df, ranking_path, RANKING_COLUMNS)
        print(
            f"[S1-20/S2-09][Q3] Exported merchant ranking ({ranking_df.count():,} merchants) -> {ranking_path}"
        )

        if not args.skip_q4 and args.quarantine_path:
            quarantine_df = read_quarantine(
                spark, args.quarantine_path, quarantine_format=args.quarantine_format
            )
            city_df, merchant_df, excluded_malformed = compute_fraud_rates(
                silver_df,
                quarantine_df,
                min_tx_threshold=args.min_tx_threshold,
                fraud_rate_multiplier=args.fraud_rate_multiplier,
            )
            city_path = f"{out_base}/fraud_rate_by_city.csv"
            merchant_path = f"{out_base}/fraud_rate_by_merchant.csv"
            write_single_csv(spark, city_df, city_path, FRAUD_CITY_COLUMNS)
            write_single_csv(spark, merchant_df, merchant_path, FRAUD_MERCHANT_COLUMNS)
            print(
                f"[S1-20/S2-09][Q4] Exported fraud rates (min_tx_threshold={args.min_tx_threshold}, "
                f"multiplier={args.fraud_rate_multiplier}, excluded={excluded_malformed}) -> "
                f"{city_path}, {merchant_path}"
            )
        else:
            print("[S1-20/S2-09][Q4] Skipped.")

        print("[S1-20/S2-09] DONE: Extended analytics exported cleanly.")
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    run_analytics(parse_args(argv))
    return 0


if __name__ == "__main__":
    sys.exit(main())
