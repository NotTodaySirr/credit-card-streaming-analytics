"""SCRUM-32 (S2-08): Q8 — Weekday (Mon–Fri) vs Weekend (Sat–Sun) Comparison.

Uses original `transaction_date` (`dd/MM/yyyy`) from Silver to compare:
  - `weekday`: Monday–Friday (ISO weekday 1..5)
  - `weekend`: Saturday–Sunday (ISO weekday 6..7)

Key safeguards per SCRUM-32 acceptance criteria:
  - Strict reconciliation: `weekday + weekend == Silver` (count & net VND, refunds preserved).
  - Missing-day safety: `avg_tx_per_observed_day` and `avg_vnd_per_observed_day` divide strictly
    by `observed_days = COUNT(DISTINCT transaction_date)` in each group. Calendar days with no
    ingested data are reported separately in `missing_calendar_days` and are NEVER treated as
    zero-transaction days.
  - Zero-denominator / single-group safety: when one group has 0 observed days or when the
    weekday baseline is <= 0, ratios/percentage differences return blank (`None`) rather than
    dividing by zero or producing misleading percentages.

Outputs under `${HDFS_GOLD_DIR}/analytics/` (never modifying `merchant_totals.csv`):
  - `q8_weekday_vs_weekend.csv`
  - `q8_comparison_summary.csv`
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import sys
import uuid
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Iterable, Sequence

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from q2_q6_city_large_analytics import (  # noqa: E402
    SilverRecord,
    _format_cell,
    _parse_silver_datetime,
    _round_dec2,
    _round_pct,
    _write_local_csv,
    load_silver_records_from_csv,
    load_silver_records_from_pos_csv,
)

Q8_GROUP_COLUMNS = (
    "day_group",
    "observed_days",
    "calendar_days_in_span",
    "missing_calendar_days",
    "transaction_count",
    "total_amount_vnd",
    "avg_tx_per_observed_day",
    "avg_vnd_per_observed_day",
    "avg_vnd_per_tx",
    "share_of_tx_pct",
    "share_of_vnd_pct",
)

Q8_COMPARISON_COLUMNS = (
    "period_start_date",
    "period_end_date",
    "silver_total_count",
    "silver_total_vnd",
    "comparison_status",
    "weekday_observed_days",
    "weekend_observed_days",
    "weekday_missing_days",
    "weekend_missing_days",
    "tx_count_diff",
    "tx_count_pct_diff",
    "total_vnd_diff",
    "total_vnd_pct_diff",
    "avg_tx_per_day_diff",
    "avg_tx_per_day_pct_diff",
    "avg_vnd_per_day_diff",
    "avg_vnd_per_day_pct_diff",
    "avg_vnd_per_tx_diff",
    "avg_vnd_per_tx_pct_diff",
    "missing_day_policy",
)


@dataclass(frozen=True)
class Q8Result:
    group_rows: list[dict[str, object]]
    comparison_row: dict[str, object]


def _count_calendar_span_days(start_date: dt.date, end_date: dt.date) -> tuple[int, int]:
    """Count total calendar weekdays (Mon–Fri) and weekend days (Sat–Sun) in [start_date, end_date]."""
    weekdays = 0
    weekends = 0
    cur = start_date
    one_day = dt.timedelta(days=1)
    while cur <= end_date:
        if cur.weekday() < 5:
            weekdays += 1
        else:
            weekends += 1
        cur += one_day
    return weekdays, weekends


def _safe_pct_change(weekend_val: Decimal | None, weekday_val: Decimal | None) -> Decimal | None:
    """Return `(weekend - weekday) / weekday * 100` only when both exist and baseline > 0."""
    if weekend_val is None or weekday_val is None or weekday_val <= 0:
        return None
    return ((weekend_val - weekday_val) * Decimal(100) / weekday_val).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )


def _safe_diff(weekend_val: Decimal | None, weekday_val: Decimal | None) -> Decimal | None:
    if weekend_val is None or weekday_val is None:
        return None
    return weekend_val - weekday_val


def analyze_q8_records(
    records: Iterable[SilverRecord],
    *,
    period_start_filter: dt.date | None = None,
    period_end_filter: dt.date | None = None,
) -> Q8Result:
    """Compute Q8 weekday vs weekend aggregates, reconciliation, and safe comparisons."""
    parsed: list[tuple[SilverRecord, dt.date]] = []
    for rec in records:
        tx_date, _ = _parse_silver_datetime(rec)
        if period_start_filter is not None and tx_date < period_start_filter:
            continue
        if period_end_filter is not None and tx_date > period_end_filter:
            continue
        parsed.append((rec, tx_date))

    silver_count = len(parsed)
    silver_vnd = sum((r.amount_vnd for r, _ in parsed), Decimal(0))

    if parsed:
        start_d = period_start_filter or min(d for _, d in parsed)
        end_d = period_end_filter or max(d for _, d in parsed)
        cal_weekdays, cal_weekends = _count_calendar_span_days(start_d, end_d)
        period_start_str = start_d.isoformat()
        period_end_str = end_d.isoformat()
    else:
        cal_weekdays, cal_weekends = 0, 0
        period_start_str = period_start_filter.isoformat() if period_start_filter else ""
        period_end_str = period_end_filter.isoformat() if period_end_filter else ""

    buckets: dict[str, dict[str, object]] = {
        "weekday": {"dates": set(), "count": 0, "vnd": Decimal(0), "cal_days": cal_weekdays},
        "weekend": {"dates": set(), "count": 0, "vnd": Decimal(0), "cal_days": cal_weekends},
    }

    for rec, tx_date in parsed:
        group = "weekday" if tx_date.weekday() < 5 else "weekend"
        buckets[group]["dates"].add(tx_date)
        buckets[group]["count"] = int(buckets[group]["count"]) + 1
        buckets[group]["vnd"] = Decimal(buckets[group]["vnd"]) + rec.amount_vnd

    # Strict Silver reconciliation
    assert int(buckets["weekday"]["count"]) + int(buckets["weekend"]["count"]) == silver_count
    assert Decimal(buckets["weekday"]["vnd"]) + Decimal(buckets["weekend"]["vnd"]) == silver_vnd

    group_rows: list[dict[str, object]] = []
    stats_by_group: dict[str, dict[str, object]] = {}

    for group_name in ("weekday", "weekend"):
        b = buckets[group_name]
        obs_days = len(b["dates"])
        cal_days = int(b["cal_days"])
        missing_days = max(0, cal_days - obs_days)
        tx_cnt = int(b["count"])
        total_vnd = Decimal(b["vnd"])

        avg_tx_day = _round_dec2(Decimal(tx_cnt) / Decimal(obs_days)) if obs_days > 0 else None
        avg_vnd_day = _round_dec2(total_vnd / Decimal(obs_days)) if obs_days > 0 else None
        avg_vnd_tx = _round_dec2(total_vnd / Decimal(tx_cnt)) if tx_cnt > 0 else None

        row: dict[str, object] = {
            "day_group": group_name,
            "observed_days": obs_days,
            "calendar_days_in_span": cal_days,
            "missing_calendar_days": missing_days,
            "transaction_count": tx_cnt,
            "total_amount_vnd": total_vnd,
            "avg_tx_per_observed_day": avg_tx_day,
            "avg_vnd_per_observed_day": avg_vnd_day,
            "avg_vnd_per_tx": avg_vnd_tx,
            "share_of_tx_pct": _round_pct(tx_cnt, silver_count),
            "share_of_vnd_pct": _round_pct(total_vnd, silver_vnd),
        }
        group_rows.append(row)
        stats_by_group[group_name] = row

    wd = stats_by_group["weekday"]
    we = stats_by_group["weekend"]
    wd_days = int(wd["observed_days"])
    we_days = int(we["observed_days"])

    if wd_days == 0 and we_days == 0:
        status = "EMPTY_PERIOD"
    elif wd_days == 0:
        status = "MISSING_WEEKDAY"
    elif we_days == 0:
        status = "MISSING_WEEKEND"
    else:
        status = "OK"

    both_present = status == "OK"
    wd_tx = Decimal(int(wd["transaction_count"])) if both_present else None
    we_tx = Decimal(int(we["transaction_count"])) if both_present else None
    wd_vnd = Decimal(wd["total_amount_vnd"]) if both_present else None
    we_vnd = Decimal(we["total_amount_vnd"]) if both_present else None

    wd_avg_tx_day = wd["avg_tx_per_observed_day"] if both_present else None
    we_avg_tx_day = we["avg_tx_per_observed_day"] if both_present else None
    wd_avg_vnd_day = wd["avg_vnd_per_observed_day"] if both_present else None
    we_avg_vnd_day = we["avg_vnd_per_observed_day"] if both_present else None
    wd_avg_vnd_tx = wd["avg_vnd_per_tx"] if both_present else None
    we_avg_vnd_tx = we["avg_vnd_per_tx"] if both_present else None

    comparison_row: dict[str, object] = {
        "period_start_date": period_start_str,
        "period_end_date": period_end_str,
        "silver_total_count": silver_count,
        "silver_total_vnd": silver_vnd,
        "comparison_status": status,
        "weekday_observed_days": wd_days,
        "weekend_observed_days": we_days,
        "weekday_missing_days": int(wd["missing_calendar_days"]),
        "weekend_missing_days": int(we["missing_calendar_days"]),
        "tx_count_diff": int(we_tx - wd_tx) if both_present else None,
        "tx_count_pct_diff": _safe_pct_change(we_tx, wd_tx),
        "total_vnd_diff": _safe_diff(we_vnd, wd_vnd),
        "total_vnd_pct_diff": _safe_pct_change(we_vnd, wd_vnd),
        "avg_tx_per_day_diff": _safe_diff(we_avg_tx_day, wd_avg_tx_day),
        "avg_tx_per_day_pct_diff": _safe_pct_change(we_avg_tx_day, wd_avg_tx_day),
        "avg_vnd_per_day_diff": _safe_diff(we_avg_vnd_day, wd_avg_vnd_day),
        "avg_vnd_per_day_pct_diff": _safe_pct_change(we_avg_vnd_day, wd_avg_vnd_day),
        "avg_vnd_per_tx_diff": _safe_diff(we_avg_vnd_tx, wd_avg_vnd_tx),
        "avg_vnd_per_tx_pct_diff": _safe_pct_change(we_avg_vnd_tx, wd_avg_vnd_tx),
        "missing_day_policy": "averages_divide_by_observed_days_only_missing_days_excluded_not_zero",
    }

    return Q8Result(group_rows=group_rows, comparison_row=comparison_row)


def export_q8_local(result: Q8Result, output_dir: str | Path) -> dict[str, Path]:
    """Write Q8 UTF-8 CSV files atomically to a local directory."""
    out = Path(output_dir)
    files = {
        "q8_weekday_vs_weekend": out / "q8_weekday_vs_weekend.csv",
        "q8_comparison_summary": out / "q8_comparison_summary.csv",
    }
    _write_local_csv(files["q8_weekday_vs_weekend"], Q8_GROUP_COLUMNS, result.group_rows)
    _write_local_csv(files["q8_comparison_summary"], Q8_COMPARISON_COLUMNS, [result.comparison_row])
    return files


def run_spark_q8(
    silver_path: str,
    output_dir: str,
    *,
    input_format: str = "parquet",
    schema_dir: str | None = None,
    period_start_filter: dt.date | None = None,
    period_end_filter: dt.date | None = None,
) -> Q8Result:
    """Run Q8 on PySpark 3.5.4 + HDFS (or local FS), publishing single UTF-8 CSVs."""
    from aggregate_merchant_totals import (
        build_spark_session,
        normalize_spark_path,
        read_silver,
    )
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType

    uses_hdfs = silver_path.startswith("hdfs://") or output_dir.startswith("hdfs://")
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000") if uses_hdfs else None
    spark = build_spark_session("HD10-SCRUM-32-Q8-Weekday-Weekend", namenode_url=namenode_url)

    try:
        silver_df = read_silver(
            spark,
            silver_path=silver_path,
            input_format=input_format,
            schema_dir=schema_dir,
        )
        rows = (
            silver_df.select(
                F.col("card"),
                F.col("transaction_date"),
                F.col("transaction_time"),
                F.col("merchant_name"),
                F.col("merchant_city"),
                F.col("amount_vnd").cast(DecimalType(28, 0)).alias("amount_vnd"),
            )
            .collect()
        )
        records = [
            SilverRecord(
                card=r["card"],
                transaction_date=r["transaction_date"],
                transaction_time=r["transaction_time"],
                merchant_name=r["merchant_name"],
                merchant_city=r["merchant_city"],
                amount_vnd=Decimal(r["amount_vnd"]),
            )
            for r in rows
        ]
        result = analyze_q8_records(
            records,
            period_start_filter=period_start_filter,
            period_end_filter=period_end_filter,
        )

        jvm = spark._jvm
        hadoop_conf = spark._jsc.hadoopConfiguration()
        out_base = output_dir.rstrip("/")

        def _publish_csv(
            filename: str, columns: tuple[str, ...], data_rows: Sequence[dict[str, object]]
        ) -> None:
            target_uri = normalize_spark_path(f"{out_base}/{filename}")
            target = jvm.org.apache.hadoop.fs.Path(target_uri)
            fs = target.getFileSystem(hadoop_conf)
            parent = target.getParent()
            if parent is not None and not fs.exists(parent):
                fs.mkdirs(parent)

            staging = jvm.org.apache.hadoop.fs.Path(
                parent, f"._tmp_{filename}_{uuid.uuid4().hex}"
            )
            try:
                lines = [",".join(columns)]
                for r in data_rows:
                    buf = []
                    for col in columns:
                        cell = _format_cell(r.get(col))
                        if any(ch in cell for ch in (",", '"', "\n", "\r")):
                            cell = '"' + cell.replace('"', '""') + '"'
                        buf.append(cell)
                    lines.append(",".join(buf))
                payload = ("\n".join(lines) + "\n").encode("utf-8")

                out_stream = fs.create(staging, True)
                try:
                    out_stream.write(payload)
                finally:
                    out_stream.close()

                if fs.exists(target):
                    fs.delete(target, True)
                if not fs.rename(staging, target):
                    raise RuntimeError(f"Failed to move {staging} -> {target}")
                try:
                    fs.setPermission(
                        target, jvm.org.apache.hadoop.fs.permission.FsPermission("666")
                    )
                except Exception:
                    pass
            finally:
                if fs.exists(staging):
                    fs.delete(staging, True)

        _publish_csv("q8_weekday_vs_weekend.csv", Q8_GROUP_COLUMNS, result.group_rows)
        _publish_csv(
            "q8_comparison_summary.csv", Q8_COMPARISON_COLUMNS, [result.comparison_row]
        )

        print(
            f"[S2-08][Q8] Status={result.comparison_row['comparison_status']} | "
            f"Silver={result.comparison_row['silver_total_count']} tx "
            f"({result.comparison_row['silver_total_vnd']:,} VND) | "
            f"ObservedDays(weekday={result.comparison_row['weekday_observed_days']}, "
            f"weekend={result.comparison_row['weekend_observed_days']})"
        )
        return result
    finally:
        spark.stop()


def _parse_iso_date(value: str | None) -> dt.date | None:
    if not value:
        return None
    return dt.date.fromisoformat(value)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000").rstrip("/")
    default_silver = f"{namenode_url}{os.getenv('HDFS_SILVER_DIR', '/credit_card/silver')}"
    default_out = (
        f"{namenode_url}{os.getenv('HDFS_GOLD_DIR', '/credit_card/gold').rstrip('/')}/analytics"
    )

    parser = argparse.ArgumentParser(
        description="SCRUM-32 (S2-08): Q8 weekday (Mon–Fri) vs weekend (Sat–Sun) comparison."
    )
    parser.add_argument("--engine", choices=("spark", "python"), default="spark")
    parser.add_argument("--silver-path", default=default_silver)
    parser.add_argument(
        "--input-format",
        choices=("parquet", "csv", "pos_csv"),
        default="parquet",
    )
    parser.add_argument("--fx-rate", type=Decimal, default=Decimal("25000"))
    parser.add_argument("--schema-dir", default=None)
    parser.add_argument("--output-dir", default=default_out)
    parser.add_argument(
        "--start-date",
        default=None,
        help="Optional inclusive ISO start date filter (yyyy-MM-dd).",
    )
    parser.add_argument(
        "--end-date",
        default=None,
        help="Optional inclusive ISO end date filter (yyyy-MM-dd).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    start_d = _parse_iso_date(args.start_date)
    end_d = _parse_iso_date(args.end_date)

    if args.engine == "python":
        if args.input_format == "pos_csv":
            records = load_silver_records_from_pos_csv(args.silver_path, fx_rate=args.fx_rate)
        elif args.input_format == "csv":
            records = load_silver_records_from_csv(args.silver_path)
        else:
            raise ValueError("Python engine supports --input-format csv or pos_csv.")

        result = analyze_q8_records(
            records, period_start_filter=start_d, period_end_filter=end_d
        )
        export_q8_local(result, args.output_dir)
        print(
            f"[S2-08][python] Exported Q8 CSVs to {args.output_dir} | "
            f"status={result.comparison_row['comparison_status']} | "
            f"silver_count={result.comparison_row['silver_total_count']}"
        )
        return 0

    if args.input_format == "pos_csv":
        raise ValueError("Spark engine expects Silver --input-format parquet or csv.")
    run_spark_q8(
        silver_path=args.silver_path,
        output_dir=args.output_dir,
        input_format=args.input_format,
        schema_dir=args.schema_dir,
        period_start_filter=start_d,
        period_end_filter=end_d,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
