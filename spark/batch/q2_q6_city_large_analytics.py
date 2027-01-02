"""SCRUM-30 (S2-06): Q2 (City Ranking & Geography) and Q6 (Large Transactions by Hour & Location).

Reads valid Silver transactions (6-column contract: card, transaction_date,
transaction_time, merchant_name, merchant_city, amount_vnd) using original
event date/time and exports separate UTF-8 CSV tables under `${HDFS_GOLD_DIR}/analytics/`
(never modifying `${HDFS_GOLD_DIR}/merchant_totals.csv`):
  - `q2_city_ranking.csv`       (Q2: net VND city ranking, ONLINE separated, geo/pop joined)
  - `q2_geo_coverage.csv`       (Q2: reconciliation totals & geography match rate)
  - `q6_large_summary.csv`      (Q6: threshold rule, positive vs refund split, large totals)
  - `q6_large_by_hour.csv`      (Q6: large transaction count & share by hour 0..23)
  - `q6_large_by_city.csv`      (Q6: large transaction count & share by city/channel)
  - `q6_large_by_hour_city.csv` (Q6: large transaction count & share by hour + city)

Supports both:
  - `--engine python`: Zero-dependency exact Decimal execution on local Silver/POS CSV
  - `--engine spark`:  PySpark 3.5.4 + HDFS Parquet/CSV execution (for Docker / Airflow)

Examples:
    # Offline Python check on S2-01 54-row synthetic POS CSV (classified via S1-09 rules @25,000)
    python spark/batch/q2_q6_city_large_analytics.py \
      --engine python \
      --silver-path data/sample/synthetic_pos_transactions.csv \
      --input-format pos_csv \
      --fx-rate 25000 \
      --q6-threshold-mode fixed \
      --q6-threshold-vnd 12500000 \
      --output-dir /tmp/s2_06_out

    # Spark + HDFS production/demo run (default P95 threshold on positive purchases)
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      /opt/spark-apps/batch/q2_q6_city_large_analytics.py \
      --engine spark
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import re
import sys
import uuid
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Iterable, Sequence

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

DATE_REGEX = re.compile(r"^\d{2}/\d{2}/\d{4}$")
TIME_REGEX = re.compile(r"^\d{2}:\d{2}:\d{2}$")

Q2_CITY_COLUMNS = (
    "channel_type",
    "city_rank",
    "merchant_city",
    "total_amount_vnd",
    "transaction_count",
    "share_of_all_vnd_pct",
    "share_of_physical_vnd_pct",
    "state_code",
    "us_census_region",
    "population_est",
    "population_year",
    "vnd_per_capita",
    "geo_matched",
)

Q2_COVERAGE_COLUMNS = (
    "period_start_date",
    "period_end_date",
    "silver_total_count",
    "silver_total_vnd",
    "physical_city_count",
    "physical_tx_count",
    "physical_total_vnd",
    "online_tx_count",
    "online_total_vnd",
    "geo_matched_city_count",
    "geo_city_match_rate_pct",
    "geo_matched_physical_vnd",
    "geo_vnd_match_rate_pct",
    "leading_physical_city",
    "leading_physical_vnd",
    "tie_policy",
)

Q6_SUMMARY_COLUMNS = (
    "threshold_mode",
    "threshold_vnd",
    "comparison_rule",
    "period_start_date",
    "period_end_date",
    "silver_total_count",
    "positive_purchase_count",
    "positive_purchase_vnd",
    "refund_or_nonpositive_count",
    "refund_or_nonpositive_vnd",
    "large_tx_count",
    "large_tx_total_vnd",
    "large_tx_share_of_positive_count_pct",
    "large_tx_share_of_positive_vnd_pct",
)

Q6_HOUR_COLUMNS = (
    "hour_of_day",
    "large_tx_count",
    "large_tx_total_vnd",
    "share_of_large_count_pct",
    "share_of_large_vnd_pct",
)

Q6_CITY_COLUMNS = (
    "channel_type",
    "merchant_city",
    "large_tx_count",
    "large_tx_total_vnd",
    "share_of_large_count_pct",
    "share_of_large_vnd_pct",
)

Q6_HOUR_CITY_COLUMNS = (
    "hour_of_day",
    "channel_type",
    "merchant_city",
    "large_tx_count",
    "large_tx_total_vnd",
    "share_of_large_count_pct",
    "share_of_large_vnd_pct",
)


@dataclass(frozen=True)
class SilverRecord:
    card: str
    transaction_date: str  # dd/MM/yyyy
    transaction_time: str  # HH:mm:ss
    merchant_name: str
    merchant_city: str
    amount_vnd: Decimal


@dataclass(frozen=True)
class GeoReference:
    merchant_city: str
    state_code: str
    us_census_region: str
    us_census_division: str
    population_est: int
    population_year: int
    source_note: str


@dataclass(frozen=True)
class Q2Q6Result:
    q2_city_rows: list[dict[str, object]]
    q2_coverage_row: dict[str, object]
    q6_summary_row: dict[str, object]
    q6_hour_rows: list[dict[str, object]]
    q6_city_rows: list[dict[str, object]]
    q6_hour_city_rows: list[dict[str, object]]


def _round_pct(numerator: Decimal | int, denominator: Decimal | int) -> Decimal | None:
    denom = Decimal(denominator)
    if denom == 0:
        return None
    return (Decimal(numerator) * Decimal(100) / denom).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )


def _round_dec2(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _is_online_city(city: str) -> bool:
    return city.strip().upper() == "ONLINE"


def _parse_silver_datetime(rec: SilverRecord) -> tuple[dt.date, int]:
    if not DATE_REGEX.fullmatch(rec.transaction_date):
        raise ValueError(f"Invalid transaction_date format: {rec.transaction_date!r}")
    tx_date = dt.datetime.strptime(rec.transaction_date, "%d/%m/%Y").date()
    if not TIME_REGEX.fullmatch(rec.transaction_time):
        raise ValueError(f"Invalid transaction_time format: {rec.transaction_time!r}")
    hh, mm, ss = (int(p) for p in rec.transaction_time.split(":"))
    if not (0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59):
        raise ValueError(f"Out-of-range transaction_time: {rec.transaction_time!r}")
    return tx_date, hh


def compute_continuous_percentile(values: Sequence[Decimal], p: float = 0.95) -> Decimal:
    """Exact PERCENTILE_CONT(p) matching Spark SQL `percentile(col, p)` linear interpolation."""
    if not values:
        raise ValueError("Cannot compute percentile of an empty sequence.")
    if not (0.0 <= p <= 1.0):
        raise ValueError(f"Percentile p must be in [0, 1], got {p}")

    ordered = sorted(values)
    n = len(ordered)
    if n == 1:
        return ordered[0]

    pos = Decimal(str(p)) * Decimal(n - 1)
    lower_idx = int(pos)
    upper_idx = min(lower_idx + 1, n - 1)
    weight = pos - Decimal(lower_idx)
    interpolated = ordered[lower_idx] + weight * (ordered[upper_idx] - ordered[lower_idx])
    return interpolated.quantize(Decimal("1"), rounding=ROUND_HALF_UP)


def load_geo_reference(path: str | Path | None = None) -> dict[str, GeoReference]:
    """Load city geography & Census population reference keyed by uppercase city name."""
    candidates: list[Path] = []
    if path is not None:
        candidates.append(Path(path))
    candidates.extend(
        [
            Path("/opt/spark-data/sample/us_city_geography_reference.csv"),
            REPO_ROOT / "data" / "sample" / "us_city_geography_reference.csv",
        ]
    )

    resolved: Path | None = None
    for cand in candidates:
        if cand.is_file():
            resolved = cand
            break
    if resolved is None:
        return {}

    lookup: dict[str, GeoReference] = {}
    with resolved.open("r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            city = row["merchant_city"].strip()
            lookup[city.upper()] = GeoReference(
                merchant_city=city,
                state_code=row["state_code"].strip(),
                us_census_region=row["us_census_region"].strip(),
                us_census_division=row["us_census_division"].strip(),
                population_est=int(row["population_est"]),
                population_year=int(row["population_year"]),
                source_note=row["source_note"].strip(),
            )
    return lookup


def load_silver_records_from_csv(path: str | Path) -> list[SilverRecord]:
    """Read typed 6-column Silver CSV."""
    records: list[SilverRecord] = []
    with Path(path).open("r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            records.append(
                SilverRecord(
                    card=row["card"].strip(),
                    transaction_date=row["transaction_date"].strip(),
                    transaction_time=row["transaction_time"].strip(),
                    merchant_name=row["merchant_name"].strip(),
                    merchant_city=row["merchant_city"].strip(),
                    amount_vnd=Decimal(row["amount_vnd"].strip()),
                )
            )
    return records


def load_silver_records_from_pos_csv(
    path: str | Path, fx_rate: Decimal = Decimal("25000")
) -> list[SilverRecord]:
    """Classify raw 15-column POS CSV using S1-09 contract rules and return valid Silver records."""
    from spark.streaming.silver_stream import classify, convert

    records: list[SilverRecord] = []
    with Path(path).open("r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            raw_bytes = (
                __import__("json")
                .dumps(row, ensure_ascii=False, separators=(",", ":"))
                .encode("utf-8")
            )
            outcome = classify(raw_bytes)
            if isinstance(outcome, str):
                # Rejected into Quarantine (FRAUD, POS_ERROR, INVALID_RECORD, MALFORMED_JSON)
                continue
            card, tx_date, tx_time, merchant_name, merchant_city, amount_usd = outcome
            records.append(
                SilverRecord(
                    card=card,
                    transaction_date=tx_date,
                    transaction_time=tx_time,
                    merchant_name=merchant_name,
                    merchant_city=merchant_city,
                    amount_vnd=convert(amount_usd, fx_rate),
                )
            )
    return records


def analyze_q2_q6_records(
    records: Iterable[SilverRecord],
    geo_lookup: dict[str, GeoReference] | None = None,
    *,
    q6_threshold_mode: str = "p95",
    q6_threshold_vnd: Decimal | int | None = None,
    q6_percentile: float = 0.95,
) -> Q2Q6Result:
    """Compute exact Q2 city ranking + geography and Q6 large transactions from Silver records.

    Rules:
      - Q2: Net VND (`SUM(amount_vnd)`), preserving negative refunds; separates `ONLINE` from
            physical cities; ranks physical cities via DENSE_RANK by `total_amount_vnd DESC`
            (ties receive the same rank, sorted secondarily by `transaction_count DESC,
            merchant_city ASC`). Reconciles physical + ONLINE == Silver total.
      - Q6: Positive purchases only (`amount_vnd > 0`); refunds (`amount_vnd <= 0`) are
            reported separately and never qualify as large purchases; fraud/POS errors are
            excluded upstream in Silver. Large rule is inclusive (`amount_vnd >= threshold_vnd`).
    """
    geo = geo_lookup if geo_lookup is not None else {}
    rec_list = list(records)

    parsed_rows: list[tuple[SilverRecord, dt.date, int]] = []
    for rec in rec_list:
        if not rec.merchant_city.strip():
            raise ValueError("Silver record has blank merchant_city.")
        tx_date, hour = _parse_silver_datetime(rec)
        parsed_rows.append((rec, tx_date, hour))

    period_start = min(d for _, d, _ in parsed_rows).isoformat() if parsed_rows else ""
    period_end = max(d for _, d, _ in parsed_rows).isoformat() if parsed_rows else ""
    silver_count = len(parsed_rows)
    silver_total_vnd = sum((r.amount_vnd for r, _, _ in parsed_rows), Decimal(0))

    # --- Q2: City Ranking (Physical vs ONLINE) ---
    phys_totals: dict[str, list[object]] = defaultdict(lambda: [Decimal(0), 0])
    online_vnd = Decimal(0)
    online_cnt = 0

    for rec, _, _ in parsed_rows:
        city = rec.merchant_city.strip()
        if _is_online_city(city):
            online_vnd += rec.amount_vnd
            online_cnt += 1
        else:
            phys_totals[city][0] = Decimal(phys_totals[city][0]) + rec.amount_vnd
            phys_totals[city][1] = int(phys_totals[city][1]) + 1

    physical_total_vnd = sum((Decimal(v[0]) for v in phys_totals.values()), Decimal(0))
    physical_tx_count = sum((int(v[1]) for v in phys_totals.values()), 0)

    # Strict reconciliation assertion
    assert physical_tx_count + online_cnt == silver_count
    assert physical_total_vnd + online_vnd == silver_total_vnd

    # Sort physical cities by total_amount_vnd DESC, transaction_count DESC, merchant_city ASC
    ordered_phys = sorted(
        phys_totals.items(),
        key=lambda item: (-Decimal(item[1][0]), -int(item[1][1]), item[0]),
    )

    q2_city_rows: list[dict[str, object]] = []
    current_rank = 0
    prev_amount: Decimal | None = None
    geo_matched_city_count = 0
    geo_matched_physical_vnd = Decimal(0)

    for city, (amt_obj, cnt_obj) in ordered_phys:
        amt = Decimal(amt_obj)
        cnt = int(cnt_obj)
        if prev_amount is None or amt != prev_amount:
            current_rank += 1
            prev_amount = amt

        ref = geo.get(city.upper())
        if ref is not None:
            geo_matched_city_count += 1
            geo_matched_physical_vnd += amt
            vnd_per_capita = (
                _round_dec2(amt / Decimal(ref.population_est))
                if ref.population_est > 0
                else None
            )
            state_code = ref.state_code
            region = ref.us_census_region
            pop_est: int | str = ref.population_est
            pop_year: int | str = ref.population_year
            matched = True
        else:
            vnd_per_capita = None
            state_code = ""
            region = ""
            pop_est = ""
            pop_year = ""
            matched = False

        q2_city_rows.append(
            {
                "channel_type": "PHYSICAL",
                "city_rank": current_rank,
                "merchant_city": city,
                "total_amount_vnd": amt,
                "transaction_count": cnt,
                "share_of_all_vnd_pct": _round_pct(amt, silver_total_vnd),
                "share_of_physical_vnd_pct": _round_pct(amt, physical_total_vnd),
                "state_code": state_code,
                "us_census_region": region,
                "population_est": pop_est,
                "population_year": pop_year,
                "vnd_per_capita": vnd_per_capita,
                "geo_matched": matched,
            }
        )

    if online_cnt > 0:
        q2_city_rows.append(
            {
                "channel_type": "ONLINE",
                "city_rank": "",
                "merchant_city": "ONLINE",
                "total_amount_vnd": online_vnd,
                "transaction_count": online_cnt,
                "share_of_all_vnd_pct": _round_pct(online_vnd, silver_total_vnd),
                "share_of_physical_vnd_pct": "",
                "state_code": "",
                "us_census_region": "",
                "population_est": "",
                "population_year": "",
                "vnd_per_capita": "",
                "geo_matched": False,
            }
        )

    # Identify leading physical city (join tied leaders with "; " if tied at rank 1)
    leaders = [r["merchant_city"] for r in q2_city_rows if r["city_rank"] == 1]
    leading_city = "; ".join(str(c) for c in leaders)
    leading_vnd = q2_city_rows[0]["total_amount_vnd"] if leaders else Decimal(0)

    q2_coverage_row: dict[str, object] = {
        "period_start_date": period_start,
        "period_end_date": period_end,
        "silver_total_count": silver_count,
        "silver_total_vnd": silver_total_vnd,
        "physical_city_count": len(ordered_phys),
        "physical_tx_count": physical_tx_count,
        "physical_total_vnd": physical_total_vnd,
        "online_tx_count": online_cnt,
        "online_total_vnd": online_vnd,
        "geo_matched_city_count": geo_matched_city_count,
        "geo_city_match_rate_pct": _round_pct(geo_matched_city_count, len(ordered_phys)),
        "geo_matched_physical_vnd": geo_matched_physical_vnd,
        "geo_vnd_match_rate_pct": _round_pct(geo_matched_physical_vnd, physical_total_vnd),
        "leading_physical_city": leading_city,
        "leading_physical_vnd": leading_vnd,
        "tie_policy": "dense_rank_desc_by_net_vnd_then_tx_count_desc_then_city_asc",
    }

    # --- Q6: Large Transactions by Hour & Location ---
    positive_rows = [(rec, d, h) for rec, d, h in parsed_rows if rec.amount_vnd > 0]
    nonpositive_rows = [(rec, d, h) for rec, d, h in parsed_rows if rec.amount_vnd <= 0]

    positive_count = len(positive_rows)
    positive_vnd = sum((r.amount_vnd for r, _, _ in positive_rows), Decimal(0))
    nonpositive_count = len(nonpositive_rows)
    nonpositive_vnd = sum((r.amount_vnd for r, _, _ in nonpositive_rows), Decimal(0))

    mode = q6_threshold_mode.strip().lower()
    if mode == "fixed":
        if q6_threshold_vnd is None:
            raise ValueError("q6_threshold_vnd is required when q6_threshold_mode='fixed'.")
        threshold_vnd = Decimal(q6_threshold_vnd)
        if threshold_vnd <= 0:
            raise ValueError(f"q6_threshold_vnd must be > 0, got {threshold_vnd}")
        mode_label = "fixed_vnd"
    elif mode == "p95":
        threshold_vnd = (
            compute_continuous_percentile(
                [r.amount_vnd for r, _, _ in positive_rows], p=q6_percentile
            )
            if positive_rows
            else Decimal(0)
        )
        mode_label = f"p{int(round(q6_percentile * 100))}_positive_purchases"
    else:
        raise ValueError(f"Unsupported q6_threshold_mode '{q6_threshold_mode}'. Use 'p95' or 'fixed'.")

    # Inclusive rule: amount_vnd >= threshold_vnd (and strictly positive purchase)
    large_rows = [
        (rec, d, h)
        for rec, d, h in positive_rows
        if threshold_vnd > 0 and rec.amount_vnd >= threshold_vnd
    ]
    large_count = len(large_rows)
    large_vnd = sum((r.amount_vnd for r, _, _ in large_rows), Decimal(0))

    q6_summary_row: dict[str, object] = {
        "threshold_mode": mode_label,
        "threshold_vnd": threshold_vnd,
        "comparison_rule": "amount_vnd >= threshold_vnd (positive purchases only; refunds <= 0 excluded)",
        "period_start_date": period_start,
        "period_end_date": period_end,
        "silver_total_count": silver_count,
        "positive_purchase_count": positive_count,
        "positive_purchase_vnd": positive_vnd,
        "refund_or_nonpositive_count": nonpositive_count,
        "refund_or_nonpositive_vnd": nonpositive_vnd,
        "large_tx_count": large_count,
        "large_tx_total_vnd": large_vnd,
        "large_tx_share_of_positive_count_pct": _round_pct(large_count, positive_count),
        "large_tx_share_of_positive_vnd_pct": _round_pct(large_vnd, positive_vnd),
    }

    # Aggregate large transactions by hour, by city, and by (hour, city)
    by_hour: dict[int, list[object]] = defaultdict(lambda: [0, Decimal(0)])
    by_city: dict[tuple[str, str], list[object]] = defaultdict(lambda: [0, Decimal(0)])
    by_hour_city: dict[tuple[int, str, str], list[object]] = defaultdict(
        lambda: [0, Decimal(0)]
    )

    for rec, _, hour in large_rows:
        city = rec.merchant_city.strip()
        channel = "ONLINE" if _is_online_city(city) else "PHYSICAL"
        by_hour[hour][0] = int(by_hour[hour][0]) + 1
        by_hour[hour][1] = Decimal(by_hour[hour][1]) + rec.amount_vnd

        by_city[(channel, city)][0] = int(by_city[(channel, city)][0]) + 1
        by_city[(channel, city)][1] = Decimal(by_city[(channel, city)][1]) + rec.amount_vnd

        by_hour_city[(hour, channel, city)][0] = (
            int(by_hour_city[(hour, channel, city)][0]) + 1
        )
        by_hour_city[(hour, channel, city)][1] = (
            Decimal(by_hour_city[(hour, channel, city)][1]) + rec.amount_vnd
        )

    q6_hour_rows = [
        {
            "hour_of_day": hour,
            "large_tx_count": int(cnt),
            "large_tx_total_vnd": Decimal(amt),
            "share_of_large_count_pct": _round_pct(int(cnt), large_count),
            "share_of_large_vnd_pct": _round_pct(Decimal(amt), large_vnd),
        }
        for hour, (cnt, amt) in sorted(
            by_hour.items(), key=lambda x: (-int(x[1][0]), -Decimal(x[1][1]), x[0])
        )
    ]

    q6_city_rows = [
        {
            "channel_type": channel,
            "merchant_city": city,
            "large_tx_count": int(cnt),
            "large_tx_total_vnd": Decimal(amt),
            "share_of_large_count_pct": _round_pct(int(cnt), large_count),
            "share_of_large_vnd_pct": _round_pct(Decimal(amt), large_vnd),
        }
        for (channel, city), (cnt, amt) in sorted(
            by_city.items(),
            key=lambda x: (-int(x[1][0]), -Decimal(x[1][1]), x[0][0], x[0][1]),
        )
    ]

    q6_hour_city_rows = [
        {
            "hour_of_day": hour,
            "channel_type": channel,
            "merchant_city": city,
            "large_tx_count": int(cnt),
            "large_tx_total_vnd": Decimal(amt),
            "share_of_large_count_pct": _round_pct(int(cnt), large_count),
            "share_of_large_vnd_pct": _round_pct(Decimal(amt), large_vnd),
        }
        for (hour, channel, city), (cnt, amt) in sorted(
            by_hour_city.items(),
            key=lambda x: (-int(x[1][0]), -Decimal(x[1][1]), x[0][0], x[0][2]),
        )
    ]

    # Reconcile Q6 breakdowns
    assert sum(int(r["large_tx_count"]) for r in q6_hour_rows) == large_count
    assert sum(Decimal(r["large_tx_total_vnd"]) for r in q6_hour_rows) == large_vnd
    assert sum(int(r["large_tx_count"]) for r in q6_city_rows) == large_count
    assert sum(Decimal(r["large_tx_total_vnd"]) for r in q6_city_rows) == large_vnd

    return Q2Q6Result(
        q2_city_rows=q2_city_rows,
        q2_coverage_row=q2_coverage_row,
        q6_summary_row=q6_summary_row,
        q6_hour_rows=q6_hour_rows,
        q6_city_rows=q6_city_rows,
        q6_hour_city_rows=q6_hour_city_rows,
    )


def _format_cell(val: object) -> str:
    if val is None:
        return ""
    if isinstance(val, bool):
        return "true" if val else "false"
    return str(val)


def _write_local_csv(
    path: Path, columns: tuple[str, ...], rows: Sequence[dict[str, object]]
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f"._tmp_{path.name}_{uuid.uuid4().hex}"
    try:
        with tmp_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(columns)
            for row in rows:
                writer.writerow([_format_cell(row.get(col)) for col in columns])
        tmp_path.replace(path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def export_q2_q6_local(result: Q2Q6Result, output_dir: str | Path) -> dict[str, Path]:
    """Write all Q2 & Q6 UTF-8 CSV files atomically to a local directory."""
    out = Path(output_dir)
    files = {
        "q2_city_ranking": out / "q2_city_ranking.csv",
        "q2_geo_coverage": out / "q2_geo_coverage.csv",
        "q6_large_summary": out / "q6_large_summary.csv",
        "q6_large_by_hour": out / "q6_large_by_hour.csv",
        "q6_large_by_city": out / "q6_large_by_city.csv",
        "q6_large_by_hour_city": out / "q6_large_by_hour_city.csv",
    }
    _write_local_csv(files["q2_city_ranking"], Q2_CITY_COLUMNS, result.q2_city_rows)
    _write_local_csv(files["q2_geo_coverage"], Q2_COVERAGE_COLUMNS, [result.q2_coverage_row])
    _write_local_csv(files["q6_large_summary"], Q6_SUMMARY_COLUMNS, [result.q6_summary_row])
    _write_local_csv(files["q6_large_by_hour"], Q6_HOUR_COLUMNS, result.q6_hour_rows)
    _write_local_csv(files["q6_large_by_city"], Q6_CITY_COLUMNS, result.q6_city_rows)
    _write_local_csv(
        files["q6_large_by_hour_city"], Q6_HOUR_CITY_COLUMNS, result.q6_hour_city_rows
    )
    return files


def run_spark_q2_q6(
    silver_path: str,
    output_dir: str,
    *,
    input_format: str = "parquet",
    geo_reference_path: str | None = None,
    schema_dir: str | None = None,
    q6_threshold_mode: str = "p95",
    q6_threshold_vnd: int | None = None,
    q6_percentile: float = 0.95,
) -> Q2Q6Result:
    """Run Q2 & Q6 on PySpark 3.5.4 + HDFS (or local FS), publishing single UTF-8 CSVs."""
    batch_dir = Path(__file__).resolve().parent
    if str(batch_dir) not in sys.path:
        sys.path.insert(0, str(batch_dir))

    from aggregate_merchant_totals import (
        build_spark_session,
        normalize_spark_path,
        read_silver,
    )
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType, StringType, StructField, StructType

    uses_hdfs = silver_path.startswith("hdfs://") or output_dir.startswith("hdfs://")
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000") if uses_hdfs else None
    spark = build_spark_session("HD10-SCRUM-30-Q2-Q6-Analytics", namenode_url=namenode_url)

    try:
        silver_df = read_silver(
            spark,
            silver_path=silver_path,
            input_format=input_format,
            schema_dir=schema_dir,
        )
        # Validate and collect Silver rows in deterministic typed form for exact Decimal reconciliation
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
        geo = load_geo_reference(geo_reference_path)
        result = analyze_q2_q6_records(
            records,
            geo,
            q6_threshold_mode=q6_threshold_mode,
            q6_threshold_vnd=q6_threshold_vnd,
            q6_percentile=q6_percentile,
        )

        # Write atomically via Hadoop FileSystem API (works identically on HDFS & local FS)
        jvm = spark._jvm
        hadoop_conf = spark._jsc.hadoopConfiguration()
        out_base = output_dir.rstrip("/")

        def _publish_csv(filename: str, columns: tuple[str, ...], data_rows: Sequence[dict[str, object]]) -> None:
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

        _publish_csv("q2_city_ranking.csv", Q2_CITY_COLUMNS, result.q2_city_rows)
        _publish_csv("q2_geo_coverage.csv", Q2_COVERAGE_COLUMNS, [result.q2_coverage_row])
        _publish_csv("q6_large_summary.csv", Q6_SUMMARY_COLUMNS, [result.q6_summary_row])
        _publish_csv("q6_large_by_hour.csv", Q6_HOUR_COLUMNS, result.q6_hour_rows)
        _publish_csv("q6_large_by_city.csv", Q6_CITY_COLUMNS, result.q6_city_rows)
        _publish_csv(
            "q6_large_by_hour_city.csv", Q6_HOUR_CITY_COLUMNS, result.q6_hour_city_rows
        )

        # Keep unused imports referenced cleanly if static checkers run
        _ = (StringType, StructField, StructType)
        print(
            f"[S2-06][Q2] Leader={result.q2_coverage_row['leading_physical_city']} "
            f"({result.q2_coverage_row['leading_physical_vnd']:,} VND) | "
            f"ONLINE={result.q2_coverage_row['online_total_vnd']:,} VND | "
            f"GeoMatch={result.q2_coverage_row['geo_city_match_rate_pct']}%"
        )
        print(
            f"[S2-06][Q6] Mode={result.q6_summary_row['threshold_mode']} "
            f"| Threshold={result.q6_summary_row['threshold_vnd']:,} VND "
            f"| LargeTx={result.q6_summary_row['large_tx_count']} "
            f"({result.q6_summary_row['large_tx_total_vnd']:,} VND)"
        )
        return result
    finally:
        spark.stop()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000").rstrip("/")
    default_silver = f"{namenode_url}{os.getenv('HDFS_SILVER_DIR', '/credit_card/silver')}"
    default_out = (
        f"{namenode_url}{os.getenv('HDFS_GOLD_DIR', '/credit_card/gold').rstrip('/')}/analytics"
    )

    parser = argparse.ArgumentParser(
        description="SCRUM-30 (S2-06): Q2 city ranking + geography & Q6 large transactions."
    )
    parser.add_argument("--engine", choices=("spark", "python"), default="spark")
    parser.add_argument("--silver-path", default=default_silver)
    parser.add_argument(
        "--input-format",
        choices=("parquet", "csv", "pos_csv"),
        default="parquet",
        help="'parquet' (Spark HDFS Silver), 'csv' (Silver CSV), or 'pos_csv' (raw POS CSV, python engine).",
    )
    parser.add_argument("--fx-rate", type=Decimal, default=Decimal("25000"))
    parser.add_argument("--geo-reference", default=None)
    parser.add_argument("--schema-dir", default=None)
    parser.add_argument("--output-dir", default=default_out)
    parser.add_argument("--q6-threshold-mode", choices=("p95", "fixed"), default="p95")
    parser.add_argument("--q6-threshold-vnd", type=int, default=None)
    parser.add_argument("--q6-percentile", type=float, default=0.95)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.engine == "python":
        if args.input_format == "pos_csv":
            records = load_silver_records_from_pos_csv(args.silver_path, fx_rate=args.fx_rate)
        elif args.input_format == "csv":
            records = load_silver_records_from_csv(args.silver_path)
        else:
            raise ValueError("Python engine supports --input-format csv or pos_csv.")

        geo = load_geo_reference(args.geo_reference)
        result = analyze_q2_q6_records(
            records,
            geo,
            q6_threshold_mode=args.q6_threshold_mode,
            q6_threshold_vnd=args.q6_threshold_vnd,
            q6_percentile=args.q6_percentile,
        )
        export_q2_q6_local(result, args.output_dir)
        print(
            f"[S2-06][python] Exported Q2 & Q6 CSVs to {args.output_dir} | "
            f"silver_count={result.q2_coverage_row['silver_total_count']} | "
            f"leader={result.q2_coverage_row['leading_physical_city']} | "
            f"large_tx={result.q6_summary_row['large_tx_count']}"
        )
        return 0

    if args.input_format == "pos_csv":
        raise ValueError("Spark engine expects Silver --input-format parquet or csv.")
    run_spark_q2_q6(
        silver_path=args.silver_path,
        output_dir=args.output_dir,
        input_format=args.input_format,
        geo_reference_path=args.geo_reference,
        schema_dir=args.schema_dir,
        q6_threshold_mode=args.q6_threshold_mode,
        q6_threshold_vnd=args.q6_threshold_vnd,
        q6_percentile=args.q6_percentile,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
