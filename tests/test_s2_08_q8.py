"""SCRUM-32 (S2-08): Unit & reconciliation tests for Q8 (Weekday vs Weekend comparison).

Run from repository root:
    python -m unittest tests/test_s2_08_q8.py -v
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from spark.batch.q2_q6_city_large_analytics import (
    SilverRecord,
    load_silver_records_from_pos_csv,
)
from spark.batch.q8_weekday_weekend_analytics import (
    analyze_q8_records,
    export_q8_local,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLE_DIR = REPO_ROOT / "data" / "sample"


class TestScrum32Q8WeekdayVsWeekend(unittest.TestCase):
    def setUp(self) -> None:
        self.synthetic_csv = SAMPLE_DIR / "synthetic_pos_transactions.csv"
        self.expected_json = json.loads(
            (SAMPLE_DIR / "synthetic_expected_results.json").read_text(encoding="utf-8")
        )

    def test_q8_reconciles_on_s2_01_synthetic_dataset(self) -> None:
        # 2027-01-01 (Fri), 2027-01-02 (Sat), 2027-01-03 (Sun), 2027-01-04 (Mon)
        records = load_silver_records_from_pos_csv(self.synthetic_csv, fx_rate=Decimal("25000"))
        res = analyze_q8_records(records)

        by_group = {r["day_group"]: r for r in res.group_rows}
        wd = by_group["weekday"]
        we = by_group["weekend"]
        cmp = res.comparison_row

        # Per S2-01-synthetic.md Q8:
        # Weekday (Fri + Mon): 2 days, 21 successes, 265 USD = 6,625,000 VND
        # Weekend (Sat + Sun): 2 days, 26 successes, 2,510 USD = 62,750,000 VND
        self.assertEqual(wd["observed_days"], 2)
        self.assertEqual(wd["calendar_days_in_span"], 2)
        self.assertEqual(wd["missing_calendar_days"], 0)
        self.assertEqual(wd["transaction_count"], 21)
        self.assertEqual(wd["total_amount_vnd"], Decimal("6625000"))
        self.assertEqual(wd["avg_tx_per_observed_day"], Decimal("10.50"))
        self.assertEqual(wd["avg_vnd_per_observed_day"], Decimal("3312500.00"))
        self.assertEqual(wd["avg_vnd_per_tx"], Decimal("315476.19"))

        self.assertEqual(we["observed_days"], 2)
        self.assertEqual(we["calendar_days_in_span"], 2)
        self.assertEqual(we["missing_calendar_days"], 0)
        self.assertEqual(we["transaction_count"], 26)
        self.assertEqual(we["total_amount_vnd"], Decimal("62750000"))
        self.assertEqual(we["avg_tx_per_observed_day"], Decimal("13.00"))
        self.assertEqual(we["avg_vnd_per_observed_day"], Decimal("31375000.00"))
        self.assertEqual(we["avg_vnd_per_tx"], Decimal("2413461.54"))

        # Strict reconciliation with Silver total
        self.assertEqual(
            wd["transaction_count"] + we["transaction_count"],
            self.expected_json["total"]["success"],
        )
        self.assertEqual(
            wd["total_amount_vnd"] + we["total_amount_vnd"],
            Decimal(self.expected_json["total"]["net_vnd"]),
        )

        # Comparison metrics (weekend - weekday)
        self.assertEqual(cmp["comparison_status"], "OK")
        self.assertEqual(cmp["tx_count_diff"], 5)
        self.assertEqual(cmp["tx_count_pct_diff"], Decimal("23.81"))
        self.assertEqual(cmp["total_vnd_diff"], Decimal("56125000"))
        self.assertEqual(cmp["total_vnd_pct_diff"], Decimal("847.17"))
        self.assertEqual(cmp["avg_tx_per_day_diff"], Decimal("2.50"))
        self.assertEqual(cmp["avg_tx_per_day_pct_diff"], Decimal("23.81"))
        self.assertEqual(cmp["avg_vnd_per_day_diff"], Decimal("28062500.00"))
        self.assertEqual(cmp["avg_vnd_per_day_pct_diff"], Decimal("847.17"))

    def test_friday_saturday_sunday_monday_boundary_and_refund(self) -> None:
        records = [
            SilverRecord("01", "01/01/2027", "23:59:59", "M1", "Seattle", Decimal("100000")),  # Fri -> weekday
            SilverRecord("01", "02/01/2027", "00:00:00", "M1", "Seattle", Decimal("200000")),  # Sat -> weekend
            SilverRecord("01", "03/01/2027", "23:59:59", "M1", "Seattle", Decimal("300000")),  # Sun -> weekend
            SilverRecord("01", "04/01/2027", "00:00:00", "M1", "Seattle", Decimal("-50000")),  # Mon refund -> weekday
        ]
        res = analyze_q8_records(records)
        by_group = {r["day_group"]: r for r in res.group_rows}
        self.assertEqual(by_group["weekday"]["transaction_count"], 2)
        self.assertEqual(by_group["weekday"]["total_amount_vnd"], Decimal("50000"))
        self.assertEqual(by_group["weekend"]["transaction_count"], 2)
        self.assertEqual(by_group["weekend"]["total_amount_vnd"], Decimal("500000"))

    def test_missing_calendar_days_are_not_counted_as_zero_tx_days(self) -> None:
        # Only Fri 01/01/2027 and next Fri 08/01/2027 observed (plus Sat 02/01/2027).
        # Calendar span [2027-01-01..2027-01-08] has 6 calendar weekdays (Fri, Mon..Fri) and 2 weekend days.
        # Weekday averages MUST divide by observed_days=2, NOT 6!
        records = [
            SilverRecord("01", "01/01/2027", "10:00:00", "M1", "Seattle", Decimal("1000000")),
            SilverRecord("01", "01/01/2027", "11:00:00", "M1", "Seattle", Decimal("1000000")),
            SilverRecord("01", "08/01/2027", "10:00:00", "M1", "Seattle", Decimal("2000000")),
            SilverRecord("01", "02/01/2027", "12:00:00", "M2", "Miami", Decimal("3000000")),
        ]
        res = analyze_q8_records(records)
        by_group = {r["day_group"]: r for r in res.group_rows}

        wd = by_group["weekday"]
        self.assertEqual(wd["observed_days"], 2)
        self.assertEqual(wd["calendar_days_in_span"], 6)
        self.assertEqual(wd["missing_calendar_days"], 4)
        self.assertEqual(wd["avg_tx_per_observed_day"], Decimal("1.50"))  # 3 / 2, NOT 3 / 6
        self.assertEqual(wd["avg_vnd_per_observed_day"], Decimal("2000000.00"))  # 4M / 2

        we = by_group["weekend"]
        self.assertEqual(we["observed_days"], 1)
        self.assertEqual(we["calendar_days_in_span"], 2)
        self.assertEqual(we["missing_calendar_days"], 1)
        self.assertEqual(we["avg_tx_per_observed_day"], Decimal("1.00"))

    def test_single_group_period_and_zero_baseline_never_divide_by_zero(self) -> None:
        # Case A: Only weekday data (missing weekend)
        weekday_only = [
            SilverRecord("01", "01/01/2027", "10:00:00", "M1", "Seattle", Decimal("500000")),
            SilverRecord("01", "04/01/2027", "10:00:00", "M1", "Seattle", Decimal("500000")),
        ]
        res_a = analyze_q8_records(weekday_only)
        by_group_a = {r["day_group"]: r for r in res_a.group_rows}
        self.assertEqual(res_a.comparison_row["comparison_status"], "MISSING_WEEKEND")
        self.assertEqual(by_group_a["weekend"]["observed_days"], 0)
        self.assertIsNone(by_group_a["weekend"]["avg_tx_per_observed_day"])
        self.assertIsNone(by_group_a["weekend"]["avg_vnd_per_tx"])
        self.assertIsNone(res_a.comparison_row["tx_count_diff"])
        self.assertIsNone(res_a.comparison_row["total_vnd_pct_diff"])

        # Case B: Both groups exist, but weekday net VND = 0 (purchase + equal refund)
        zero_base = [
            SilverRecord("01", "01/01/2027", "10:00:00", "M1", "Seattle", Decimal("100000")),
            SilverRecord("01", "01/01/2027", "11:00:00", "M1", "Seattle", Decimal("-100000")),
            SilverRecord("01", "02/01/2027", "10:00:00", "M1", "Seattle", Decimal("500000")),
        ]
        res_b = analyze_q8_records(zero_base)
        self.assertEqual(res_b.comparison_row["comparison_status"], "OK")
        self.assertEqual(res_b.comparison_row["total_vnd_diff"], Decimal("500000"))
        self.assertIsNone(res_b.comparison_row["total_vnd_pct_diff"])  # No division by 0!
        self.assertIsNone(res_b.comparison_row["avg_vnd_per_day_pct_diff"])
        self.assertEqual(res_b.comparison_row["tx_count_pct_diff"], Decimal("-50.00"))

        # Case C: Empty period
        res_empty = analyze_q8_records([])
        self.assertEqual(res_empty.comparison_row["comparison_status"], "EMPTY_PERIOD")
        self.assertEqual(res_empty.comparison_row["silver_total_count"], 0)

    def test_incremental_update_and_idempotent_csv_export(self) -> None:
        base = load_silver_records_from_pos_csv(self.synthetic_csv, fx_rate=Decimal("25000"))
        r1 = analyze_q8_records(base)

        # Add one new Sunday purchase (+10,000,000 VND) and one Tuesday purchase (+3,375,000 VND)
        updated = base + [
            SilverRecord("01", "03/01/2027", "20:00:00", "9002", "Miami", Decimal("10000000")),
            SilverRecord("01", "05/01/2027", "09:00:00", "9001", "Seattle", Decimal("3375000")),
        ]
        r2 = analyze_q8_records(updated)
        by_group = {r["day_group"]: r for r in r2.group_rows}

        # Weekday gained 1 new observed day (Tue 05/01/2027 -> 3 days), +1 tx (22), +3,375,000 -> 10,000,000
        self.assertEqual(by_group["weekday"]["observed_days"], 3)
        self.assertEqual(by_group["weekday"]["transaction_count"], 22)
        self.assertEqual(by_group["weekday"]["total_amount_vnd"], Decimal("10000000"))

        # Weekend stayed 2 observed days (Sun already existed), +1 tx (27), +10,000,000 -> 72,750,000
        self.assertEqual(by_group["weekend"]["observed_days"], 2)
        self.assertEqual(by_group["weekend"]["transaction_count"], 27)
        self.assertEqual(by_group["weekend"]["total_amount_vnd"], Decimal("72750000"))

        self.assertEqual(r2.comparison_row["silver_total_count"], r1.comparison_row["silver_total_count"] + 2)
        self.assertEqual(
            r2.comparison_row["silver_total_vnd"],
            r1.comparison_row["silver_total_vnd"] + Decimal("13375000"),
        )

        # Export twice to confirm idempotency
        with tempfile.TemporaryDirectory(prefix="s2_08_test_") as tmp:
            f1 = export_q8_local(r2, tmp)
            s1 = {k: p.read_bytes() for k, p in f1.items()}
            f2 = export_q8_local(r2, tmp)
            s2 = {k: p.read_bytes() for k, p in f2.items()}
            self.assertEqual(s1, s2)

            with f2["q8_weekday_vs_weekend"].open("r", encoding="utf-8", newline="") as fh:
                rows = list(csv.DictReader(fh))
            self.assertEqual([r["day_group"] for r in rows], ["weekday", "weekend"])

    def test_period_filter_bounds(self) -> None:
        records = load_silver_records_from_pos_csv(self.synthetic_csv, fx_rate=Decimal("25000"))
        # Restrict strictly to weekend [2027-01-02..2027-01-03]
        res = analyze_q8_records(
            records,
            period_start_filter=dt.date(2027, 1, 2),
            period_end_filter=dt.date(2027, 1, 3),
        )
        self.assertEqual(res.comparison_row["comparison_status"], "MISSING_WEEKDAY")
        self.assertEqual(res.comparison_row["silver_total_count"], 26)
        self.assertEqual(res.comparison_row["silver_total_vnd"], Decimal("62750000"))


if __name__ == "__main__":
    unittest.main()
