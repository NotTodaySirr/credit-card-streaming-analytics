"""SCRUM-30 (S2-06): Unit & reconciliation tests for Q2 (City Ranking & Geography) and Q6 (Large Transactions).

Run from repository root:
    python -m unittest tests/test_s2_06_q2_q6.py -v
"""

from __future__ import annotations

import csv
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from spark.batch.q2_q6_city_large_analytics import (
    SilverRecord,
    analyze_q2_q6_records,
    compute_continuous_percentile,
    export_q2_q6_local,
    load_geo_reference,
    load_silver_records_from_csv,
    load_silver_records_from_pos_csv,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLE_DIR = REPO_ROOT / "data" / "sample"


class TestScrum30Q2AndQ6(unittest.TestCase):
    def setUp(self) -> None:
        self.geo = load_geo_reference()
        self.synthetic_csv = SAMPLE_DIR / "synthetic_pos_transactions.csv"
        self.expected_json = json.loads(
            (SAMPLE_DIR / "synthetic_expected_results.json").read_text(encoding="utf-8")
        )

    def test_q2_and_q6_reconcile_on_s2_01_synthetic_dataset(self) -> None:
        records = load_silver_records_from_pos_csv(self.synthetic_csv, fx_rate=Decimal("25000"))
        self.assertEqual(len(records), self.expected_json["total"]["success"])

        # Fixed test cutoff = 500 USD * 25,000 = 12,500,000 VND (per S2-01-synthetic.md Q6)
        res = analyze_q2_q6_records(
            records,
            self.geo,
            q6_threshold_mode="fixed",
            q6_threshold_vnd=12_500_000,
        )

        # Q2 reconciliation with S2-01 expected_results.json
        cov = res.q2_coverage_row
        self.assertEqual(cov["silver_total_count"], 47)
        self.assertEqual(cov["silver_total_vnd"], Decimal("69375000"))
        self.assertEqual(cov["physical_city_count"], 2)  # Miami & Seattle (Austin had 0 valid Silver)
        self.assertEqual(cov["physical_tx_count"], 43)
        self.assertEqual(cov["physical_total_vnd"], Decimal("68125000"))
        self.assertEqual(cov["online_tx_count"], 4)
        self.assertEqual(cov["online_total_vnd"], Decimal("1250000"))
        self.assertEqual(cov["leading_physical_city"], "Miami")
        self.assertEqual(cov["leading_physical_vnd"], Decimal("63375000"))
        self.assertEqual(cov["geo_city_match_rate_pct"], Decimal("100.00"))
        self.assertEqual(cov["geo_vnd_match_rate_pct"], Decimal("100.00"))

        # Check individual Q2 rows: ONLINE separated without rank; physical cities ranked
        by_city = {r["merchant_city"]: r for r in res.q2_city_rows}
        self.assertEqual(by_city["Miami"]["channel_type"], "PHYSICAL")
        self.assertEqual(by_city["Miami"]["city_rank"], 1)
        self.assertEqual(by_city["Miami"]["total_amount_vnd"], Decimal("63375000"))
        self.assertEqual(by_city["Miami"]["transaction_count"], 21)
        self.assertEqual(by_city["Miami"]["state_code"], "FL")
        self.assertEqual(by_city["Miami"]["population_est"], 442241)

        self.assertEqual(by_city["Seattle"]["channel_type"], "PHYSICAL")
        self.assertEqual(by_city["Seattle"]["city_rank"], 2)
        self.assertEqual(by_city["Seattle"]["total_amount_vnd"], Decimal("4750000"))
        self.assertEqual(by_city["Seattle"]["transaction_count"], 22)
        self.assertEqual(by_city["Seattle"]["state_code"], "WA")

        self.assertEqual(by_city["ONLINE"]["channel_type"], "ONLINE")
        self.assertEqual(by_city["ONLINE"]["city_rank"], "")
        self.assertEqual(by_city["ONLINE"]["total_amount_vnd"], Decimal("1250000"))
        self.assertEqual(by_city["ONLINE"]["transaction_count"], 4)
        self.assertNotIn("Austin", by_city)  # Fraud-only city excluded from Silver

        # Q6 checks (500 USD = 12,500,000 VND cutoff): 2 purchases in Miami at hour 19
        q6 = res.q6_summary_row
        self.assertEqual(q6["positive_purchase_count"], 46)
        self.assertEqual(q6["refund_or_nonpositive_count"], 1)
        self.assertEqual(q6["refund_or_nonpositive_vnd"], Decimal("-625000"))
        self.assertEqual(q6["large_tx_count"], 2)
        self.assertEqual(q6["large_tx_total_vnd"], Decimal("55000000"))  # $1,000 + $1,200

        self.assertEqual(len(res.q6_hour_rows), 1)
        self.assertEqual(res.q6_hour_rows[0]["hour_of_day"], 19)
        self.assertEqual(res.q6_hour_rows[0]["large_tx_count"], 2)
        self.assertEqual(res.q6_hour_rows[0]["share_of_large_count_pct"], Decimal("100.00"))

        self.assertEqual(len(res.q6_city_rows), 1)
        self.assertEqual(res.q6_city_rows[0]["merchant_city"], "Miami")
        self.assertEqual(res.q6_city_rows[0]["share_of_large_vnd_pct"], Decimal("100.00"))

    def test_q2_tie_handling_and_partial_geo_coverage(self) -> None:
        sample = [
            SilverRecord("01", "01/01/2027", "10:00:00", "M1", "Seattle", Decimal("500000")),
            SilverRecord("01", "01/01/2027", "10:05:00", "M1", "Seattle", Decimal("500000")),
            SilverRecord("01", "01/01/2027", "11:00:00", "M2", "Miami", Decimal("1000000")),
            SilverRecord("01", "01/01/2027", "12:00:00", "M3", "Unknownville", Decimal("300000")),
            SilverRecord("01", "01/01/2027", "13:00:00", "M4", "ONLINE", Decimal("200000")),
        ]
        res = analyze_q2_q6_records(sample, self.geo, q6_threshold_mode="p95")
        rows = res.q2_city_rows

        # Seattle (2 tx, 1M) and Miami (1 tx, 1M) tie at rank 1; Seattle listed first by tx_count DESC
        self.assertEqual(rows[0]["merchant_city"], "Seattle")
        self.assertEqual(rows[0]["city_rank"], 1)
        self.assertEqual(rows[1]["merchant_city"], "Miami")
        self.assertEqual(rows[1]["city_rank"], 1)
        # Dense rank: next city gets rank 2 (not 3)
        self.assertEqual(rows[2]["merchant_city"], "Unknownville")
        self.assertEqual(rows[2]["city_rank"], 2)
        self.assertFalse(rows[2]["geo_matched"])
        # ONLINE separated at the end without rank
        self.assertEqual(rows[3]["merchant_city"], "ONLINE")
        self.assertEqual(rows[3]["city_rank"], "")

        # Coverage: 2 of 3 physical cities matched (66.67%)
        self.assertEqual(res.q2_coverage_row["leading_physical_city"], "Seattle; Miami")
        self.assertEqual(res.q2_coverage_row["geo_matched_city_count"], 2)
        self.assertEqual(res.q2_coverage_row["geo_city_match_rate_pct"], Decimal("66.67"))

    def test_q6_threshold_boundaries_below_equal_above_and_refund_exclusion(self) -> None:
        # Fixed threshold = 1,000,000 VND (inclusive >= rule)
        records = [
            # Below threshold (999,999) -> NOT large
            SilverRecord("01", "02/01/2027", "09:00:00", "M1", "Seattle", Decimal("999999")),
            # Equal to threshold (1,000,000) -> LARGE
            SilverRecord("01", "02/01/2027", "10:00:00", "M1", "Seattle", Decimal("1000000")),
            # Above threshold (1,000,001) -> LARGE
            SilverRecord("01", "02/01/2027", "10:30:00", "M2", "Miami", Decimal("1000001")),
            # Large negative refund (-50,000,000) -> MUST be excluded from large purchases!
            SilverRecord("01", "02/01/2027", "11:00:00", "M2", "Miami", Decimal("-50000000")),
            # Zero amount -> excluded from positive purchases
            SilverRecord("01", "02/01/2027", "12:00:00", "M3", "ONLINE", Decimal("0")),
        ]
        res = analyze_q2_q6_records(
            records,
            self.geo,
            q6_threshold_mode="fixed",
            q6_threshold_vnd=1_000_000,
        )
        q6 = res.q6_summary_row
        self.assertEqual(q6["positive_purchase_count"], 3)
        self.assertEqual(q6["refund_or_nonpositive_count"], 2)
        self.assertEqual(q6["refund_or_nonpositive_vnd"], Decimal("-50000000"))
        self.assertEqual(q6["large_tx_count"], 2)
        self.assertEqual(q6["large_tx_total_vnd"], Decimal("2000001"))

    def test_q6_p95_percentile_calculation_on_sample_silver(self) -> None:
        records = load_silver_records_from_csv(SAMPLE_DIR / "sample_silver.csv")
        # 7 positive values sorted: 25000, 772500, 962000, 1347750, 3008500, 3091500, 3352250
        # pos = 0.95 * 6 = 5.7 -> 3091500 + 0.7 * (3352250 - 3091500) = 3274025
        expected_p95 = compute_continuous_percentile(
            [r.amount_vnd for r in records if r.amount_vnd > 0], p=0.95
        )
        self.assertEqual(expected_p95, Decimal("3274025"))

        res = analyze_q2_q6_records(records, self.geo, q6_threshold_mode="p95")
        self.assertEqual(res.q6_summary_row["threshold_vnd"], Decimal("3274025"))
        self.assertEqual(res.q6_summary_row["large_tx_count"], 1)
        self.assertEqual(res.q6_summary_row["large_tx_total_vnd"], Decimal("3352250"))
        self.assertEqual(res.q6_city_rows[0]["merchant_city"], "La Verne")
        self.assertEqual(res.q6_hour_rows[0]["hour_of_day"], 6)

    def test_incremental_update_and_idempotent_csv_export(self) -> None:
        base = load_silver_records_from_pos_csv(self.synthetic_csv, fx_rate=Decimal("25000"))
        r1 = analyze_q2_q6_records(
            base, self.geo, q6_threshold_mode="fixed", q6_threshold_vnd=12_500_000
        )
        self.assertEqual(r1.q6_summary_row["large_tx_count"], 2)

        # Append a new large Seattle purchase (20,000,000 VND at hour 22) and verify update
        updated = base + [
            SilverRecord("01", "04/01/2027", "22:15:00", "9001", "Seattle", Decimal("20000000"))
        ]
        r2 = analyze_q2_q6_records(
            updated, self.geo, q6_threshold_mode="fixed", q6_threshold_vnd=12_500_000
        )
        self.assertEqual(r2.q2_coverage_row["silver_total_count"], 48)
        self.assertEqual(r2.q2_coverage_row["silver_total_vnd"], Decimal("89375000"))
        self.assertEqual(r2.q6_summary_row["large_tx_count"], 3)
        self.assertEqual(r2.q6_summary_row["large_tx_total_vnd"], Decimal("75000000"))

        by_city_q6 = {r["merchant_city"]: r for r in r2.q6_city_rows}
        self.assertEqual(by_city_q6["Seattle"]["large_tx_count"], 1)
        self.assertEqual(by_city_q6["Seattle"]["share_of_large_count_pct"], Decimal("33.33"))
        self.assertEqual(by_city_q6["Miami"]["share_of_large_count_pct"], Decimal("66.67"))

        # Export twice to confirm idempotency
        with tempfile.TemporaryDirectory(prefix="s2_06_test_") as tmp:
            files_1 = export_q2_q6_local(r2, tmp)
            snap_1 = {k: p.read_bytes() for k, p in files_1.items()}
            files_2 = export_q2_q6_local(r2, tmp)
            snap_2 = {k: p.read_bytes() for k, p in files_2.items()}
            self.assertEqual(snap_1, snap_2)

            # Verify valid UTF-8 CSV header & row counts
            with files_2["q2_city_ranking"].open("r", encoding="utf-8", newline="") as f:
                q2_csv = list(csv.DictReader(f))
            self.assertEqual(len(q2_csv), 3)  # Miami, Seattle, ONLINE


if __name__ == "__main__":
    unittest.main()
