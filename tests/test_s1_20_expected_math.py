"""Pure-Python verification tests for S1-02/S1-03 alignment and S1-20/SCRUM-33 Q1/Q3/Q4.

Runs on host Python without requiring PySpark or Docker:
    python -m unittest tests/test_s1_20_expected_math.py -v
"""

from __future__ import annotations

import ast
import csv
import json
import math
import tempfile
import unittest
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from spark.batch.extended_analytics import (
    PreFilterEvent,
    SilverRow,
    analyze_q1_q3_q4_python,
    export_q1_q3_q4_local,
    load_silver_and_quarantine_from_pos_csv,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLE_DIR = REPO_ROOT / "data" / "sample"
SCHEMAS_DIR = REPO_ROOT / "schemas"


class TestContractsAndExtendedAnalyticsMath(unittest.TestCase):
    def test_contracts_fallback_matches_merged_s1_02_schemas(self) -> None:
        silver_json = json.loads((SCHEMAS_DIR / "silver.schema.json").read_text(encoding="utf-8"))
        gold_json = json.loads((SCHEMAS_DIR / "gold.schema.json").read_text(encoding="utf-8"))

        tree = ast.parse(
            (REPO_ROOT / "spark" / "batch" / "contracts.py").read_text(encoding="utf-8")
        )
        extracted = {}
        for node in tree.body:
            if (
                isinstance(node, ast.AnnAssign)
                and isinstance(node.target, ast.Name)
                and node.target.id
                in ("CANONICAL_SILVER_SCHEMA_JSON", "CANONICAL_GOLD_SCHEMA_JSON")
            ):
                extracted[node.target.id] = ast.literal_eval(node.value)

        self.assertEqual(extracted["CANONICAL_SILVER_SCHEMA_JSON"], silver_json)
        self.assertEqual(extracted["CANONICAL_GOLD_SCHEMA_JSON"], gold_json)

    def test_sample_csvs_match_merged_s1_02_acceptance_cases(self) -> None:
        acc = json.loads((SCHEMAS_DIR / "acceptance_cases.json").read_text(encoding="utf-8"))
        with (SAMPLE_DIR / "sample_silver.csv").open("r", encoding="utf-8", newline="") as f:
            silver_rows = list(csv.reader(f))[1:]
        with (SAMPLE_DIR / "sample_gold_merchant_totals.csv").open(
            "r", encoding="utf-8", newline=""
        ) as f:
            gold_rows = list(csv.reader(f))[1:]

        expected_silver = [
            [str(v) for v in case["expected_silver"]]
            for case in acc["cases"]
            if "expected_silver" in case
        ]
        expected_gold = [[str(v) for v in row] for row in acc["expected_gold"]]

        self.assertEqual(silver_rows, expected_silver)
        self.assertEqual(gold_rows, expected_gold)

    def test_s1_20_q1_q3_q4_reference_totals_on_sample(self) -> None:
        with (SAMPLE_DIR / "sample_silver.csv").open("r", encoding="utf-8", newline="") as f:
            silver = [
                SilverRow(
                    r["transaction_date"],
                    r["transaction_time"],
                    r["merchant_name"],
                    r["merchant_city"],
                    Decimal(r["amount_vnd"]),
                )
                for r in csv.DictReader(f)
            ]
        quarantine_events: list[PreFilterEvent] = []
        excluded = 0
        with (SAMPLE_DIR / "sample_quarantine_expected.csv").open(
            "r", encoding="utf-8", newline=""
        ) as f:
            for r in csv.DictReader(f):
                reason = r["expected_reason"].strip().upper()
                if reason in ("FRAUD", "POS_ERROR") and r["merchant_city"].strip():
                    quarantine_events.append(
                        PreFilterEvent(
                            r["merchant_name"].strip(), r["merchant_city"].strip(), reason
                        )
                    )
                else:
                    excluded += 1

        res = analyze_q1_q3_q4_python(
            silver,
            quarantine_events,
            excluded_malformed_count=excluded,
            min_tx_threshold=2,
        )
        self.assertEqual(res.excluded_malformed_count, 4)

        # Q1: Hour 6 leads with 5/8 = 62.5%, z >= 2.0
        by_hour = {r["hour_of_day"]: r for r in res.hourly_rows}
        self.assertEqual(len(res.hourly_rows), 24)
        self.assertEqual(by_hour[6]["transaction_count"], 5)
        self.assertEqual(by_hour[6]["total_amount_vnd"], Decimal("8120250"))
        self.assertTrue(by_hour[6]["is_peak_hour"])
        self.assertTrue(by_hour[6]["is_abnormal_hour"])

        # Q3: Merchant ranking
        self.assertEqual(res.ranking_rows[0]["merchant_name"], "-727612092139916043")
        self.assertEqual(res.ranking_rows[0]["total_amount_vnd"], Decimal("7859500"))
        self.assertEqual(res.ranking_rows[-1]["merchant_name"], "2027553650310142703")

        # Q4: Baseline = 2 / 11 = 18.18%; ONLINE 1/2 = 50% (> 18.18%, meets min=2 -> ABNORMAL_REVIEW)
        self.assertEqual(res.baseline_fraud_rate_pct, Decimal("18.18"))
        cities = {r["merchant_city"]: r for r in res.fraud_city_rows}
        self.assertEqual(cities["ONLINE"]["review_status"], "ABNORMAL_REVIEW")
        self.assertEqual(cities["Monterey Park"]["review_status"], "NORMAL_SUFFICIENT_SAMPLE")
        self.assertEqual(cities["Mira Loma"]["review_status"], "INSUFFICIENT_SAMPLE")

    def test_scrum_33_q1_q3_q4_on_s2_01_synthetic_54_rows(self) -> None:
        s_rows, q_events, excluded = load_silver_and_quarantine_from_pos_csv(
            SAMPLE_DIR / "synthetic_pos_transactions.csv", fx_rate=Decimal("25000")
        )
        self.assertEqual(len(s_rows), 47)
        self.assertEqual(len(q_events), 7)  # 5 FRAUD + 2 POS_ERROR
        self.assertEqual(excluded, 0)

        res = analyze_q1_q3_q4_python(
            s_rows,
            q_events,
            excluded_malformed_count=excluded,
            anomaly_z_threshold=2.0,
            min_tx_threshold=20,
            fraud_rate_multiplier=1.0,
        )

        # Q1: Noon (hour 12) leads with 16 of 47 successes, across all 24 hours
        self.assertEqual(len(res.hourly_rows), 24)
        self.assertEqual(sum(int(r["transaction_count"]) for r in res.hourly_rows), 47)
        by_hour = {r["hour_of_day"]: r for r in res.hourly_rows}
        self.assertEqual(by_hour[12]["transaction_count"], 16)
        self.assertTrue(by_hour[12]["is_peak_hour"])
        self.assertTrue(by_hour[12]["is_abnormal_hour"])

        # Q3: Merchant 9001 leads by count (22), Merchant 9002 leads by net VND (63,375,000, 21 tx)
        by_merchant = {r["merchant_name"]: r for r in res.ranking_rows}
        self.assertEqual(by_merchant["9001"]["rank_by_count"], 1)
        self.assertEqual(by_merchant["9001"]["transaction_count"], 22)
        self.assertEqual(by_merchant["9001"]["total_amount_vnd"], Decimal("4750000"))

        self.assertEqual(by_merchant["9002"]["rank_by_amount"], 1)
        self.assertEqual(by_merchant["9002"]["transaction_count"], 21)
        self.assertEqual(by_merchant["9002"]["total_amount_vnd"], Decimal("63375000"))

        self.assertEqual(by_merchant["9003"]["transaction_count"], 4)
        self.assertEqual(by_merchant["9003"]["total_amount_vnd"], Decimal("1250000"))

        # Reconcile Q3 totals with Silver / Gold
        self.assertEqual(sum(int(r["transaction_count"]) for r in res.ranking_rows), 47)
        self.assertEqual(
            sum(Decimal(r["total_amount_vnd"]) for r in res.ranking_rows),
            Decimal("69375000"),
        )

        # Q4 (SCRUM-33 AC #2): baseline 5/54 = 9.26%, min_tx_threshold = 20
        # Seattle 4/26 = 15.38% -> ABNORMAL_REVIEW; Miami 0/23 = 0% -> NORMAL_SUFFICIENT_SAMPLE
        # Austin 1/1 = 100% and ONLINE 0/4 = 0% -> INSUFFICIENT_SAMPLE (NOT flagged abnormal!)
        self.assertEqual(res.baseline_fraud_rate_pct, Decimal("9.26"))
        cities = {r["merchant_city"]: r for r in res.fraud_city_rows}

        self.assertEqual(cities["Seattle"]["fraud_count"], 4)
        self.assertEqual(cities["Seattle"]["total_pre_filter_tx"], 26)
        self.assertEqual(cities["Seattle"]["fraud_rate_pct"], Decimal("15.38"))
        self.assertEqual(cities["Seattle"]["baseline_fraud_rate_pct"], Decimal("9.26"))
        self.assertTrue(cities["Seattle"]["meets_min_tx_threshold"])
        self.assertTrue(cities["Seattle"]["is_abnormal_fraud_rate"])
        self.assertEqual(cities["Seattle"]["review_status"], "ABNORMAL_REVIEW")

        self.assertEqual(cities["Miami"]["fraud_count"], 0)
        self.assertEqual(cities["Miami"]["pos_error_count"], 2)
        self.assertEqual(cities["Miami"]["total_pre_filter_tx"], 23)
        self.assertTrue(cities["Miami"]["meets_min_tx_threshold"])
        self.assertFalse(cities["Miami"]["is_abnormal_fraud_rate"])
        self.assertEqual(cities["Miami"]["review_status"], "NORMAL_SUFFICIENT_SAMPLE")

        # 1/1 group must be marked INSUFFICIENT_SAMPLE and NOT abnormal
        self.assertEqual(cities["Austin"]["fraud_count"], 1)
        self.assertEqual(cities["Austin"]["total_pre_filter_tx"], 1)
        self.assertEqual(cities["Austin"]["fraud_rate_pct"], Decimal("100.00"))
        self.assertFalse(cities["Austin"]["meets_min_tx_threshold"])
        self.assertFalse(cities["Austin"]["is_abnormal_fraud_rate"])
        self.assertEqual(cities["Austin"]["review_status"], "INSUFFICIENT_SAMPLE")

        self.assertEqual(cities["ONLINE"]["total_pre_filter_tx"], 4)
        self.assertEqual(cities["ONLINE"]["review_status"], "INSUFFICIENT_SAMPLE")

        # Verify idempotent CSV export
        with tempfile.TemporaryDirectory(prefix="s2_09_test_") as tmp:
            f1 = export_q1_q3_q4_local(res, tmp)
            b1 = {k: p.read_bytes() for k, p in f1.items()}
            f2 = export_q1_q3_q4_local(res, tmp)
            b2 = {k: p.read_bytes() for k, p in f2.items()}
            self.assertEqual(b1, b2)

    def test_q3_tie_handling_dense_rank(self) -> None:
        rows = [
            SilverRow("01/01/2027", "10:00:00", "M1", "Seattle", Decimal("500000")),
            SilverRow("01/01/2027", "10:05:00", "M1", "Seattle", Decimal("500000")),
            SilverRow("01/01/2027", "11:00:00", "M2", "Miami", Decimal("1000000")),
            SilverRow("01/01/2027", "12:00:00", "M3", "ONLINE", Decimal("200000")),
        ]
        res = analyze_q1_q3_q4_python(rows, (), min_tx_threshold=1)
        by_m = {r["merchant_name"]: r for r in res.ranking_rows}
        # M1 & M2 tie at 1,000,000 VND -> both rank_by_amount = 1; M3 gets rank 2 (dense_rank)
        self.assertEqual(by_m["M1"]["rank_by_amount"], 1)
        self.assertEqual(by_m["M2"]["rank_by_amount"], 1)
        self.assertEqual(by_m["M3"]["rank_by_amount"], 2)
        # M1 leads by count (2), M2 & M3 tie at count=1 -> both rank_by_count = 2
        self.assertEqual(by_m["M1"]["rank_by_count"], 1)
        self.assertEqual(by_m["M2"]["rank_by_count"], 2)
        self.assertEqual(by_m["M3"]["rank_by_count"], 2)


if __name__ == "__main__":
    unittest.main()
