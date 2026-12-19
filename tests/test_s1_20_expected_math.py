"""Pure-Python verification tests for S1-02 <-> S1-03 alignment and S1-20 reference math.

Runs on host Python without requiring PySpark or Docker:
    python -m unittest tests/test_s1_20_expected_math.py -v
"""

from __future__ import annotations

import ast
import csv
import json
import math
import unittest
from collections import defaultdict
from pathlib import Path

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
            silver = list(csv.DictReader(f))
        with (SAMPLE_DIR / "sample_quarantine_expected.csv").open(
            "r", encoding="utf-8", newline=""
        ) as f:
            quarantine = list(csv.DictReader(f))

        # Q1: 24-hour distribution & z-score anomaly
        hourly_counts = {h: 0 for h in range(24)}
        hourly_amounts = {h: 0 for h in range(24)}
        for row in silver:
            hour = int(row["transaction_time"].split(":")[0])
            hourly_counts[hour] += 1
            hourly_amounts[hour] += int(row["amount_vnd"])

        mean_cnt = sum(hourly_counts.values()) / 24.0
        std_cnt = math.sqrt(sum((c - mean_cnt) ** 2 for c in hourly_counts.values()) / 24.0)
        z_hour_6 = (hourly_counts[6] - mean_cnt) / std_cnt

        self.assertEqual(hourly_counts[6], 5)
        self.assertEqual(hourly_amounts[6], 8_120_250)
        self.assertGreaterEqual(abs(z_hour_6), 2.0)

        # Q3: Merchant ranking
        m_totals: dict[str, list[int]] = defaultdict(lambda: [0, 0])
        for row in silver:
            m_totals[row["merchant_name"]][0] += int(row["amount_vnd"])
            m_totals[row["merchant_name"]][1] += 1
        ranked = sorted(m_totals.items(), key=lambda x: (-x[1][0], x[0]))
        self.assertEqual(ranked[0][0], "-727612092139916043")
        self.assertEqual(ranked[0][1], [7_859_500, 5])
        self.assertEqual(ranked[-1][0], "2027553650310142703")
        self.assertEqual(ranked[-1][1], [-2_475_000, 1])

        # Q4: Pre-filter fraud rate by city and merchant
        city_stats: dict[str, list[int]] = defaultdict(lambda: [0, 0])  # [fraud, total]
        for row in silver:
            city_stats[row["merchant_city"]][1] += 1
        excluded = 0
        for row in quarantine:
            reason = row["expected_reason"].strip().upper()
            if reason in ("FRAUD", "POS_ERROR") and row["merchant_city"].strip():
                city_stats[row["merchant_city"].strip()][1] += 1
                if reason == "FRAUD":
                    city_stats[row["merchant_city"].strip()][0] += 1
            else:
                excluded += 1

        self.assertEqual(excluded, 4)
        self.assertEqual(city_stats["ONLINE"], [1, 2])
        self.assertEqual(city_stats["Monterey Park"], [1, 6])
        self.assertAlmostEqual(100.0 * city_stats["ONLINE"][0] / city_stats["ONLINE"][1], 50.0)
        self.assertAlmostEqual(
            100.0 * city_stats["Monterey Park"][0] / city_stats["Monterey Park"][1],
            16.6666667,
            places=5,
        )


if __name__ == "__main__":
    unittest.main()
