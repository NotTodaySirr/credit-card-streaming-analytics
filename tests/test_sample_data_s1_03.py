"""S1-03: Pure-Python verification tests for sample datasets and hand-calculated totals.

Run from repository root:
    python -m unittest tests/test_sample_data_s1_03.py -v
"""

from __future__ import annotations

import csv
import datetime as dt
import unittest
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLE_DIR = REPO_ROOT / "data" / "sample"

EXPECTED_POS_HEADERS = [
    "User",
    "Card",
    "Year",
    "Month",
    "Day",
    "Time",
    "Amount",
    "Use Chip",
    "Merchant Name",
    "Merchant City",
    "Merchant State",
    "Zip",
    "MCC",
    "Errors?",
    "Is Fraud?",
]

EXPECTED_SILVER_HEADERS = [
    "card",
    "transaction_date",
    "transaction_time",
    "merchant_name",
    "merchant_city",
    "amount_vnd",
]

EXPECTED_GOLD_HEADERS = [
    "period_grain",
    "period_start",
    "merchant_name",
    "total_amount_vnd",
    "transaction_count",
]

TEST_USD_VND_RATE = Decimal("25000")


def _load_csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames is not None
        return list(reader.fieldnames), list(reader)


class TestSampleDataS103(unittest.TestCase):
    def test_pos_sample_covers_required_cases(self) -> None:
        headers, rows = _load_csv_rows(SAMPLE_DIR / "sample_pos_transactions.csv")
        self.assertEqual(headers, EXPECTED_POS_HEADERS)
        self.assertEqual(len(rows), 13)

        # Verify quoted multi-reason POS error is preserved intact
        multi_error_rows = [
            r for r in rows if r["Errors?"] == "Bad PIN,Insufficient Balance"
        ]
        self.assertEqual(len(multi_error_rows), 1)

        # Verify at least one fraud, one POS error, one negative amount, and multiple dates/merchants
        fraud_rows = [r for r in rows if r["Is Fraud?"].strip().lower() == "yes"]
        self.assertGreaterEqual(len(fraud_rows), 2)
        negative_rows = [r for r in rows if r["Amount"].strip().startswith("$-")]
        self.assertGreaterEqual(len(negative_rows), 1)

    def test_silver_matches_valid_pos_rows_at_test_rate(self) -> None:
        _, pos_rows = _load_csv_rows(SAMPLE_DIR / "sample_pos_transactions.csv")
        silver_headers, silver_rows = _load_csv_rows(SAMPLE_DIR / "sample_silver.csv")
        self.assertEqual(silver_headers, EXPECTED_SILVER_HEADERS)
        self.assertEqual(len(silver_rows), 8)

        # Independently filter valid rows from sample_pos_transactions.csv
        recomputed_silver: list[dict[str, str]] = []
        for row in pos_rows:
            is_fraud = row["Is Fraud?"].strip().lower()
            errors = row["Errors?"].strip()
            if is_fraud != "no" or errors != "":
                continue
            try:
                tx_date = dt.date(
                    int(row["Year"].strip()),
                    int(row["Month"].strip()),
                    int(row["Day"].strip()),
                )
                amount_str = row["Amount"].strip().lstrip("$")
                amount_usd = Decimal(amount_str)
            except (ValueError, ArithmeticError):
                continue

            time_str = row["Time"].strip()
            if len(time_str) == 5:
                time_str = f"{time_str}:00"
            amount_vnd = (amount_usd * TEST_USD_VND_RATE).quantize(
                Decimal("1"), rounding=ROUND_HALF_UP
            )
            recomputed_silver.append(
                {
                    "card": row["Card"].strip(),
                    "transaction_date": tx_date.strftime("%d/%m/%Y"),
                    "transaction_time": time_str,
                    "merchant_name": row["Merchant Name"].strip(),
                    "merchant_city": row["Merchant City"].strip(),
                    "amount_vnd": str(int(amount_vnd)),
                }
            )

        self.assertEqual(silver_rows, recomputed_silver)

    def test_gold_matches_independent_silver_aggregation(self) -> None:
        _, silver_rows = _load_csv_rows(SAMPLE_DIR / "sample_silver.csv")
        gold_headers, gold_rows = _load_csv_rows(
            SAMPLE_DIR / "sample_gold_merchant_totals.csv"
        )
        self.assertEqual(gold_headers, EXPECTED_GOLD_HEADERS)
        self.assertEqual(len(gold_rows), 18)

        # Compute independent SUM / COUNT across day, month, year
        totals: dict[tuple[str, str, str], list[int]] = defaultdict(lambda: [0, 0])
        for row in silver_rows:
            tx_date = dt.datetime.strptime(row["transaction_date"], "%d/%m/%Y").date()
            merchant = row["merchant_name"]
            amount = int(row["amount_vnd"])

            for grain, period_start in (
                ("day", tx_date.strftime("%Y-%m-%d")),
                ("month", tx_date.replace(day=1).strftime("%Y-%m-%d")),
                ("year", tx_date.replace(month=1, day=1).strftime("%Y-%m-%d")),
            ):
                key = (grain, period_start, merchant)
                totals[key][0] += amount
                totals[key][1] += 1

        grain_order = {"day": 0, "month": 1, "year": 2}
        expected_gold = [
            {
                "period_grain": grain,
                "period_start": period_start,
                "merchant_name": merchant,
                "total_amount_vnd": str(total_amount),
                "transaction_count": str(tx_count),
            }
            for (grain, period_start, merchant), (total_amount, tx_count) in sorted(
                totals.items(),
                key=lambda item: (grain_order[item[0][0]], item[0][1], item[0][2]),
            )
        ]

        self.assertEqual(gold_rows, expected_gold)

        # Verify grand total reconciliation per grain
        expected_grain_rows = {"day": 7, "month": 6, "year": 5}
        for grain, expected_row_count in expected_grain_rows.items():
            grain_subset = [r for r in gold_rows if r["period_grain"] == grain]
            self.assertEqual(len(grain_subset), expected_row_count)
            self.assertEqual(
                sum(int(r["total_amount_vnd"]) for r in grain_subset),
                10_084_500,
            )
            self.assertEqual(
                sum(int(r["transaction_count"]) for r in grain_subset),
                8,
            )

    def test_quarantine_expected_breakdown(self) -> None:
        _, rows = _load_csv_rows(SAMPLE_DIR / "sample_quarantine_expected.csv")
        self.assertEqual(len(rows), 7)
        counts: dict[str, int] = defaultdict(int)
        for row in rows:
            counts[row["expected_reason"]] += 1
        self.assertEqual(
            dict(counts),
            {
                "FRAUD": 2,
                "POS_ERROR": 1,
                "INVALID_RECORD": 3,
                "MALFORMED_JSON": 1,
            },
        )


if __name__ == "__main__":
    unittest.main()
