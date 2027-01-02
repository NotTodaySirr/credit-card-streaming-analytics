"""S2-07 / Q7 and Q9: fraud by hour, city and merchant, fraud and POS errors by User.

Rates use all valid attempts as the denominator, including rejected ones. Both questions
read the two independent flags, so a fraud attempt with a POS error counts under each flag.
Writes q7_*.csv and q9_*.csv under ${HDFS_GOLD_DIR}/analytics.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

import transaction_tables as tables  # noqa: E402


def percent(part: Column, whole: Column) -> Column:
    # Leave the cell blank for a zero denominator. ANSI mode would raise an error.
    return F.round(F.when(whole > 0, 100.0 * part / whole), 4)


def review(part: str, attempts: str, baseline: float, min_attempts: int) -> Column:
    """Same labels as Q4. Compare the exact rate, not the rounded one."""
    return (F.when(F.col(attempts) < min_attempts, "INSUFFICIENT_SAMPLE")
            .when(F.col(part) / F.col(attempts) > baseline, "ABNORMAL_REVIEW")
            .otherwise("NORMAL_SUFFICIENT_SAMPLE"))


def require_flags(results: DataFrame) -> DataFrame:
    """Files written before the flags existed read as null. Counting them would hide fraud."""
    old = results.filter(F.col("is_fraud").isNull() | F.col("has_pos_error").isNull()
                         | F.col("merchant_name").isNull()).count()
    if old:
        raise ValueError(f"{old} transaction_results rows have no flags or merchant. They predate "
                         "the current schema. Replay the topic into new output directories "
                         "with a new checkpoint.")
    return results


def analyze_q7(results: DataFrame, min_attempts: int) -> dict[str, DataFrame]:
    """Fraud per hour (always 24 rows), per merchant, and per hour with city or merchant."""
    attempts = results.select(
        F.substring("transaction_time", 1, 2).cast("int").alias("hour_of_day"),
        "merchant_city", "merchant_name", F.col("is_fraud").cast("int").alias("fraud"))
    counts = [F.count("fraud").alias("attempt_count"),
              F.coalesce(F.sum("fraud"), F.lit(0)).alias("fraud_count")]
    total = attempts.agg(*counts).first()
    fraud = total["fraud_count"]
    baseline = fraud / total["attempt_count"] if total["attempt_count"] else 0.0

    def rates(frame: DataFrame, keys: list[str], extra: tuple[Column, ...] = ()) -> DataFrame:
        return frame.groupBy(*keys).agg(*extra, *counts).select(
            "*",
            percent(F.col("fraud_count"), F.col("attempt_count")).alias("fraud_rate_pct"),
            percent(F.col("fraud_count"), F.lit(fraud)).alias("fraud_share_pct"),
            review("fraud_count", "attempt_count", baseline, min_attempts).alias("review_status"))

    hours = results.sparkSession.range(24).select(F.col("id").cast("int").alias("hour_of_day"))
    most_fraud = F.desc("fraud_count")
    # A merchant ID can appear in several cities, so report how many instead of picking one.
    cities = (F.countDistinct("merchant_city").alias("city_count"),)
    return {
        "q7_fraud_by_hour": rates(hours.join(attempts, "hour_of_day", "left"),
                                  ["hour_of_day"]).orderBy("hour_of_day"),
        "q7_fraud_by_hour_city": rates(attempts, ["hour_of_day", "merchant_city"]).orderBy(
            most_fraud, "hour_of_day", "merchant_city"),
        "q7_fraud_by_merchant": rates(attempts, ["merchant_name"], cities).orderBy(
            most_fraud, F.desc("fraud_rate_pct"), "merchant_name"),
        "q7_fraud_by_hour_merchant": rates(attempts, ["hour_of_day", "merchant_name"]).orderBy(
            most_fraud, "hour_of_day", "merchant_name"),
    }


def analyze_q9(results: DataFrame, min_attempts: int) -> tuple[DataFrame, DataFrame]:
    """Return fraud and raw POS errors per User, and a one-row summary.

    The summary has two different averages of a rate:
    - overall_*_rate_pct = all flagged attempts / all attempts. Busy Users weigh more.
      This is the baseline behind fraud_status and error_status.
    - mean_user_*_rate_pct = mean of each User's own rate. Every User weighs the same.
    """
    fraud, error = F.col("is_fraud").cast("int"), F.col("has_pos_error").cast("int")
    users = results.groupBy("user_id").agg(
        F.count(F.lit(1)).alias("attempt_count"),
        F.sum((F.col("result") == "SUCCESS").cast("int")).alias("success_count"),
        F.sum(fraud).alias("fraud_count"),
        F.sum(error).alias("raw_error_count"),
        F.sum(fraud * error).alias("fraud_and_error_count"))
    total = users.agg(*(F.coalesce(F.sum(c), F.lit(0)).alias(c)
                        for c in ("attempt_count", "fraud_count", "raw_error_count"))).first()
    attempts = total["attempt_count"]
    fraud_base = total["fraud_count"] / attempts if attempts else 0.0
    error_base = total["raw_error_count"] / attempts if attempts else 0.0

    table = (users
             .withColumn("fraud_rate_pct", percent(F.col("fraud_count"), F.col("attempt_count")))
             .withColumn("error_rate_pct",
                         percent(F.col("raw_error_count"), F.col("attempt_count")))
             .withColumn("fraud_status",
                         review("fraud_count", "attempt_count", fraud_base, min_attempts))
             .withColumn("error_status",
                         review("raw_error_count", "attempt_count", error_base, min_attempts))
             .orderBy(F.desc("error_rate_pct"), F.desc("raw_error_count"), "user_id"))

    def abnormal(column: str) -> Column:
        return F.count(F.when(F.col(column) == "ABNORMAL_REVIEW", 1))

    def mean_rate(part: str) -> Column:
        # Average the exact rates, not the rounded column.
        return F.round(F.avg(100.0 * F.col(part) / F.col("attempt_count")), 4)

    summary = table.agg(
        F.count(F.lit(1)).alias("user_count"),
        F.lit(min_attempts).alias("min_attempts"),
        F.lit(attempts).alias("attempt_count"),
        F.lit(total["fraud_count"]).alias("fraud_count"),
        F.lit(total["raw_error_count"]).alias("raw_error_count"),
        F.round(F.avg("fraud_count"), 4).alias("mean_fraud_per_user"),
        F.round(F.avg("raw_error_count"), 4).alias("mean_error_per_user"),
        F.lit(round(100 * fraud_base, 4)).alias("overall_fraud_rate_pct"),
        F.lit(round(100 * error_base, 4)).alias("overall_error_rate_pct"),
        mean_rate("fraud_count").alias("mean_user_fraud_rate_pct"),
        mean_rate("raw_error_count").alias("mean_user_error_rate_pct"),
        abnormal("fraud_status").alias("high_fraud_user_count"),
        abnormal("error_status").alias("high_error_user_count"))
    return table, summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--min-attempts",
                        type=tables.whole_number("FRAUD_MIN_ATTEMPTS", 1, 1_000_000),
                        default=os.getenv("FRAUD_MIN_ATTEMPTS") or "20",
                        help="Smaller groups are labelled INSUFFICIENT_SAMPLE")
    tables.add_common_arguments(parser)
    return parser.parse_args(argv)


def run(spark, args: argparse.Namespace) -> dict[str, list]:
    results = require_flags(tables.load_results(spark, args))
    frames = analyze_q7(results, args.min_attempts)
    frames["q9_user_distribution"], frames["q9_summary"] = analyze_q9(
        tables.known_users(results), args.min_attempts)
    return {name: tables.publish_csv(spark, args.output_dir, name + ".csv", frame)
            for name, frame in frames.items()}


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = tables.open_session("HD10-S2-07-Q7-Q9-Fraud-Users")
    try:
        run(spark, args)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
