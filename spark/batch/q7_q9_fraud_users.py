"""S2-07 / Q7 and Q9: fraud by hour and city, fraud and POS errors by User.

Rates use all valid attempts as the denominator, including rejected ones. Q9 reads both
original flags, so a fraud attempt with a POS error counts once under each flag.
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

RAW_FIELDS = "`Merchant City` string, `Time` string, `Errors?` string"


def percent(part: Column, whole: Column) -> Column:
    # Leave the cell blank for a zero denominator. ANSI mode would raise an error.
    return F.round(F.when(whole > 0, 100.0 * part / whole), 4)


def review(part: str, attempts: str, baseline: float, min_attempts: int) -> Column:
    """Same labels as Q4. Compare the exact rate, not the rounded one."""
    return (F.when(F.col(attempts) < min_attempts, "INSUFFICIENT_SAMPLE")
            .when(F.col(part) / F.col(attempts) > baseline, "ABNORMAL_REVIEW")
            .otherwise("NORMAL_SUFFICIENT_SAMPLE"))


def rejected_attempts(quarantine: DataFrame) -> DataFrame:
    """Valid attempts that Silver drops, with the fields of their original message."""
    raw = F.from_json(F.col("raw_value").cast("string"), RAW_FIELDS)
    return (quarantine.filter(F.col("reason").isin("FRAUD", "POS_ERROR"))
            .withColumn("raw", raw)
            .select(*tables.KEY, "reason",
                    F.trim(F.col("raw.`Time`")).alias("transaction_time"),
                    F.trim(F.col("raw.`Merchant City`")).alias("merchant_city"),
                    (F.trim(F.col("raw.`Errors?`")) != "").alias("has_error")))


def fraud_by_hour_city(silver: DataFrame, rejected: DataFrame) -> DataFrame:
    attempts = (
        silver.select("transaction_time", "merchant_city", F.lit(0).alias("fraud"))
        .unionByName(rejected.select("transaction_time", "merchant_city",
                                     (F.col("reason") == "FRAUD").cast("int").alias("fraud"))))
    return (attempts
            .groupBy(F.substring("transaction_time", 1, 2).cast("int").alias("hour_of_day"),
                     "merchant_city")
            .agg(F.count(F.lit(1)).alias("attempt_count"), F.sum("fraud").alias("fraud_count")))


def analyze_q7(cells: DataFrame, min_attempts: int) -> tuple[DataFrame, DataFrame]:
    """Return fraud per hour (always 24 rows) and per hour and city (observed cells only)."""
    total = cells.agg(F.sum("attempt_count").alias("attempts"),
                      F.sum("fraud_count").alias("fraud")).first()
    attempts, fraud = total["attempts"] or 0, total["fraud"] or 0
    baseline = fraud / attempts if attempts else 0.0

    def rates(frame: DataFrame, keys: list[str]) -> DataFrame:
        return frame.select(
            *keys, "attempt_count", "fraud_count",
            percent(F.col("fraud_count"), F.col("attempt_count")).alias("fraud_rate_pct"),
            percent(F.col("fraud_count"), F.lit(fraud)).alias("fraud_share_pct"),
            review("fraud_count", "attempt_count", baseline, min_attempts).alias("review_status"))

    hours = cells.sparkSession.range(24).select(F.col("id").cast("int").alias("hour_of_day"))
    by_hour = (hours.join(cells, "hour_of_day", "left").groupBy("hour_of_day")
               .agg(F.coalesce(F.sum("attempt_count"), F.lit(0)).alias("attempt_count"),
                    F.coalesce(F.sum("fraud_count"), F.lit(0)).alias("fraud_count")))
    return (
        rates(by_hour, ["hour_of_day"]).orderBy("hour_of_day"),
        rates(cells, ["hour_of_day", "merchant_city"]).orderBy(
            F.desc("fraud_count"), "hour_of_day", "merchant_city"),
    )


def analyze_q9(results: DataFrame, rejected: DataFrame,
               min_attempts: int) -> tuple[DataFrame, DataFrame]:
    """Return fraud and raw POS errors per User, and the totals with means per User."""
    joined = results.join(rejected.select(*tables.KEY, "has_error"), tables.KEY, "left")
    missing = joined.filter((F.col("result") != "SUCCESS") & F.col("has_error").isNull()).count()
    if missing:
        raise ValueError(f"{missing} failed results have no quarantine row. "
                         "Check that both paths come from the same S1-09 run.")
    fraud = (F.col("result") == "FRAUD").cast("int")
    error = F.coalesce(F.col("has_error"), F.lit(False)).cast("int")
    users = joined.groupBy("user_id").agg(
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

    summary = table.agg(
        F.count(F.lit(1)).alias("user_count"),
        F.lit(min_attempts).alias("min_attempts"),
        F.lit(attempts).alias("attempt_count"),
        F.lit(total["fraud_count"]).alias("fraud_count"),
        F.lit(total["raw_error_count"]).alias("raw_error_count"),
        F.round(F.avg("fraud_count"), 4).alias("mean_fraud_per_user"),
        F.round(F.avg("raw_error_count"), 4).alias("mean_error_per_user"),
        F.lit(round(100 * fraud_base, 4)).alias("baseline_fraud_rate_pct"),
        F.lit(round(100 * error_base, 4)).alias("baseline_error_rate_pct"),
        abnormal("fraud_status").alias("high_fraud_user_count"),
        abnormal("error_status").alias("high_error_user_count"))
    return table, summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--min-attempts", type=int,
                        default=os.getenv("FRAUD_MIN_ATTEMPTS") or "20",
                        help="Smaller groups are labelled INSUFFICIENT_SAMPLE")
    tables.add_common_arguments(parser)
    args = parser.parse_args(argv)
    if args.min_attempts < 1:
        parser.error("--min-attempts must be at least 1")
    return args


def run(spark, args: argparse.Namespace) -> dict[str, list]:
    source = tables.load_tables(spark, args)
    rejected = rejected_attempts(source.quarantine)
    cells = fraud_by_hour_city(source.silver, rejected)

    located = cells.agg(F.coalesce(F.sum("attempt_count"), F.lit(0))).first()[0]
    recorded = source.results.count()
    print(f"[S2-07] attempts with a location={located}, attempts with a User row={recorded}",
          flush=True)
    if located != recorded:
        print("[S2-07] WARNING: counts differ. S1-09 may be publishing a batch, or its "
              "checkpoint predates transaction_results and Q9 lacks those batches.", flush=True)

    by_hour, by_hour_city = analyze_q7(cells, args.min_attempts)
    by_user, summary = analyze_q9(tables.known_users(source.results), rejected, args.min_attempts)
    return {name: tables.publish_csv(spark, args.output_dir, name + ".csv", frame)
            for name, frame in (("q7_fraud_by_hour", by_hour),
                                ("q7_fraud_by_hour_city", by_hour_city),
                                ("q9_user_distribution", by_user),
                                ("q9_summary", summary))}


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
