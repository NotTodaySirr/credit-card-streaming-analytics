"""S2-05 / Q5: bursts of successful transactions per User in an admin-set sliding window.

The admin sets Q5_WINDOW_MINUTES and Q5_MIN_TRANSACTIONS in .env, or passes the matching
options for one run. Overlapping qualifying windows of a User form one burst.
Writes q5_user_bursts.csv and q5_summary.csv under ${HDFS_GOLD_DIR}/analytics.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

import transaction_tables as tables  # noqa: E402


def find_bursts(results: DataFrame, window_seconds: int, min_transactions: int) -> DataFrame:
    """One row per burst. The window is closed: exactly window_seconds apart still counts."""
    when = F.to_timestamp(F.concat_ws(" ", "transaction_date", "transaction_time"),
                          "dd/MM/yyyy HH:mm:ss")
    ordered = Window.partitionBy("user_id").orderBy("second", *tables.KEY)
    trailing = (Window.partitionBy("user_id").orderBy("second")
                .rangeBetween(-window_seconds, Window.currentRow))

    marked = (
        results.filter(F.col("result") == "SUCCESS")
        .withColumn("second", F.unix_timestamp(when))
        # True when this row closes a window holding min_transactions rows.
        .withColumn("closes", F.coalesce(
            F.col("second") - F.lag("second", min_transactions - 1).over(ordered)
            <= window_seconds, F.lit(False)))
        .withColumn("in_window", F.count(F.lit(1)).over(trailing))
        # A row belongs to a burst if it lies inside any such window.
        .withColumn("member", F.max("closes").over(
            ordered.rowsBetween(Window.currentRow, min_transactions - 1)))
        # It continues a burst if one such window also covers the previous row.
        .withColumn("continues", F.max("closes").over(
            ordered.rowsBetween(Window.currentRow, min_transactions - 2)))
    )
    numbered = marked.filter("member").withColumn(
        "burst", F.sum(F.when(F.col("continues"), 0).otherwise(1)).over(ordered))
    return (
        numbered.groupBy("user_id", "burst")
        .agg(F.min("second").alias("first"), F.max("second").alias("last"),
             F.count(F.lit(1)).alias("transaction_count"),
             F.max("in_window").alias("max_transactions_in_window"),
             F.countDistinct("card").alias("card_count"))
        .orderBy("first", "user_id")
        .select(
            "user_id",
            F.from_unixtime("first", "yyyy-MM-dd HH:mm:ss").alias("burst_start"),
            F.from_unixtime("last", "yyyy-MM-dd HH:mm:ss").alias("burst_end"),
            (F.col("last") - F.col("first")).alias("duration_seconds"),
            "transaction_count", "max_transactions_in_window", "card_count")
    )


def bounded(low: int, high: int):
    def parse(text: str) -> int:
        value = int(text)
        if not low <= value <= high:
            raise argparse.ArgumentTypeError(f"expected {low} to {high}, got {value}")
        return value
    return parse


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    # argparse also validates string defaults, so a bad .env value stops the job.
    parser.add_argument("--window-minutes", type=bounded(1, 1440),
                        default=os.getenv("Q5_WINDOW_MINUTES") or "5")
    parser.add_argument("--min-transactions", type=bounded(2, 1000),
                        default=os.getenv("Q5_MIN_TRANSACTIONS") or "3")
    tables.add_common_arguments(parser)
    return parser.parse_args(argv)


def run(spark, args: argparse.Namespace) -> list:
    source = tables.known_users(tables.load_tables(spark, args).results)
    print(f"[S2-05] window={args.window_minutes} min, "
          f"threshold={args.min_transactions} successful transactions per User", flush=True)
    bursts = find_bursts(source, args.window_minutes * 60, args.min_transactions)
    rows = tables.publish_csv(spark, args.output_dir, "q5_user_bursts.csv", bursts)
    flagged = bursts.agg(
        F.countDistinct("user_id").alias("flagged_user_count"),
        F.count(F.lit(1)).alias("burst_count"),
        F.coalesce(F.sum("transaction_count"), F.lit(0)).alias("burst_transaction_count"))
    summary = (
        source.filter(F.col("result") == "SUCCESS")
        .agg(F.countDistinct("user_id").alias("user_count"),
             F.count(F.lit(1)).alias("successful_transaction_count"))
        .crossJoin(flagged)
        .select(F.lit(args.window_minutes).alias("window_minutes"),
                F.lit(args.min_transactions).alias("min_transactions"), "*"))
    tables.publish_csv(spark, args.output_dir, "q5_summary.csv", summary)
    return rows


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = tables.open_session("HD10-S2-05-Q5-User-Bursts")
    try:
        run(spark, args)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
