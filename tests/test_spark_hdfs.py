"""S1-06: Smoke test verifying PySpark can write to and read from HDFS.

Run inside the spark-master container:
    docker exec odap-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      /opt/tests/test_spark_hdfs.py
"""

from __future__ import annotations

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> int:
    namenode_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000").rstrip("/")
    base_dir = os.getenv("HDFS_BASE_DIR", "/credit_card").rstrip("/")

    silver_test_path = f"{namenode_url}{base_dir}/silver/_smoke_test_parquet"
    gold_test_path = f"{namenode_url}{base_dir}/gold/_smoke_test_csv"

    spark = (
        SparkSession.builder.appName("S1-06-HDFS-ReadWrite-SmokeTest")
        .config("spark.hadoop.fs.defaultFS", namenode_url)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        sample_rows = [
            ("0", "14/12/2026", "09:15:00", "Smoke Test Coffee", "Ho Chi Minh", 1250000.0),
            ("1", "14/12/2026", "10:30:00", "Smoke Test Market", "Ho Chi Minh", 5000000.0),
        ]
        columns = [
            "card",
            "tx_date",
            "tx_time",
            "merchant_name",
            "merchant_city",
            "amount_vnd",
        ]
        df = spark.createDataFrame(sample_rows, schema=columns)

        # 1. Parquet round-trip in Silver
        print(f"[S1-06] Writing Parquet to {silver_test_path} ...")
        df.write.mode("overwrite").parquet(silver_test_path)
        silver_read = spark.read.parquet(silver_test_path)
        silver_count = silver_read.count()
        silver_sum = silver_read.agg(F.sum("amount_vnd")).first()[0]
        assert silver_count == 2, f"Expected 2 silver rows, got {silver_count}"
        assert abs(silver_sum - 6250000.0) < 1e-6, f"Expected 6250000.0, got {silver_sum}"
        print(f"[S1-06] Silver Parquet OK: count={silver_count}, sum_vnd={silver_sum:,.0f}")

        # 2. UTF-8 CSV with header round-trip in Gold
        print(f"[S1-06] Writing UTF-8 CSV to {gold_test_path} ...")
        df.coalesce(1).write.mode("overwrite").option("header", "true").option(
            "encoding", "UTF-8"
        ).csv(gold_test_path)
        gold_read = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .option("encoding", "UTF-8")
            .csv(gold_test_path)
        )
        gold_count = gold_read.count()
        assert gold_count == 2, f"Expected 2 gold rows, got {gold_count}"
        print(f"[S1-06] Gold CSV OK: count={gold_count}")

        # 3. Clean up temporary smoke-test paths using Hadoop FileSystem API
        jvm = spark._jvm
        hadoop_conf = spark._jsc.hadoopConfiguration()
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(
            jvm.java.net.URI(namenode_url), hadoop_conf
        )
        for p in (silver_test_path, gold_test_path):
            fs.delete(jvm.org.apache.hadoop.fs.Path(p), True)
        print("[S1-06] Cleaned up temporary smoke-test directories.")
        print("[S1-06] PASS: Spark successfully wrote to and read from HDFS.")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
