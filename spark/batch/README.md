# Spark Batch — Gold Merchant Totals (`S1-10` & `S1-12`)

- **Owner:** TV3 (`S1-10` supported by TV2; `S1-12` supported by TV1)
- **Contract:** `schemas/silver.schema.json` (Parquet input) → `schemas/gold.schema.json` (single UTF-8 CSV output at `${HDFS_GOLD_DIR}/merchant_totals.csv`)

## 1. Files

- `contracts.py` — Loads `silver.schema.json` / `gold.schema.json` from `schemas/` (with canonical S1-02 fallback).
- `aggregate_merchant_totals.py` — Main PySpark Batch CLI: validates `dd/MM/yyyy` dates and non-null keys, computes `SUM(amount_vnd)` (`decimal(38,0)`) and `COUNT(*)` (`long`) per `merchant_name` across `day`, `month`, `year`, verifies cross-grain reconciliation, and atomically writes a single UTF-8 CSV file.
- `generate_sample_silver_parquet.py` — Helper to convert `data/sample/sample_silver.csv` into typed Silver Parquet (`decimal(28,0)`) for testing.

## 2. Quick Run Commands (Docker `spark` + `hdfs` profiles)

### Start Spark (and HDFS if testing HDFS)
```bash
docker compose --profile hdfs --profile spark up -d
docker exec odap-namenode bash /opt/hadoop-scripts/init-hdfs.sh
```

### Run automated S1-10 PySpark test suite (local Parquet + idempotency + edge cases)
```bash
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master local[*] \
  /opt/tests/test_spark_batch_s1_10.py
```

### Run automated S1-10 test on Spark cluster including HDFS Parquet → Gold CSV round-trip
```bash
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/tests/test_spark_batch_s1_10.py --with-hdfs
```

### Production / Airflow CLI command (`S1-12` / `S1-13`)
Reads `${HDFS_NAMENODE_URL}${HDFS_SILVER_DIR}` (default `hdfs://namenode:9000/credit_card/silver`) and writes `${HDFS_NAMENODE_URL}${HDFS_GOLD_DIR}/merchant_totals.csv` (default `hdfs://namenode:9000/credit_card/gold/merchant_totals.csv`):
```bash
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/batch/aggregate_merchant_totals.py
```

### Optional Extended Analytics (`S1-20` — Q1, Q3, Q4)
Outputs separate CSVs under `${HDFS_GOLD_DIR}/analytics/` (`hourly_transactions.csv`, `merchant_ranking.csv`, `fraud_rate_by_city.csv`, `fraud_rate_by_merchant.csv`) without affecting `merchant_totals.csv`:
```bash
# Run S1-20 PySpark tests on sample data
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master local[*] \
  /opt/tests/test_extended_analytics_s1_20.py

# Run S1-20 on live HDFS Silver + Quarantine (use --skip-q4 if Quarantine is not ready yet)
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/batch/extended_analytics.py --min-tx-threshold 20
```
