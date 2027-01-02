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

### Sprint 2 analytics — `S2-05` (Q5) and `S2-07` (Q7, Q9)
- `q5_user_bursts.py` finds bursts of successful transactions per User in an admin-set window.
- `q7_q9_fraud_users.py` reports fraud by hour, city and merchant, and fraud and POS errors by User.

Both write separate CSVs under `${HDFS_GOLD_DIR}/analytics/`. Settings, commands and results are in [the S2-05 and S2-07 guide](../../docs/analytics-S2-05-S2-07.md).

### Sprint 2 Analytics — `SCRUM-30` (`S2-06`: Q2 & Q6) and `SCRUM-32` (`S2-08`: Q8)
Outputs separate UTF-8 CSVs under `${HDFS_GOLD_DIR}/analytics/` without modifying `merchant_totals.csv`:
- `q2_q6_city_large_analytics.py` → `q2_city_ranking.csv`, `q2_geo_coverage.csv`, `q6_large_summary.csv`, `q6_large_by_hour.csv`, `q6_large_by_city.csv`, `q6_large_by_hour_city.csv`
- `q8_weekday_weekend_analytics.py` → `q8_weekday_vs_weekend.csv`, `q8_comparison_summary.csv`

```bash
# Offline Python unit tests (no Docker cluster required)
python -m unittest tests/test_s2_06_q2_q6.py tests/test_s2_08_q8.py -v

# PySpark 3.5.4 parity test inside spark-master
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master local[*] \
  /opt/tests/test_spark_s2_06_s2_08.py

# Run on live HDFS Silver Parquet
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/batch/q2_q6_city_large_analytics.py --engine spark

docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/batch/q8_weekday_weekend_analytics.py --engine spark
```
