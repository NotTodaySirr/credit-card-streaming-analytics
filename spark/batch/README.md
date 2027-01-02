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

### Optional Extended Analytics (`S1-20` / `SCRUM-33` — Q1, Q3, Q4)
Outputs separate CSVs under `${HDFS_GOLD_DIR}/analytics/` (`hourly_transactions.csv`, `merchant_ranking.csv`, `fraud_rate_by_city.csv`, `fraud_rate_by_merchant.csv`) without affecting `merchant_totals.csv`:
- **Q1 (`hourly_transactions.csv`):** Full `00–23` hour series with `z_score_count`, `is_peak_hour`, and `is_abnormal_hour` (`|z_score| >= --anomaly-z-threshold`, default `2.0`).
- **Q3 (`merchant_ranking.csv`):** `DENSE_RANK()` for `rank_by_amount` and `rank_by_count` plus share percentages.
- **Q4 (`fraud_rate_by_city.csv`, `fraud_rate_by_merchant.csv`):** Computes `baseline_fraud_rate_pct`, `rate_diff_vs_baseline_pp`, `meets_min_tx_threshold` (`--min-tx-threshold`, default `20`), `is_abnormal_fraud_rate` (`meets_min_tx_threshold` and `fraud_rate_pct > baseline * --fraud-rate-multiplier`), and `review_status` (`ABNORMAL_REVIEW` | `NORMAL_SUFFICIENT_SAMPLE` | `INSUFFICIENT_SAMPLE`) so `1/1` groups are never misclassified as abnormal fraud hotspots.

```bash
# Run offline unit tests on host (no PySpark required)
python -m unittest tests/test_s1_20_expected_math.py -v

# Run offline Python engine directly on S2-01 synthetic CSV (no PySpark required)
python spark/batch/extended_analytics.py \
  --engine python \
  --silver-path data/sample/synthetic_pos_transactions.csv \
  --silver-format pos_csv \
  --fx-rate 25000 \
  --min-tx-threshold 20 \
  --output-dir /tmp/analytics_s2_01

# Run S1-20 PySpark tests on sample data (in Spark container)
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master local[*] \
  /opt/tests/test_extended_analytics_s1_20.py

# Run S1-20 on live HDFS Silver + Quarantine (use --skip-q4 if Quarantine is not ready yet)
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/batch/extended_analytics.py --min-tx-threshold 20
```
