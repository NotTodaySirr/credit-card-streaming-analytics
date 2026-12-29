# S1-13 verification log

## Docker cluster verification · 2026-12-29

**PASS** for both the scheduled `credit_card_daily` run and a manual rerun.
Airflow 2.10.4 ran with
Python 3.11, LocalExecutor and a temporary PostgreSQL 16 database. Spark 3.5.4
used Java 11 and a standalone worker with two cores. HDFS 3.3.6 reported one
live DataNode. All times below are in Asia/Ho_Chi_Minh (UTC+7).

The scheduler picked up the interval ending at 06:00 when it started later
that morning. PostgreSQL recorded `scheduled__2026-12-27T23:00:00+00:00`
from 10:37:01 to 10:38:01 (60.70 seconds). The run ID uses the interval start in UTC.

| Task | State | Attempts | Evidence |
| --- | --- | ---: | --- |
| `fetch_fx_rate` | success | 1 | HDFS contained the 2026-12-29 Vietcombank API quote of 25,790 VND per USD. |
| `run_spark_batch_gold_export` | success | 1 | Spark master reported `app-20261229103723-0000` as FINISHED. The worker ran executor 0 with two cores. |
| `refresh_powerbi_dataset` | skipped | 1 | Logged the exported URI. No Power BI API request was made, as intended for S1-13. |

The test converted [8 sample Silver rows](../data/sample/sample_silver.csv)
to Parquet under `hdfs://namenode:9000/tmp/s113-c2t0m0scr/silver`. The FX and
Gold tasks wrote to sibling directories under the same test root. The sample
already contains VND amounts, so the live exchange rate did not change them.

Reading `gold/merchant_totals.csv` directly with `hdfs dfs -cat` and comparing
parsed CSV fields verified the header and every ordered row against
[`sample_gold_merchant_totals.csv`](../data/sample/sample_gold_merchant_totals.csv).

```text
[batch] Reconciliation OK | silver_count=8 | silver_sum_vnd=10,084,500 | gold_rows(day=7, month=6, year=5)
PASS header + 18 ordered Gold rows
```

**Rerun check.** The manual run `s113-c2t0m0scr-repeat` finished in 49.91
seconds at 10:39:07. Spark application `app-20261229103838-0001` finished
on two cores. Both Spark tasks succeeded on their first attempt and the
refresh hook was skipped again. HDFS still had one 905-byte Gold CSV.
The second comparison matched the same 18 ordered rows. Day, month and year
each reconciled to 8 transactions and 10,084,500 VND.

The first image build logged `ps: command not found` in Spark's startup script.
The [scheduler image](../infra/airflow/Dockerfile) now installs `procps` and
switches back to the Airflow user. The rebuild and DAG import checks passed.

## Local verification · 2026-12-29

Run in Ubuntu on WSL with Airflow 2.10.4, Python 3.12, Spark
3.5.4, Java 17 and a temporary SQLite database. The test uses local Spark,
a Vietcombank XML fixture and temporary files through Hadoop's local filesystem.
It does not contact Vietcombank, HDFS or Power BI.

### DAG integration

Run `python tests/check_airflow_daily.py` in a Linux environment with Airflow and
`spark-submit` on PATH, or follow the [container instructions](../airflow/README.md).
Selected log lines from the two runs follow.

```text
[S1-13] Schedule verified at 06:00 +07 (Asia/Ho_Chi_Minh)
[2026-12-29 10:17:42,898] {subprocess.py:106} INFO - INFO:root:Saved {"currency": "USD/VND", "processing_date": "2026-12-29", "effective_date": "2020-01-01", "rate": 25920.0, "source": "api"}
[2026-12-29 10:18:12,159] {subprocess.py:106} INFO - [batch] Reconciliation OK | silver_count=8 | silver_sum_vnd=10,084,500 | gold_rows(day=7, month=6, year=5)
[S1-13] PASS: FX saved, 18 Gold rows match, refresh skipped
[2026-12-29 10:18:22,245] {subprocess.py:106} INFO - RuntimeError: API and scrape failed. No valid USD/VND cache. Stop processing.
[S1-13] PASS: missing FX blocked both export and refresh
```

The first run compared the entire CSV, including the header, against
[`sample_gold_merchant_totals.csv`](../data/sample/sample_gold_merchant_totals.csv).
The second disabled retries for the test and verified both dependent tasks
ended in `upstream_failed`.

### Scheduler verification

With the same isolated inputs and the DAG enabled on creation, a fresh
`airflow scheduler -s -n 20` process created one run. The scheduler started
after the scheduled time and processed the latest completed interval.
Its end was 2026-12-28 23:00 UTC, or **2026-12-29 06:00 Vietnam time**.
The actual run started at 10:19:38 Vietnam time and took 67.48 seconds.

```text
[('scheduled', '2026-12-28 23:00:00.000000', 'success')]
[('fetch_fx_rate', 'success'), ('refresh_powerbi_dataset', 'skipped'), ('run_spark_batch_gold_export', 'success')]
PASS scheduled run with matching Gold
```

Compose configuration and both Connection URL overrides passed validation.
