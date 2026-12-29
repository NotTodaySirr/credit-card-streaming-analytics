# S1-13 daily pipeline

`credit_card_daily` runs at **06:00 Asia/Ho_Chi_Minh**. The hour before the
tentative 07:00 Power BI schedule is a buffer. A late or failed export cannot
prevent an independent refresh in Power BI Service.

1. `fetch_fx_rate` runs the [FX job](../spark/fx/README.md) on one local Spark
   thread. It writes the current processing day's quote to HDFS. If both sources
   fail, the job needs a valid cached quote to continue.
2. `run_spark_batch_gold_export` submits the [batch job](../spark/batch/README.md)
   to the Spark cluster. It reconciles all Silver Parquet by transaction date
   and replaces `$HDFS_GOLD_DIR/merchant_totals.csv`. Silver already contains VND.
3. `refresh_powerbi_dataset` logs the Gold URI and reports **skipped**.
   TV4 can implement S1-15 in that callable in [the DAG](dags/credit_card_daily.py).
   No Power BI credentials or API calls are required for S1-13.

Each Spark task has a 30-minute timeout and retries once after two minutes.
A final failure blocks all downstream work. A single active run protects the
shared CSV. Catchup is disabled because FX uses today's quote.

## Run with HDFS

From the repository root, configure `.env` as described in the [project setup](../README.md).
Keep `TZ=Asia/Ho_Chi_Minh`. Override `AIRFLOW_DAILY_CRON` or `SPARK_FX_MASTER`
in `.env` if needed and recreate the Airflow services after changes.

```sh
docker compose --profile hdfs --profile spark --profile airflow up -d --build
docker compose exec namenode bash /opt/hadoop-scripts/init-hdfs.sh
docker compose exec airflow-scheduler airflow dags list-import-errors
```

On a fresh installation, [bootstrap FX](../spark/fx/README.md) before starting
[streaming](../spark/streaming/README.md). Wait for at least one Silver Parquet
file. An empty HDFS directory has no Parquet schema. Then enable the schedule
in the [Airflow UI](http://localhost:8081) or run the command below. Airflow
may immediately process the latest completed interval on activation.

```sh
docker compose exec airflow-scheduler airflow dags unpause credit_card_daily
```

Compose defines the Airflow Connections `odap_spark` and `odap_hdfs` from
`SPARK_MASTER_URL` and `HDFS_NAMENODE_URL`. Their host fields hold the full
internal URLs. Environment connections are resolved during task execution and
do not appear in the UI. The scheduler image includes Spark and Java because
LocalExecutor launches the drivers there. No Docker socket is needed.

## Isolated test

Run from the repository root with the default schedule. This uses the sample
Silver CSV, a local XML fixture, local Spark and a temporary SQLite database.
It needs no running services. The second run deliberately fails FX. Look for
both PASS lines in the [test output](../tests/S1-13-run.md).

```sh
docker compose --profile airflow build airflow-scheduler
docker compose --profile airflow run --rm --no-deps --entrypoint python -v ./tests:/opt/project/tests:ro -v ./data/sample:/opt/project/data/sample:ro -v ./airflow/dags:/opt/project/airflow/dags:ro airflow-scheduler /opt/project/tests/check_airflow_daily.py
```
