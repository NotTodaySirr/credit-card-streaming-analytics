"""S1-13 daily pipeline. Keep the Spark jobs in charge of data processing."""

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


def spark_job(task_id: str, application: str, master: str) -> BashOperator:
    """Resolve Connections at task execution and pass values as quoted arguments."""
    return BashOperator(
        task_id=task_id,
        bash_command=(
            'exec spark-submit --master "$JOB_MASTER" '
            '--conf "spark.driver.host=$SPARK_DRIVER_HOST" '
            '"$SPARK_APPS_DIR/$JOB_APPLICATION"'
        ),
        env={
            "JOB_APPLICATION": application,
            "JOB_MASTER": master,
            "HDFS_NAMENODE_URL": "{{ conn.odap_hdfs.host }}",
        },
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=False,
        retries=1,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=30),
    )


def refresh_powerbi_dataset(namenode_url: str) -> None:
    """S1-15 extension point for TV4, called only after a successful export."""
    gold_dir = os.environ["HDFS_GOLD_DIR"].strip("/")
    gold_uri = f"{namenode_url.rstrip('/')}/{gold_dir}/merchant_totals.csv"
    raise AirflowSkipException(
        f"Gold available at {gold_uri}. Power BI refresh is managed separately (S1-15)."
    )


with DAG(
    dag_id="credit_card_daily",
    start_date=pendulum.datetime(2024, 1, 1, tz=os.getenv("TZ", "Asia/Ho_Chi_Minh")),
    schedule=os.getenv("AIRFLOW_DAILY_CRON", "0 6 * * *"),
    catchup=False,
    max_active_runs=1,
    tags=["credit-card", "daily"],
) as dag:
    fetch_fx = spark_job(
        "fetch_fx_rate",
        "fx/fetch_fx_rate.py",
        os.getenv("SPARK_FX_MASTER", "local[1]"),
    )
    export_gold = spark_job(
        "run_spark_batch_gold_export",
        "batch/aggregate_merchant_totals.py",
        "{{ conn.odap_spark.host }}",
    )
    refresh = PythonOperator(
        task_id="refresh_powerbi_dataset",
        python_callable=refresh_powerbi_dataset,
        op_kwargs={"namenode_url": "{{ conn.odap_hdfs.host }}"},
    )

    fetch_fx >> export_gold >> refresh
