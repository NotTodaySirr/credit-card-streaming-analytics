"""Run S1-13 with real Airflow and Spark, isolated from production data and metadata."""

import csv
import json
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
SAMPLES = ROOT / "data/sample"


def configure_test(work: Path) -> None:
    # Set these before importing Airflow. Each run gets a new SQLite metadata DB.
    quote = work / "quote.xml"
    quote.write_text(
        '<ExrateList><DateTime>01/01/2020 12:00:00</DateTime>'
        '<Exrate CurrencyCode="USD" Transfer="25,920.00"/></ExrateList>',
        encoding="utf-8",
    )
    os.environ.update(
        AIRFLOW_HOME=str(work / "airflow"),
        AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=f"sqlite:///{work}/airflow.db",
        AIRFLOW__CORE__EXECUTOR="SequentialExecutor",
        AIRFLOW__CORE__LOAD_EXAMPLES="false",
        AIRFLOW_CONN_ODAP_SPARK=json.dumps({"conn_type": "spark", "host": "local[2]"}),
        AIRFLOW_CONN_ODAP_HDFS=json.dumps({"conn_type": "hdfs", "host": work.as_uri()}),
        SPARK_APPS_DIR=str(ROOT / "spark"),
        SPARK_DRIVER_HOST="localhost",
        SPARK_LOCAL_IP="127.0.0.1",
        SPARK_FX_MASTER="local[1]",
        HDFS_FX_DIR="/fx",
        HDFS_SILVER_DIR="/silver",
        HDFS_GOLD_DIR="/gold",
        VCB_FX_API_URL=quote.as_uri(),
        VCB_FX_SCRAPE_URL=(work / "missing.html").as_uri(),
    )


def read_rows(path: Path) -> list[list[str]]:
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.reader(stream))


def check_pipeline(work: Path) -> None:
    from airflow.models import DagBag
    from airflow.timetables.base import TimeRestriction

    bag = DagBag(dag_folder=str(ROOT / "airflow/dags"), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags["credit_card_daily"]
    assert not dag.catchup and dag.max_active_runs == 1
    assert dag.get_task("run_spark_batch_gold_export").upstream_task_ids == {"fetch_fx_rate"}
    assert dag.get_task("refresh_powerbi_dataset").upstream_task_ids == {"run_spark_batch_gold_export"}
    assert dag.timezone.name == "Asia/Ho_Chi_Minh"
    interval = dag.timetable.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=dag.start_date, latest=None, catchup=True),
    )
    local_time = interval.run_after.in_timezone(dag.timezone)
    assert (local_time.hour, local_time.minute) == (6, 0), local_time
    print(f"[S1-13] Schedule verified at {local_time:%H:%M %Z} ({dag.timezone.name})")

    subprocess.run(
        [
            "spark-submit", "--master", "local[1]",
            ROOT / "spark/batch/generate_sample_silver_parquet.py",
            "--csv-path", SAMPLES / "sample_silver.csv",
            "--output-path", work / "silver",
        ],
        check=True,
        cwd=work,
    )
    run = dag.test()
    states = {task.task_id: task.state for task in run.get_task_instances()}
    assert states == {
        "fetch_fx_rate": "success",
        "run_spark_batch_gold_export": "success",
        "refresh_powerbi_dataset": "skipped",
    }, states
    (quote,) = (work / "fx").glob("*.json")
    saved = json.loads(quote.read_text())
    assert saved["source"] == "api" and saved["rate"] == 25920
    rows = read_rows(work / "gold/merchant_totals.csv")
    assert rows == read_rows(SAMPLES / "sample_gold_merchant_totals.csv")
    print(f"[S1-13] PASS: FX saved, {len(rows) - 1} Gold rows match, refresh skipped")

    # Both sources unavailable, with no prior rate. Avoid the normal retry wait.
    os.environ["VCB_FX_API_URL"] = (work / "missing.xml").as_uri()
    os.environ["HDFS_FX_DIR"] = "/empty-cache"
    dag.get_task("fetch_fx_rate").retries = 0
    failed = dag.test()
    states = {task.task_id: task.state for task in failed.get_task_instances()}
    assert states == {
        "fetch_fx_rate": "failed",
        "run_spark_batch_gold_export": "upstream_failed",
        "refresh_powerbi_dataset": "upstream_failed",
    }, states
    print("[S1-13] PASS: missing FX blocked both export and refresh")


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        work = Path(directory)
        configure_test(work)
        subprocess.run(["airflow", "db", "migrate"], check=True)
        check_pipeline(work)
