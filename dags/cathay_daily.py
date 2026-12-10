import json
import logging
import os
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.utils.types import DagRunType

import cathay_pipeline

LOG = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parents[1]
INPUT_DIR = ROOT / "sample_data"
OUTPUT_DIR = Path(os.getenv("CATHAY_OUTPUT_DIR", ROOT / "output"))


@dag(
    dag_id="cathay_daily_transactions",
    schedule=CronDataIntervalTimetable("30 0 * * *", timezone="Asia/Taipei"),
    start_date=pendulum.datetime(2026, 5, 31, 0, 30, tz="Asia/Taipei"),
    catchup=False,
    max_active_runs=1,
    params={
        "delivery_date": Param(
            None,
            type=["null", "string"],
            format="date",
            title="Delivery date",
            description="Sample delivery date, for example 2026-06-03.",
        ),
    },
)
def daily_pipeline():
    @task(retries=0, do_xcom_push=False, on_failure_callback=on_failure)
    def validate_and_publish():
        day = delivery_day(get_current_context())
        if not day:
            raise ValueError("Manual runs require delivery_date (YYYY-MM-DD)")
        cathay_pipeline.process(day, INPUT_DIR, OUTPUT_DIR)

    validate_and_publish()


def on_failure(context):
    data = {
        "at_utc": pendulum.now("UTC").to_iso8601_string(),
        "run_id": context["run_id"],
        "delivery_date": delivery_day(context),
        "error": str(context.get("exception", "task failed")),
    }
    line = json.dumps(data, ensure_ascii=False)
    LOG.error("CATHAY_ETL_ALERT %s", line)

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    with (OUTPUT_DIR / "alerts.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(line + "\n")


def delivery_day(context):
    run = context["dag_run"]
    if run.run_type == DagRunType.MANUAL:
        return (run.conf or {}).get("delivery_date")
    return context["data_interval_end"].in_timezone("Asia/Taipei").to_date_string()


cathay_daily_transactions = daily_pipeline()
