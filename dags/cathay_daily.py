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
    task_args = {"retries": 0, "on_failure_callback": on_failure}

    @task(**task_args, do_xcom_push=False)
    def validate_input() -> None:
        cathay_pipeline.validate_file(cathay_pipeline.input_path(require_delivery_day(), INPUT_DIR))

    @task(**task_args)
    def stage_delivery() -> list[str]:
        return cathay_pipeline.stage_delivery(require_delivery_day(), INPUT_DIR, OUTPUT_DIR)

    @task(**task_args, do_xcom_push=False)
    def publish_summary(affected_dates: list[str]) -> None:
        cathay_pipeline.publish_summary(require_delivery_day(), affected_dates, OUTPUT_DIR)

    affected = stage_delivery()
    validate_input() >> affected
    publish_summary(affected)


def on_failure(context) -> None:
    day = delivery_day(context)
    ti = context.get("task_instance")
    logical_date = context.get("logical_date")
    data = {
        "at_utc": pendulum.now("UTC").to_iso8601_string(),
        "dag_id": context["dag"].dag_id if context.get("dag") else "cathay_daily_transactions",
        "task_id": ti.task_id if ti else None,
        "run_id": context.get("run_id"),
        "logical_date": logical_date.in_timezone("Asia/Taipei").to_iso8601_string() if logical_date else None,
        "delivery_date": day,
        "input_file": str(cathay_pipeline.input_path(day, INPUT_DIR).relative_to(ROOT)) if day else None,
        "try_number": ti.try_number if ti else None,
        "error": str(context.get("exception", "task failed")),
    }
    line = json.dumps(data, ensure_ascii=False)
    LOG.error("CATHAY_ETL_ALERT %s", line)

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    with (OUTPUT_DIR / "alerts.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(line + "\n")


def require_delivery_day() -> str:
    day = delivery_day(get_current_context())
    if not day:
        raise ValueError("Manual runs require delivery_date (YYYY-MM-DD)")
    return day


def delivery_day(context) -> str | None:
    run = context["dag_run"]
    if run.run_type == DagRunType.MANUAL:
        return (run.conf or {}).get("delivery_date")
    return context["data_interval_end"].in_timezone("Asia/Taipei").to_date_string()


cathay_daily_transactions = daily_pipeline()
