import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pendulum
from airflow.timetables.base import TimeRestriction
from airflow.utils.types import DagRunType

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))

from cathay_daily import OUTPUT_DIR, cathay_daily_transactions as dag, delivery_day

info = dag.timetable.next_dagrun_info(
    last_automated_data_interval=None,
    restriction=TimeRestriction(earliest=dag.start_date, latest=None, catchup=True),
)
assert info.run_after.in_timezone("Asia/Taipei").to_iso8601_string() == "2026-06-01T00:30:00+08:00"

assert delivery_day({
    "dag_run": SimpleNamespace(conf={}, run_type=DagRunType.SCHEDULED),
    "data_interval_end": info.data_interval.end,
}) == "2026-06-01"

for n in range(1, 6):
    day = pendulum.datetime(2026, 6, n, 0, 30, tz="Asia/Taipei")
    run = dag.test(execution_date=day, run_conf={"delivery_date": day.to_date_string()})
    assert run.state == ("success" if n <= 3 else "failed"), (day, run.state)

assert (OUTPUT_DIR / "daily_success.csv").read_text(encoding="utf-8").splitlines() == [
    "transaction_date,transaction_count,total_amount",
    "2026-06-01,6,3050.00",
    "2026-06-02,2,1900.00",
    "2026-06-03,3,2600.00",
]

alerts = [json.loads(line) for line in (OUTPUT_DIR / "alerts.jsonl").read_text(encoding="utf-8").splitlines()]
assert alerts[-2]["dag_id"] == "cathay_daily_transactions"
assert alerts[-2]["task_id"] == "validate_input"
assert alerts[-2]["delivery_date"] == "2026-06-04"
assert "no data rows" in alerts[-2]["error"]

assert alerts[-1]["dag_id"] == "cathay_daily_transactions"
assert alerts[-1]["task_id"] == "validate_input"
assert alerts[-1]["delivery_date"] == "2026-06-05"
assert "< 50" in alerts[-1]["error"]

print("Smoke test passed.")
