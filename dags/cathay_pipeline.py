import json
import logging
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pandas as pd

LOG = logging.getLogger(__name__)
RECORD_COLUMNS = ["transaction_id", "transaction_date", "amount", "status", "currency"]
SUMMARY_COLUMNS = ["transaction_date", "transaction_count", "total_amount"]


def process(delivery: str, input_dir: Path, output_dir: Path) -> None:
    validate_file(input_path(delivery, input_dir))
    affected_dates = stage_delivery(delivery, input_dir, output_dir)
    publish_summary(delivery, affected_dates, output_dir)


def validate_file(path: Path) -> None:
    if not path.exists():
        raise FileNotFoundError(f"{path.name}: file not found")
    if (size := path.stat().st_size) < 50:
        raise ValueError(f"{path.name}: {size} bytes (< 50)")

    frame = pd.read_csv(path, encoding="utf-8-sig", dtype=str, keep_default_na=False)
    if frame.empty or not frame.apply(lambda col: col.str.strip()).ne("").any(axis=1).any():
        raise ValueError(f"{path.name}: no data rows")


def stage_delivery(delivery: str, input_dir: Path, output_dir: Path) -> list[str]:
    rows = read_csv(input_path(delivery, input_dir))
    history_path = output_dir / "history.json"
    history = load_history(history_path)
    history[delivery] = rows

    output_dir.mkdir(parents=True, exist_ok=True)
    history_path.write_text(json.dumps(history, ensure_ascii=False), encoding="utf-8")
    LOG.info("Staged delivery %s (%d usable rows)", delivery, len(rows))
    return sorted({row["transaction_date"] for row in rows})


def publish_summary(delivery: str, affected_dates: list[str], output_dir: Path) -> list[str]:
    history = load_history(output_dir / "history.json")
    frame = pd.DataFrame(
        [row for day in sorted(history) for row in history[day]],
        columns=RECORD_COLUMNS,
    ).drop_duplicates(subset="transaction_id", keep="last")

    summary_path = output_dir / "daily_success.csv"
    existing = (
        pd.read_csv(summary_path, dtype={"transaction_date": str, "transaction_count": int, "total_amount": str})
        if summary_path.exists()
        else pd.DataFrame(columns=SUMMARY_COLUMNS)
    )

    known_dates = sorted(set(frame["transaction_date"]).union(existing["transaction_date"]))
    anchor = max(affected_dates) if affected_dates else delivery
    target_dates = sorted(set(affected_dates).union([day for day in known_dates if day < anchor][-2:]))

    recalc = frame.loc[
        frame["transaction_date"].isin(target_dates)
        & frame["status"].eq("SUCCESS")
        & frame["currency"].eq("TWD")
    ].copy()

    if recalc.empty:
        updated = pd.DataFrame(columns=SUMMARY_COLUMNS)
    else:
        recalc["amount"] = recalc["amount"].map(Decimal)
        updated = recalc.groupby("transaction_date", as_index=False).agg(
            transaction_count=("amount", "size"),
            total_amount=("amount", "sum"),
        )
        updated["total_amount"] = updated["total_amount"].map("{:.2f}".format)

    preserved = existing.loc[~existing["transaction_date"].isin(target_dates)]
    frames = [df for df in (preserved, updated) if not df.empty]
    result = (
        pd.concat(frames, ignore_index=True).sort_values("transaction_date")
        if frames
        else pd.DataFrame(columns=SUMMARY_COLUMNS)
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    result.to_csv(summary_path, index=False, lineterminator="\n")
    LOG.info("Published summary for %s (recalculated: %s)", delivery, target_dates)
    return target_dates


def input_path(delivery: str, input_dir: Path) -> Path:
    return input_dir / f"transactions_{date.fromisoformat(delivery):%Y%m%d}.csv"


def read_csv(path: Path) -> list[dict[str, str]]:
    frame: pd.DataFrame = pd.read_csv(path, encoding="utf-8-sig", dtype=str, keep_default_na=False)
    frame = frame.apply(lambda col: col.str.strip())
    frame = frame.loc[frame.ne("").any(axis=1)].copy()

    frame["transaction_date"] = pd.to_datetime(
        frame["transaction_time"].str.replace("/", "-", regex=False),
        format="ISO8601",
        errors="coerce",
    ).dt.strftime("%Y-%m-%d")
    frame["status"] = frame["status"].str.upper()
    frame["currency"] = frame["currency"].str.upper() if "currency" in frame.columns else "TWD"
    frame["amount"] = frame["amount"].map(normalize_amount)

    usable = frame["transaction_id"].ne("") & frame["currency"].eq("TWD")
    frame = frame.loc[usable].dropna(subset=["transaction_date", "amount"])
    return frame[RECORD_COLUMNS].to_dict("records")


def normalize_amount(value: str) -> str | None:
    try:
        amount = Decimal(value)
    except InvalidOperation:
        return None
    return str(amount) if amount.is_finite() else None


def load_history(path: Path) -> dict[str, list[dict[str, str]]]:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
