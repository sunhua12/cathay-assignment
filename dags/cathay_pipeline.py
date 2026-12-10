import json
import logging
from datetime import date
from decimal import Decimal, InvalidOperation

import pandas as pd

LOG = logging.getLogger(__name__)


def process(delivery, input_dir, output_dir):
    rows = read_csv(input_dir / f"transactions_{date.fromisoformat(delivery):%Y%m%d}.csv")
    history = load_history(output_dir / "history.json")
    history[delivery] = rows

    summary = summarize_successful_transactions(history)
    save_results(output_dir, history, summary)

    LOG.info("Processed delivery %s (%d rows)", delivery, len(rows))


def read_csv(path):
    if path.stat().st_size < 50:
        raise ValueError(f"{path.name}: file size < 50 bytes")

    frame: pd.DataFrame = pd.read_csv(path, encoding="utf-8-sig", dtype=str, keep_default_na=False)
    frame = frame.apply(lambda col: col.str.strip())
    frame = frame.loc[frame.ne("").any(axis=1)].copy()

    if frame.empty:
        raise ValueError(f"{path.name}: no data rows")

    frame["transaction_date"] = pd.to_datetime(
        frame["transaction_time"].str.replace("/", "-", regex=False),
        format="ISO8601",
        errors="coerce",
    ).dt.strftime("%Y-%m-%d")
    frame["status"] = frame["status"].str.upper()

    if "currency" not in frame.columns:
        frame["currency"] = "TWD"
    frame["currency"] = frame["currency"].str.upper()

    frame["amount"] = frame["amount"].map(normalize_amount)
    usable = frame["transaction_id"].ne("") & frame["currency"].eq("TWD")
    frame = frame.loc[usable].dropna(subset=["transaction_date", "amount"])
    return frame[["transaction_id", "transaction_date", "amount", "status", "currency"]].to_dict("records")


def normalize_amount(value):
    try:
        amount = Decimal(value)
    except InvalidOperation:
        return None
    return str(amount) if amount.is_finite() else None


def load_history(path):
    if not path.exists():
        return {}
    history = json.loads(path.read_text(encoding="utf-8"))
    for delivery, batch in history.items():
        if isinstance(batch, dict):
            history[delivery] = [
                {
                    "transaction_id": transaction_id,
                    "transaction_date": transaction_date,
                    "amount": str(Decimal(amount) / 100) if isinstance(amount, int) else amount,
                    "status": status,
                    "currency": "TWD",
                }
                for transaction_id, transaction_date, amount, status in batch["rows"]
            ]
    return history


def summarize_successful_transactions(history) -> pd.DataFrame:
    frame = pd.DataFrame(
        [row for day in sorted(history) for row in history[day]],
        columns=["transaction_id", "transaction_date", "amount", "status", "currency"],
    )
    frame = frame.drop_duplicates(subset="transaction_id", keep="last")
    frame = frame.loc[frame["status"].eq("SUCCESS") & frame["currency"].eq("TWD")].copy()
    frame["amount"] = frame["amount"].map(Decimal)

    summary = frame.groupby("transaction_date", as_index=False).agg(
        transaction_count=("amount", "size"),
        total_amount=("amount", "sum"),
    )
    summary["total_amount"] = summary["total_amount"].map("{:.2f}".format)
    return summary


def save_results(output_dir, history, summary):
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "history.json").write_text(json.dumps(history, ensure_ascii=False), encoding="utf-8")
    summary.to_csv(output_dir / "daily_success.csv", index=False, lineterminator="\n")
