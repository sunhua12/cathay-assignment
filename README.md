# Airflow 每日成功交易彙總

DAG `cathay_daily_transactions` 每天台北時間 00:30 讀取當日交付的 `transactions_YYYYMMDD.csv`，依交易日期彙總成功交易。

## 環境與驗證

使用 Python 3.11、Airflow 2.11.0 與 pandas 2.1.4。請將題目提供的 5 個 CSV 直接放在專案根目錄的 `sample_data/`，再執行：

```sh
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install apache-airflow==2.11.0 pandas==2.1.4 \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.11.txt

export AIRFLOW_HOME="$(mktemp -d)"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export CATHAY_OUTPUT_DIR="$AIRFLOW_HOME/output"
airflow db migrate
python scripts/airflow_smoke.py
cat "$CATHAY_OUTPUT_DIR/daily_success.csv"
cat "$CATHAY_OUTPUT_DIR/alerts.jsonl"
```

`daily_success.csv` 的預期結果：

| transaction_date | transaction_count | total_amount（TWD） |
|---|---:|---:|
| 2026-06-01 | 6 | 3050.00 |
| 2026-06-02 | 2 | 1900.00 |
| 2026-06-03 | 3 | 2600.00 |

檔案小於 50 bytes 或只有欄名時，DAG Run 會失敗並在 Airflow 日誌和 `alerts.jsonl` 記錄時間、Run ID、交付日及原因。樣本 06/04 與 06/05 分別驗證這兩種情況。

## 排程與回補

執行 `airflow scheduler`。等 DAG 載入後，在另一個採用相同環境設定的終端執行：

```sh
airflow dags unpause cathay_daily_transactions
airflow dags trigger cathay_daily_transactions --conf '{"delivery_date":"2026-06-02"}'
```

回補時指定交付日，重跑時再次送出同一日期。從空輸出目錄重建完整樣本時，依序執行 06/01、06/02、06/03。

## 資料觀察與假設

- 檔名是交付日，彙總日期取自 `transaction_time`。例如 06/02 交付的 TXN0009 屬於 06/01。
- 同一 `transaction_id` 取最新交付檔中的可用版本，同檔取最後一筆。樣本 06/03 更正了 06/02 的 TXN0011。
- 只加總 `SUCCESS` 的 TWD 交易，缺幣別欄的檔案視為 TWD。USD 樣本缺少匯率，空金額與無效日期也無法彙總，因此略過這些列。金額用 `Decimal` 計算。
- `history.json` 按交付日保存資料，重跑會替換對應批次。每次重新彙總所有已載入交易，涵蓋當次涉及的日期，以及交付日前最近兩個已載入的交易日期。
