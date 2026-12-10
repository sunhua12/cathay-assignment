# Airflow 每日成功交易彙總

DAG `cathay_daily_transactions` 每日 00:30（UTC+8，Asia/Taipei）執行，讀取當日拋送的 `transactions_YYYYMMDD.csv`，依交易日期產出每日成功交易彙總 `daily_success.csv`。

Pipeline 由三個任務組成：`validate_input >> stage_delivery >> publish_summary`。

## 環境需求與使用版本

- Python 3.11（作業要求 3.10 以上）
- Apache Airflow 2.11.0（作業要求 2.x）
- pandas 2.1.4

將題目提供的 5 個樣本 CSV 放置於專案根目錄 `sample_data/` 後安裝相依套件：

```sh
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.11.txt
```

## 啟動方式

設定本機 Airflow 環境變數並初始化中繼資料庫：

```sh
export AIRFLOW_HOME="$(mktemp -d)"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export CATHAY_OUTPUT_DIR="$PWD/output"

airflow db migrate
```

啟動排程器（如需檢視 Web UI，另開終端在相同環境變數下執行 `airflow webserver -p 8080`）：

```sh
airflow scheduler
```

待 DAG 載入後，於另一個採用相同環境變數的終端啟用 DAG：

```sh
airflow dags unpause cathay_daily_transactions
```

## Pipeline 執行方式

### 1. 一次執行全部 5 天樣本（Smoke Test）

```sh
python scripts/airflow_smoke.py
```

此腳本會驗證排程時間（UTC+8 00:30）、依序以 Airflow `dag.test` 執行 2026-06-01 至 2026-06-05，並檢查彙總結果與失敗告警。

### 2. 手動觸發指定交付日

```sh
airflow dags trigger cathay_daily_transactions --conf '{"delivery_date":"2026-06-01"}'
```

## Backfill / Rerun 執行方式

- **單日重跑或補跑**：使用 `airflow dags trigger` 指定 `delivery_date`；重跑同一交付日會覆寫 `history.json` 對應批次並重算受影響日期，結果具備冪等性。

```sh
airflow dags trigger cathay_daily_transactions --conf '{"delivery_date":"2026-06-02"}'
```

- **區間 Backfill**：本 DAG 採用 `CronDataIntervalTimetable("30 0 * * *", timezone="Asia/Taipei")`，排程與 backfill 執行時會以 `data_interval_end` 對應交付日（例如 `2026-05-31 00:30` 至 `2026-06-01 00:30` 的區間對應交付日 `2026-06-01`）。補跑交付日 `2026-06-01` 至 `2026-06-03` 可執行：

```sh
airflow dags backfill -s 2026-05-31 -e 2026-06-02 --reset-dagruns cathay_daily_transactions
```

從空輸出目錄重建完整樣本時，需依序執行 `2026-06-01`、`2026-06-02`、`2026-06-03`。

## 執行結果驗證方式

### 1. 單元測試

```sh
python -m unittest discover -s tests -v
```

涵蓋正常彙總數值驗證、前兩個交易日回溯窗口（確認更早日期不被覆寫）、重跑冪等性，以及檔案異常時不汙染既有輸出。

### 2. 檢查輸出檔案與告警紀錄

```sh
cat "$CATHAY_OUTPUT_DIR/daily_success.csv"
cat "$CATHAY_OUTPUT_DIR/alerts.jsonl"
```

`daily_success.csv` 預期結果：

| transaction_date | transaction_count | total_amount |
|---|---:|---:|
| 2026-06-01 | 6 | 3050.00 |
| 2026-06-02 | 2 | 1900.00 |
| 2026-06-03 | 3 | 2600.00 |

### 3. 告警機制與維運資訊

任一 Task 失敗時，`on_failure_callback` 會於 Airflow 日誌輸出 `CATHAY_ETL_ALERT` 並附加寫入 `alerts.jsonl`，保留以下欄位以利排查：`at_utc`、`dag_id`、`task_id`、`run_id`、`logical_date`、`delivery_date`、`input_file`、`try_number`、`error`。樣本 `2026-06-04`（僅 header）與 `2026-06-05`（5 bytes `< 50 bytes`）會在 `validate_input` 階段失敗並寫入告警，不影響既有 `daily_success.csv`。

## Data Observation / Assumption

檢視 5 份樣本 CSV 後，觀察到的資料特性、假設與處理決策如下：

| 觀察項目 | 樣本案例 | 假設與處理方式 | 原因 |
|---|---|---|---|
| 檔名日期與交易日期不同（晚到資料） | 06/02 檔含 `TXN0009`（`2026-06-01 23:58:00`） | 檔名視為交付日，彙總維度取 `transaction_time` 的日期部分 | 跨日交界交易可能延遲至隔日檔案拋送 |
| 同檔與跨檔重複交易 | `TXN0002`（06/01 同檔重複）、`TXN0003`（06/01 與 06/02 跨檔重複）、`TXN0011`（06/02 為 `1100.0`，06/03 更新為 `1200`） | 依交付日排序合併，同一 `transaction_id` 保留最新交付檔的最後一筆 | 較晚交付的檔案代表最新狀態或金額更正 |
| 非成功交易狀態 | `TXN0006`（`FAILED`）、`TXN0010`（`PENDING`） | 先於 `history.json` 保留可用列並依 `transaction_id` 去重，彙總時僅計入 `status == SUCCESS` | 若後續檔案將先前 `SUCCESS` 更正為 `FAILED`，去重後可正確自彙總移除 |
| Schema 變更（新增 `currency` 欄）與多幣別 | 06/01、06/02 無 `currency` 欄；06/03 新增 `currency` 欄且含 `TXN0016`（`25 USD`） | 缺 `currency` 欄預設為 `TWD`；彙總僅加總 `TWD`，略過 `USD` | 樣本未提供匯率資訊，無法與 `TWD` 直接加總 |
| 金額為負數或零 | `TXN0005`（`-200`）、`TXN0015`（`0`） | 視為有效成功交易納入筆數與金額加總，並以 `Decimal` 精確計算 | 負數金額可視為退款或沖銷、零元交易可視為折抵後 0 元成功交易；避免浮點誤差 |
| `customer_id` 缺漏 | `TXN0004`（`customer_id` 為空） | 保留該筆交易參與彙總 | 每日成功交易彙總未使用 `customer_id`，不影響交易日期與金額正確性 |
| 日期格式混用與無效日期 | `TXN0003`（`2026/06/01 11:30:00`）、`TXN0014`（`2026-13-03 10:00:00`） | 將 `/` 標準化為 `-` 後以 ISO8601 解析；無法解析的無效日期列略過 | 容許常見分隔符差異，但無效月份無法歸屬任何交易日 |
| 空金額 | `TXN0008`（`amount` 為空） | 略過該列不納入彙總 | 缺少金額無法加總，且不應臆測為 0 |
| 異常檔案 | 06/04（67 bytes，僅 header）、06/05（5 bytes，內容 `id\n1`） | 檔案 `< 50 bytes` 或去除空白列後無資料列即判定 Task 失敗並觸發告警 | 符合題目資料檢查條件，且在 `validate_input` 攔截以避免汙染既有資料 |
| 回溯重算前兩個交易日 | 每次執行 `publish_summary` | 以當次涉及日期與既有已知交易日清單，計算「當次涉及日期 ∪ 基準日前最近兩個已載入交易日」作為重算窗口，僅覆寫窗口內日期並保留更早日期的彙總結果 | 滿足回溯重算需求，同時避免資料量成長後每日全表重算 |
