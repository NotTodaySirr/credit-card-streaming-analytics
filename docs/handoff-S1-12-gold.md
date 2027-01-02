# S1-12 Handoff — Gold Merchant Totals CSV on HDFS & Reconciliation

- **Owner:** TV3 (`S1-12`, supported by TV1)
- **Handed off to:** TV1 (`S1-13` Airflow DAG — **already integrated & verified on 2026-12-29**), TV4 (`S1-14` Power BI HDFS connection)
- **Schema Contract:** `schemas/silver.schema.json` → `schemas/gold.schema.json`
- **Status:** Airflow + Spark + HDFS single-CSV export, `test_spark_batch_s1_10.py --with-hdfs`, and rerun idempotency verified on sample Silver Parquet (`tests/S1-13-run.md`, `tests/S1-17-run.md`); awaiting full-pipeline live Silver reconciliation from `S1-09` in E2E (`S1-16` / `SCRUM-19`).

---

## 1. Stable HDFS Paths & WebHDFS Endpoints

| Layer | HDFS Spark URI | WebHDFS URL (Host) | Format |
| :--- | :--- | :--- | :--- |
| **Input (Silver)** | `hdfs://namenode:9000/credit_card/silver` | `http://localhost:9870/webhdfs/v1/credit_card/silver?op=LISTSTATUS` | Parquet (`silver.schema.json`) |
| **Output (Gold CSV)** | `hdfs://namenode:9000/credit_card/gold/merchant_totals.csv` | `http://localhost:9870/webhdfs/v1/credit_card/gold/merchant_totals.csv?op=OPEN` | Single UTF-8 CSV file with header (`gold.schema.json`) |

### Gold CSV Header & Types
```csv
period_grain,period_start,merchant_name,total_amount_vnd,transaction_count
```
- `period_grain`: `day` | `month` | `year`
- `period_start`: `yyyy-MM-dd` (transaction date, first day of month, or first day of year)
- `merchant_name`: string (keep as **Text** in Power BI — never numeric)
- `total_amount_vnd`: integer string (`decimal(38,0)`), no thousands separator or currency symbol; may be negative or `0`
- `transaction_count`: integer (`long`)

---

## 2. Batch Entrypoint for Airflow (`S1-13` — TV1)

`spark/batch/aggregate_merchant_totals.py` reads defaults from `.env` (`HDFS_NAMENODE_URL`, `HDFS_SILVER_DIR`, `HDFS_GOLD_DIR`) and exits with code `0` only if:
1. All Silver records pass `dd/MM/yyyy` date and non-null business-key validation.
2. Every grain (`day`, `month`, `year`) independently reconciles to `silver_count` and `silver_sum_vnd`.
3. The single output file `${HDFS_GOLD_DIR}/merchant_totals.csv` is atomically replaced (idempotent on retries/re-runs).

### Command via `spark-master` container
```bash
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/batch/aggregate_merchant_totals.py
```

### Optional explicit flags (for custom paths / testing)
```bash
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/batch/aggregate_merchant_totals.py \
  --silver-path hdfs://namenode:9000/credit_card/silver \
  --gold-path hdfs://namenode:9000/credit_card/gold/merchant_totals.csv \
  --input-format parquet \
  --schema-dir /opt/schemas
```

> **Airflow integration (`S1-13`, merged PR #10):** `airflow/dags/credit_card_daily.py` invokes `aggregate_merchant_totals.py` via task `run_spark_batch_gold_export` (scheduled `06:00 Asia/Ho_Chi_Minh`) using Airflow Connections `odap_spark` and `odap_hdfs` right after `fetch_fx_rate` (`S1-07`) and before `refresh_powerbi_dataset` (`S1-15`). Note: ensure `/credit_card/silver` contains at least one Silver Parquet file before activating the DAG.

---

## 3. Power BI Connection Notes (`S1-14` — TV4)

Based on `powerbi/S1-04-access-check.md`:

- **Important collision guard with `smoke_test_gold.csv`:**
  `infra/hadoop/init-hdfs.sh` creates `/credit_card/gold/smoke_test/smoke_test_gold.csv`. Because `Hdfs.Files("http://localhost:9870/credit_card/gold")` lists files recursively, **always filter explicitly by `[Name] = "merchant_totals.csv"`** (instead of `Text.EndsWith([Name], ".csv")` + `{0}`) so Power BI never accidentally picks `smoke_test_gold.csv`.

### Power Query (M) — Option A (Hadoop File connector — Power BI Desktop local check)
> **Service refresh note (`S1-14`):** Power BI Service rejects scheduled/on-demand refresh on `Hdfs.Files(...)` queries from `S1-11`. Use **Option B (`Web.Contents` over WebHDFS `?op=OPEN`)** below for Power BI Service + Gateway refresh.
```powerquery
let
    HdfsUrl   = HdfsBaseUrl,                                     // e.g. "http://localhost:9870"
    GoldDir   = GoldFolder,                                      // e.g. "/credit_card/gold"
    Files     = Hdfs.Files(HdfsUrl & GoldDir),
    Target    = Table.SelectRows(Files, each [Name] = "merchant_totals.csv"),
    Content   = Target{0}[Content],
    Csv       = Csv.Document(Content, [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted  = Table.PromoteHeaders(Csv, [PromoteAllScalars = true]),
    Typed     = Table.TransformColumnTypes(Promoted, {
                    {"period_grain", type text},
                    {"period_start", type date},
                    {"merchant_name", type text},
                    {"total_amount_vnd", Int64.Type},
                    {"transaction_count", Int64.Type}
                })
in
    Typed
```

### Power Query (M) — Option B (Direct WebHDFS single file via Web connector — **recommended for Power BI Service refresh per `S1-14`**)
```powerquery
let
    Url      = "http://localhost:9870/webhdfs/v1/credit_card/gold/merchant_totals.csv?op=OPEN",
    Csv      = Csv.Document(Web.Contents(Url), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Csv, [PromoteAllScalars = true]),
    Typed    = Table.TransformColumnTypes(Promoted, {
                   {"period_grain", type text},
                   {"period_start", type date},
                   {"merchant_name", type text},
                   {"total_amount_vnd", Int64.Type},
                   {"transaction_count", Int64.Type}
               })
in
    Typed
```

---

## 4. Verification & Reconciliation Log (`S1-12`)

### Pre-live HDFS verification (using sample Silver Parquet)
```bash
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/tests/test_spark_batch_s1_10.py --with-hdfs
```

### Live Silver reconciliation (to be completed after TV2 delivers `S1-09`)
1. Run `aggregate_merchant_totals.py` against `/credit_card/silver` (Run 1) and record `silver_count`, `silver_sum_vnd`, and `gold_rows(day, month, year)`.
2. Re-run `aggregate_merchant_totals.py` on the same Silver snapshot (Run 2) and confirm identical row counts and checksum (idempotency).
3. Verify WebHDFS `op=OPEN` from Windows host:
   ```powershell
   curl.exe -fsSL "http://localhost:9870/webhdfs/v1/credit_card/gold/merchant_totals.csv?op=OPEN" | Select-Object -First 10
   ```

| Check | Value / Result | Timestamp (UTC+7) |
| :--- | :--- | :--- |
| Spark 3.5.4 + HDFS 3.3.6 + Airflow sample Silver Parquet export (`tests/S1-13-run.md`) | **PASS** — `app-20261229103723-0000`: `silver_count=8`, `silver_sum_vnd=10,084,500`, `gold_rows(day=7, month=6, year=5)`, single `905`-byte CSV matches 18/18 expected rows | `2026-12-29 10:38` |
| Rerun idempotency on HDFS (`tests/S1-13-run.md`) | **PASS** — `app-20261229103838-0001`: identical single `905`-byte CSV and 18 ordered rows | `2026-12-29 10:39` |
| Automated `test_spark_batch_s1_10.py --with-hdfs` + Airflow DAG test (`tests/S1-17-run.md`) | **PASS** — `[S1-10] ALL TESTS PASSED` (local Parquet, empty Silver, invalid date, HDFS Parquet → single Gold CSV idempotency); `airflow dags test credit_card_daily` with live VCB `25,780 VND/USD` matched all 18 Gold rows | `2026-12-30 15:42` |
| Live Silver row count from `S1-09` E2E (`S1-16` / `SCRUM-19`) | `[TODO]` | `[TODO]` |
| Live Silver total VND from `S1-09` E2E (`S1-16` / `SCRUM-19`) | `[TODO]` | `[TODO]` |
| Live Gold rows (`day` / `month` / `year`) | `[TODO]` | `[TODO]` |
| Windows WebHDFS `op=OPEN` HTTP 200 on live Gold CSV | `[TODO]` | `[TODO]` |
