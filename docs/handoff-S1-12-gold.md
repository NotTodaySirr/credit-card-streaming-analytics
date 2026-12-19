# S1-12 Handoff — Gold Merchant Totals CSV on HDFS & Reconciliation

- **Owner:** TV3 (`S1-12`, supported by TV1)
- **Handed off to:** TV1 (`S1-13` Airflow DAG), TV4 (`S1-14` Power BI HDFS connection)
- **Schema Contract:** `schemas/silver.schema.json` → `schemas/gold.schema.json`
- **Status:** Runbook & CLI ready; awaiting live Silver Parquet from TV2 (`S1-09`) for final reconciliation sign-off.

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

> **Airflow note:** The Airflow containers mount `./spark` → `/opt/project/spark` and `./schemas` → `/opt/project/schemas:ro`. Trigger the job against `spark://spark-master:7077` (via Spark submit / container exec / SSH / Livy depending on `S1-13` DAG design) **after** the daily FX task (`S1-07`) and **before** the Power BI refresh/sync task (`S1-15`).

---

## 3. Power BI Connection Notes (`S1-14` — TV4)

Based on `powerbi/S1-04-access-check.md`:

- **Important collision guard with `smoke_test_gold.csv`:**
  `infra/hadoop/init-hdfs.sh` creates `/credit_card/gold/smoke_test/smoke_test_gold.csv`. Because `Hdfs.Files("http://localhost:9870/credit_card/gold")` lists files recursively, **always filter explicitly by `[Name] = "merchant_totals.csv"`** (instead of `Text.EndsWith([Name], ".csv")` + `{0}`) so Power BI never accidentally picks `smoke_test_gold.csv`.

### Power Query (M) — Option A (Hadoop File connector, recommended per `S1-04`)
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

### Power Query (M) — Option B (Direct WebHDFS single file)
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
| `test_spark_batch_s1_10.py --with-hdfs` | `[TODO: Run with Docker Desktop up]` | `[TODO]` |
| Live Silver row count (`S1-09`) | `[TODO]` | `[TODO]` |
| Live Silver total VND (`S1-09`) | `[TODO]` | `[TODO]` |
| Gold rows (`day` / `month` / `year`) | `[TODO]` | `[TODO]` |
| Run 2 idempotency match | `[TODO]` | `[TODO]` |
| WebHDFS `op=OPEN` HTTP 200 | `[TODO]` | `[TODO]` |
