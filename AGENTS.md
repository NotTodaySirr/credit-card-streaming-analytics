# AGENTS.md — Repository Guide for AI Coding Agents

This repository implements the **CSC17106 (HD10)** course project: a real-time credit card transaction streaming and daily analytics platform (`CSV → Kafka → PySpark Structured Streaming → Hadoop HDFS → PySpark Batch → Power BI`, orchestrated daily by **Apache Airflow** in `Asia/Ho_Chi_Minh`).

**Read this file first before creating, moving, or editing any files**, regardless of which team member (`TV1`, `TV2`, `TV3`, or `TV4`) you are assisting.

---

## 1. Expected Folder Structure (Canonical Layout)

Place every file in its designated directory. Do **not** scatter scripts in the repository root or invent parallel top-level folders.

```text
credit-card-streaming-analytics/
├── docker-compose.yml      # Shared Docker Compose stack (profiles: kafka, hdfs, spark, airflow, all)
├── .env.example            # Shared non-secret config template (copy locally to .env)
├── .gitignore              # Keeps .env, secrets, raw CSVs, logs, and checkpoints out of Git
├── README.md               # Team runbook, ports, startup commands, Git/PR rules
├── AGENTS.md               # This file — structure, ownership, and contracts
│
├── infra/                  # Infrastructure config & init scripts (TV1)
│   └── hadoop/
│       └── hadoop.env      # Official apache/hadoop:3.3.6 core-site & hdfs-site settings
│
├── producer/               # POS CSV -> Kafka simulator, 1–5s random delay (TV1: S1-05)
├── schemas/                # Shared data contracts: Kafka JSON, Silver, Quarantine, FX, Gold (TV2: S1-02)
│
├── spark/                  # All PySpark jobs & shared Spark helpers
│   ├── fx/                 # Vietcombank USD/VND rate: API/XML + Web Scraping fallback (TV2: S1-07)
│   ├── streaming/          # Spark Structured Streaming: Kafka -> filter/VND -> HDFS (TV2: S1-08, S1-09)
│   └── batch/              # Spark Batch: Silver -> Gold CSV + optional analytics (TV3: S1-10, S1-12, S1-20)
│
├── airflow/                # Airflow DAGs & plugins (TV1: S1-13, TV4: S1-15)
│   ├── dags/               # DAG Python files (daily schedule, Asia/Ho_Chi_Minh)
│   ├── plugins/            # Custom operators/hooks if needed
│   └── logs/               # Runtime logs (gitignored except .gitkeep)
│
├── powerbi/                # Power BI .pbix files, connection setup, permission logs (TV4: S1-04, S1-11, S1-14)
│
├── data/
│   ├── sample/             # Small tracked sample datasets & hand-calculated test cases (TV3: S1-03)
│   └── raw/                # Full credit card CSV dataset (GITIGNORED — never commit large raw CSVs)
│
├── tests/                  # Unit tests, reconciliation scripts, E2E run logs (Shared: S1-16, S1-17)
└── docs/                   # Architecture diagrams, final report, Q&A script, demo evidence (TV3 + Team: S1-18, S1-19)
```

---

## 2. Member Ownership & Module Boundaries

For new task branches, use `feature/<task-code>-<short-task-name>`. Write the short task name in lowercase with hyphens between words, for example `feature/S1-02-kafka-silver-gold-schema`. Git branch names cannot contain spaces.

Always ask or check which member you are assisting. Stay inside that member's folders unless the user explicitly asks to modify shared infrastructure or another module.

| Member | Primary Folders | Sprint Tasks | Core Responsibility |
| :--- | :--- | :--- | :--- |
| **TV1** | `docker-compose.yml`, `.env.example`, `infra/`, `producer/`, `airflow/dags/` (core DAG), `tests/` (E2E) | `S1-01`, `S1-05`, `S1-06`, `S1-13`, `S1-16` | Repo & Docker stack, Kafka topic + POS simulator, HDFS setup & paths, daily Airflow DAG skeleton, E2E test |
| **TV2** | `schemas/`, `spark/fx/`, `spark/streaming/` | `S1-02`, `S1-07`, `S1-08`, `S1-09`, `S1-17` | Schema contracts, Vietcombank USD/VND API + scraping fallback, Spark Streaming consumer, filtering/conversion/checkpointing |
| **TV3** | `data/sample/`, `spark/batch/`, `docs/` | `S1-03`, `S1-10`, `S1-12`, `S1-18`, `S1-20` | Sample Silver/Gold + hand-calculated expected totals, Spark Batch merchant `SUM`/`COUNT` to Gold CSV, report & optional analytics |
| **TV4** | `powerbi/`, `airflow/dags/` (Power BI refresh task) | `S1-04`, `S1-11`, `S1-14`, `S1-15`, `S1-19` | HDFS/WebHDFS & Power BI permission checks, `.pbix` report, connecting Power BI to HDFS Gold CSV, Airflow Power BI refresh integration, Moodle packaging |

### Cross-Team Edit Rules
- **Do not unilaterally change `schemas/`** when working for TV1, TV3, or TV4 — treat `schemas/` (owned by TV2 in `S1-02`) as the single source of truth. If a schema change is needed, flag it clearly to the user.
- **Do not break shared ports, service hostnames, or `.env.example` keys** in `docker-compose.yml` without notifying the user, as all 4 members depend on them.
- **In `airflow/dags/`**, TV1 owns the daily DAG schedule, FX task, and Spark Batch export task (`S1-13`), leaving a clean hook/task slot for TV4 to attach the Power BI refresh step (`S1-15`).

---

## 3. Business & Data Contracts (HD10 Requirements)

All implementations must conform to the HD10 assignment specification:

### Source CSV Schema (POS Input)
Exact header from the assignment specification:
```text
User,Card,Year,Month,Day,Time,Amount,Use Chip,Merchant Name,Merchant City,Merchant State,Zip,MCC,Errors?,Is Fraud?
```
- Note: `Amount` in raw CSV may include a leading `$` sign (e.g., `$134.09`) — parse and sanitize carefully to numeric USD before multiplying by the VND rate.

### Real-Time Ingestion (`producer/` — TV1)
- Read the source CSV line by line and publish each record as JSON to `KAFKA_TOPIC` (`pos_transactions`).
- Sleep a **random interval between `1` and `5` seconds** (`PRODUCER_MIN_DELAY_SEC`..`PRODUCER_MAX_DELAY_SEC`) between messages and log the sleep interval for verification.

### Exchange Rate (`spark/fx/` — TV2)
- Fetch the latest official **USD → VND** rate from Vietcombank (`VCB_FX_API_URL` XML/API primary).
- Implement **Web Scraping fallback** (`VCB_FX_SCRAPE_URL`) when the API fails or is unstable.
- Persist rate value, effective date, and source (`api` / `scrape` / `cached_last_valid`) under `HDFS_FX_DIR`.
- If both API and scraping fail, emit a clear error log and retain the last valid rate for daily processing.

### Real-Time Stream Processing (`spark/streaming/` — TV2)
- Read from Kafka using PySpark Structured Streaming (`apache/spark:3.5.4-python3`, package `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4`).
- **Filtering:** Treat `Is Fraud? == Yes` (and error/malformed records) as unsuccessful — exclude them from successful transaction metrics and write them separately to `HDFS_QUARANTINE_DIR`.
- **Required Silver output fields for successful transactions:**
  - `Card` (Credit Card identifier)
  - Transaction date formatted as **`dd/mm/yyyy`** (using original transaction date, not ingestion date)
  - Transaction time formatted as **`hh:mm:ss`**
  - `Merchant Name`
  - `Merchant City`
  - Amount converted to **VND** using the daily USD/VND rate
- **Fault tolerance:** Configure a persistent Spark checkpoint under `HDFS_CHECKPOINT_DIR` and verify restart recovery.

### Daily Batch Aggregation (`spark/batch/` — TV3)
- Compute per **`Merchant Name`**:
  - Total transaction value in **VND** (`SUM`)
  - Number of successful transactions (`COUNT`)
  - Aggregated across **day, month, and year** (based on transaction date).
- Export results as **UTF-8 CSV with header** to a stable path under `HDFS_GOLD_DIR` so Power BI can read it directly.
- Re-running the batch job for the same period must be **idempotent** (produce identical output without duplicating rows).
- Optional extended analytics (`S1-20`, e.g., hourly peaks, merchant ranking, city/merchant fraud rate using pre-filter records as denominator) must live in clearly separated scripts/tables and must not break the core Gold CSV contract.

### Orchestration & BI (`airflow/dags/`, `powerbi/` — TV1 & TV4)
- Airflow runs in **`Asia/Ho_Chi_Minh` (UTC+7)** timezone.
- Daily DAG order: `fetch_fx_rate` → `run_spark_batch_gold_export` → `refresh_powerbi_dataset`.
- Power BI (`.pbix` in `powerbi/`) connects to the HDFS Gold CSV with parameterized data source paths so switching from `data/sample/` (`S1-11`) to HDFS Gold (`S1-14`) is seamless.

---

## 4. Configuration, Secrets & Runtime Rules

1. **No hardcoded secrets or endpoints:** Read Kafka brokers, HDFS URLs/paths, Spark master, and Power BI credentials from environment variables (defined in `.env.example`) or Airflow Connections/Variables.
2. **Keep secrets out of Git:** Never commit `.env`, access tokens, Power BI service principal secrets, or large raw CSVs in `data/raw/`.
3. **Container vs. Host addresses:**
   - Inside Docker (`spark-master`, `spark-worker`, `airflow-*`): use `kafka:29092`, `hdfs://namenode:9000`, `spark://spark-master:7077`.
   - From Host machine (local Python scripts / Windows Power BI): use `localhost:9092`, `http://localhost:9870` (WebHDFS), `http://localhost:8080` (Spark UI), `http://localhost:8081` (Airflow UI).
4. **Volume mounts already configured in `docker-compose.yml`:**
   - Spark containers mount `./spark` → `/opt/spark-apps`, `./schemas` → `/opt/schemas`, `./data` → `/opt/spark-data`.
   - Airflow containers mount `./airflow/dags` → `/opt/airflow/dags`, `./spark` → `/opt/project/spark`, `./schemas` → `/opt/project/schemas`.
   - NameNode mounts `./data` → `/opt/data`.
5. **Reproducibility & Testing:** Place small sample datasets and expected hand-calculated totals in `data/sample/` and automated checks/verification logs in `tests/`. Every module should include a runnable CLI entrypoint and clear log output for demo/viva evidence (`docs/`).
