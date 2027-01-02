# Credit Card Real-Time Streaming & Analytics (CSC17106 – HD10)

End-to-end credit card POS transaction pipeline built for **CSC17106 – Online Data Analytical Processing (HD10)**:

```text
POS CSV ─► Kafka (1–5s) ─► PySpark Streaming (+ VCB USD/VND FX) ─► Hadoop HDFS (Silver / Quarantine / FX)
                                                                          │
                                                                          ▼
Airflow (Daily, UTC+7) ──► Spark Batch (Merchant SUM/COUNT) ──► HDFS Gold CSV ──► Power BI

Kafka ─► Independent Spark live stream (1s) ─► SQLite + HTTP ─► Live dashboard
```

---

## 1. Tech Stack (Pinned Versions)

| Component | Docker Image | Purpose |
| :--- | :--- | :--- |
| **Kafka (KRaft)** | `apache/kafka:3.8.1` | Real-time POS transaction stream (no ZooKeeper) |
| **Hadoop HDFS** | `apache/hadoop:3.3.6` | Distributed storage (Silver, Quarantine, FX, Gold CSV, Checkpoints) |
| **Apache Spark** | `apache/spark:3.5.4-python3` | Structured Streaming + daily Batch aggregation (`spark-sql-kafka-0-10_2.12:3.5.4`) |
| **Apache Airflow** | `apache/airflow:2.10.4-python3.11` | Daily orchestration (`LocalExecutor`, `Asia/Ho_Chi_Minh`) |
| **Airflow DB** | `postgres:16-alpine` | Metadata store for Airflow |
| **Live API** | `python:3.12-slim` | Per-topic SQLite totals, HTTP reads for TV4 |
| **Power BI** | Desktop / Service (Host) | Merchant dashboard & automated daily refresh |

---

## 2. Quick Start

### Prerequisites
- Docker Desktop (with Docker Compose v2)
- Git
- Python 3.10+ (for running local scripts such as the Kafka POS producer)

### Step 1 — Clone and create local `.env`
```bash
git clone https://github.com/NotTodaySirr/credit-card-streaming-analytics.git
cd credit-card-streaming-analytics
cp .env.example .env
```
Open `.env` and set local passwords (`AIRFLOW_DB_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_WEBSERVER_SECRET_KEY`) and, for TV4, Power BI credentials. **Never commit `.env` or real secrets.**

### Step 2 — Start services
Start the **full stack**:
```bash
docker compose --profile all up -d
```

Or start **only the services you need** (recommended on 8–16 GB RAM machines):
```bash
# Examples:
docker compose --profile kafka up -d
docker compose --profile hdfs up -d
docker compose --profile kafka --profile hdfs --profile spark up -d
docker compose --profile hdfs --profile spark --profile airflow up -d --build
```

For the [daily Airflow DAG (S1-13)](airflow/README.md), prepare Silver Parquet
and unpause `credit_card_daily` after startup. It runs at 06:00 Vietnam time.

For the [S2-03 live feed](infra/live/README.md), enable the `live` profile
and start the independent Spark query. The API alone does not consume Kafka.

### Step 3 — Check status & stop
```bash
docker compose ps
docker compose logs -f <service-name>

# Stop containers (preserves HDFS/Kafka/Postgres volumes)
docker compose --profile all down

# Full reset (DELETES stored HDFS/Kafka/Postgres/live data)
docker compose --profile all down -v
```

---

## 3. Service Ports & Endpoints

| Service | Host URL / Address | Docker-Internal Address | Notes |
| :--- | :--- | :--- | :--- |
| **Kafka Broker** | `localhost:9092` | `kafka:29092` | Use `localhost:9092` from host Python scripts; `kafka:29092` from Spark containers |
| **HDFS NameNode UI / WebHDFS** | `http://localhost:9870` | `http://namenode:9870` | WebHDFS API + cluster status |
| **HDFS IPC (`fs.defaultFS`)** | `hdfs://localhost:9000` | `hdfs://namenode:9000` | Use `hdfs://namenode:9000` inside Spark/Airflow |
| **HDFS DataNode UI** | `http://localhost:9864` | `http://datanode:9864` | WebHDFS data transfer target |
| **Spark Master UI** | `http://localhost:8080` | `http://spark-master:8080` | Cluster overview |
| **Spark Master RPC** | `spark://localhost:7077` | `spark://spark-master:7077` | Submit jobs to `spark://spark-master:7077` |
| **Spark Worker UI** | `http://localhost:8082` | `http://spark-worker:8081` | Mapped to `8082` to avoid conflict with Airflow |
| **Spark App UI** | `http://localhost:4040` | `http://spark-master:4040` | Active while a Spark job is running |
| **Airflow Web UI** | `http://localhost:8081` | `http://airflow-webserver:8080` | Login with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| **Live summary** | `http://127.0.0.1:8090/api/v1/summary` | `http://live-api:8090` | Read-only. Port 8091 is for Spark writes inside Docker. |

> **Windows host + WebHDFS note (for TV4 / Power BI):** WebHDFS redirects file reads from `namenode:9870` to `datanode:9864`. If reading WebHDFS directly from Windows host outside Docker, add `127.0.0.1 datanode` (and `127.0.0.1 namenode`) to `C:\Windows\System32\drivers\etc\hosts`.

---

## 4. Standard HDFS Directory Layout

Provisioned in `S1-06` under `HDFS_BASE_DIR=/credit_card`:

| HDFS Path | Purpose | Producer | Consumer |
| :--- | :--- | :--- | :--- |
| `/credit_card/silver` | Valid, cleaned transactions in VND (`dd/mm/yyyy`, `hh:mm:ss`) | TV2 (`S1-09`) | TV3 (`S1-12`) |
| `/credit_card/quarantine` | Fraud (`Is Fraud? = Yes`), error, or malformed records | TV2 (`S1-08`, `S1-09`) | TV2 / TV3 (reconciliation & extended fraud rate) |
| `/credit_card/transaction_results` | Every valid transaction before filtering: User, card, time, merchant, USD amount, result and separate fraud / POS error flags | TV2 (`S1-09`) | TV3 / TV4 (analysis) |
| `/credit_card/fx_rates` | Daily USD/VND exchange rates (value, date, source) | TV2 (`S1-07`) | TV2 (`S1-09`), TV1 (`S1-13`) |
| `/credit_card/gold` | Aggregated merchant UTF-8 CSVs with header (day/month/year) | TV3 (`S1-12`) | TV4 (`S1-14`), TV1 (`S1-13`) |
| `/credit_card/gold/analytics` | Q5, Q7 and Q9 CSVs: user bursts, fraud by hour / city / merchant, fraud and POS errors by User ([guide and columns](docs/analytics-S2-05-S2-07.md)) | TV2 (`S2-05`, `S2-07`) | TV3 (report), TV4 (Power BI) |
| `/credit_card/checkpoints` | Spark Structured Streaming checkpoints | TV2 (`S1-09`) | Spark Streaming restart recovery |

---

## 5. Repository Structure & Ownership

| Path | Owner | Sprint Tasks | Contents |
| :--- | :--- | :--- | :--- |
| `docker-compose.yml`, `.env.example`, `infra/` | **TV1** | `S1-01`, `S1-06` | Shared Docker stack, Hadoop configs, infra scripts |
| `producer/` | **TV1** | `S1-05` | POS CSV simulator publishing JSON to Kafka every 1–5s |
| `schemas/` | **TV2** | `S1-02` | Agreed Kafka JSON, Silver, Quarantine, FX, and Gold CSV contracts |
| `spark/fx/` | **TV2** | `S1-07` | Vietcombank USD/VND fetcher (API/XML primary + Web Scraping fallback) |
| `spark/streaming/` | **TV2** | `S1-08`, `S1-09` | Spark Structured Streaming: Kafka -> filter/convert -> HDFS |
| `spark/batch/` | **TV3** | `S1-10`, `S1-12`, `S1-20` | Spark Batch: merchant `SUM`/`COUNT` by day/month/year -> Gold CSV |
| `data/sample/` | **TV3** | `S1-03` | Small tracked sample CSVs + hand-calculated expected `SUM`/`COUNT` |
| `data/raw/` | Shared (gitignored) | — | Local copy of the full credit card dataset CSV (never commit) |
| `airflow/dags/` | **TV1** + **TV4** | `S1-13`, `S1-15` | Daily DAG (UTC+7): FX -> Spark Batch -> Gold CSV -> Power BI refresh |
| `powerbi/` | **TV4** | `S1-04`, `S1-11`, `S1-14` | `.pbix` report, HDFS/WebHDFS connection & Power BI permission docs |
| `tests/` | Shared | `S1-16`, `S1-17` | Reconciliation scripts, E2E test runs, verification logs |
| `docs/` | **TV3** + Team | `S1-18`, `S1-19` | Architecture diagrams, final report, demo checklist, evidence |

> **AI Coding Agents:** See [`AGENTS.md`](./AGENTS.md) for strict folder rules, cross-team boundaries, and data contracts.

---

## 6. Git & Pull Request Workflow

1. **Never push directly to `main`** once initial setup (`S1-01`) is complete.
2. **Branch naming:** `<type>/<task-id>-<short-description>`
   - Examples: `feat/S1-05-kafka-pos-producer`, `feat/S1-07-vcb-fx-rate`, `fix/S1-17-checkpoint-restart`
3. **Commit messages:** Include the Sprint task ID, e.g. `feat(S1-05): add POS CSV producer with 1-5s jitter`.
4. **Pull Requests:**
   - Keep each PR focused on one task (or sub-deliverable).
   - Request review from the task's **Hỗ trợ (Support)** member listed in the Sprint Backlog.
   - Verify `.env`, secrets, and raw datasets are not included in `git status` before opening a PR.
