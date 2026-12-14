# S1-06 Handoff — HDFS Endpoints, Paths & Verification

- **Owner:** TV1 (`S1-06`)
- **Handed off to:** TV2 (`S1-07`, `S1-09`), TV3 (`S1-12`), TV4 (`S1-04`, `S1-14`)
- **Stack:** `apache/hadoop:3.3.6` (NameNode + DataNode) on Docker network `odap-net`

---

## 1. Endpoints

| Access Mode | Endpoint | Used By |
| :--- | :--- | :--- |
| **HDFS IPC (Docker-internal)** | `hdfs://namenode:9000` | Spark Streaming (`S1-09`), Spark Batch (`S1-12`), Airflow (`S1-13`) |
| **HDFS IPC (Host)** | `hdfs://localhost:9000` | Local host tooling |
| **NameNode Web UI / WebHDFS (Host)** | `http://localhost:9870` | Browser inspection, Power BI WebHDFS check (`S1-04`, `S1-14`) |
| **WebHDFS (Docker-internal)** | `http://namenode:9870/webhdfs/v1` | Container-to-container HTTP calls |
| **DataNode UI / Transfer (Host)** | `http://localhost:9864` / `9866` | WebHDFS redirect target |

> **Windows Host WebHDFS Note (TV4):** WebHDFS `op=OPEN` redirects from `namenode:9870` to `datanode:9864`. When reading via WebHDFS from Windows outside Docker (e.g., Power BI Desktop or `curl`), add this line to `C:\Windows\System32\drivers\etc\hosts` (as Administrator):
> ```text
> 127.0.0.1 namenode datanode
> ```

---

## 2. Provisioned HDFS Paths

Created by `infra/hadoop/init-hdfs.sh` with `777` write permissions for local development:

| Path | Full Spark URI | Purpose |
| :--- | :--- | :--- |
| `/credit_card/silver` | `hdfs://namenode:9000/credit_card/silver` | Valid cleaned transactions in VND (`TV2 -> TV3`) |
| `/credit_card/quarantine` | `hdfs://namenode:9000/credit_card/quarantine` | Fraud (`Is Fraud? = Yes`), error, and malformed records (`TV2`) |
| `/credit_card/fx_rates` | `hdfs://namenode:9000/credit_card/fx_rates` | Daily USD/VND rate records (`TV2 -> TV1/TV2`) |
| `/credit_card/gold` | `hdfs://namenode:9000/credit_card/gold` | Aggregated merchant UTF-8 CSVs with header (`TV3 -> TV4`) |
| `/credit_card/gold/smoke_test/smoke_test_gold.csv` | `hdfs://namenode:9000/credit_card/gold/smoke_test/smoke_test_gold.csv` | Connectivity test CSV for `TV3`/`TV4` (not final schema — wait for `S1-02`/`S1-03`) |
| `/credit_card/checkpoints` | `hdfs://namenode:9000/credit_card/checkpoints` | Spark Structured Streaming checkpoints (`TV2`) |

---

## 3. Startup & Verification Runbook

### Step 1 — Ensure `.env` exists and boot HDFS + Spark
```bash
cp .env.example .env   # skip if already created
docker compose --profile hdfs --profile spark up -d
```

### Step 2 — Initialize HDFS directories & upload smoke-test CSV
```bash
docker exec odap-namenode bash /opt/hadoop-scripts/init-hdfs.sh
```

### Step 3 — Verify PySpark read & write against HDFS
```bash
docker exec odap-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/tests/test_spark_hdfs.py
```
Expected output ends with:
```text
[S1-06] PASS: Spark successfully wrote to and read from HDFS.
```

### Step 4 — Verify WebHDFS CSV read (for TV4)
From inside `namenode` (no hosts edit needed):
```bash
docker exec odap-namenode curl -fsSL "http://namenode:9870/webhdfs/v1/credit_card/gold/smoke_test/smoke_test_gold.csv?op=OPEN"
```
From Windows host (after adding `127.0.0.1 namenode datanode` to `hosts`):
```powershell
curl.exe -fsSL "http://localhost:9870/webhdfs/v1/credit_card/gold/smoke_test/smoke_test_gold.csv?op=OPEN"
```

---

## 4. Verification Log (Verified 2026-12-13 17:43 UTC+7)
- [x] `docker compose --profile hdfs --profile spark up -d` healthy (`odap-namenode`, `odap-datanode`, `odap-spark-master`, `odap-spark-worker`; `Live datanodes (1)`)
- [x] `init-hdfs.sh` created `/credit_card/{silver,quarantine,fx_rates,gold,gold/smoke_test,checkpoints}` (`777`) and uploaded `smoke_test_gold.csv` (311 bytes)
- [x] `test_spark_hdfs.py` passed on `spark://spark-master:7077` (Spark 3.5.4: Silver Parquet `count=2, sum_vnd=6,250,000`; Gold UTF-8 CSV `count=2`; temp paths cleaned up)
- [x] WebHDFS `op=OPEN` returned `smoke_test_gold.csv` cleanly; host `http://localhost:9870` and `http://localhost:8080` returned HTTP `200`
