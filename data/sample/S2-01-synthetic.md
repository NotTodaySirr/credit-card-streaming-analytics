# SCRUM-25 · Multi-user POS sample

TV1 handoff for TV2, TV3 and TV4. The [54 input rows](synthetic_pos_transactions.csv) and [hand-calculated results](synthetic_expected_results.json) are fictional. Keep the original 13-row S1-03 case for regression tests.

## Generate and check

Run from the repository root with Python 3.10+ in PowerShell. Generation uses only the standard library.

```powershell
python -m producer.generate_synthetic_data --seed 25
python -m producer.generate_synthetic_data --seed 42 --output "$env:TEMP/pos-42.csv"
```

The [generator](../../producer/generate_synthetic_data.py) builds 10 routine transactions per day for four days and adds 14 specific cases. A local random generator sets the seconds of ordinary purchases and attempts. A new seed varies those times while keeping the same sums and boundary cases. Rows are ordered by transaction time. CSV column order comes from the [Kafka schema](../../schemas/kafka.schema.json).

Use the [producer environment](../../producer/README.md) for the tests and replay. The tests read the CSV through the real producer parser and use the Spark jobs' Python validation, classification and conversion functions. No cluster is needed for these tests.

```powershell
$python = ".\.venv\Scripts\python.exe"
& $python -m unittest discover -s tests -p test_synthetic_data.py -v
```

## Replay on Kafka without mixing datasets

Use the local development broker and a fresh topic per run. Keep the normal project topic and raw CSV path unchanged.

```powershell
docker compose --profile kafka up -d kafka
$topic = "synthetic_s225_" + [guid]::NewGuid().ToString("N")
$csv = "data/sample/synthetic_pos_transactions.csv"
$broker = "localhost:9092"
& $python -m producer.pos_producer --csv $csv --topic $topic --brokers $broker
& $python tests/verify_pos_topic.py --csv $csv --topic $topic --brokers $broker
```

Expect 54 acknowledgments, 53 waits and 54 matching JSON messages at offsets 0–53. The producer sends rejected transactions too. Filtering belongs to Spark.

**Downstream isolation** — A fresh Kafka topic alone does not separate HDFS files. For a Spark demo, override the following variables for the test processes only. Pass the same overrides to the relevant streaming and batch jobs. Use a dedicated Power BI test dataset. Keep the shared DAG and normal checkpoints untouched.

| Setting | Value for this run |
|---|---|
| KAFKA_TOPIC | Value of `$topic` above |
| HDFS_SILVER_DIR | `/tmp/<topic>/silver` |
| HDFS_QUARANTINE_DIR | `/tmp/<topic>/quarantine` |
| HDFS_CHECKPOINT_DIR | `/tmp/<topic>/checkpoints` |
| HDFS_GOLD_DIR | `/tmp/<topic>/gold` |
| HDFS_FX_DIR | `/tmp/<topic>/fx`, populated with a test quote before starting Spark |

Replace `<topic>` with the actual topic name. Use 25,000 VND/USD for the numbers below. A live Vietcombank rate will change the VND amounts. When testing restart recovery, reuse the same topic and paths without republishing the CSV.

## Hand calculation at 25,000 VND/USD

Each accepted row contributes once to the count, including a refund. Each rejected row has one primary reason. Fraud takes precedence when both flags occur.

| User | Attempts | Accepted | FRAUD | POS_ERROR | Net USD calculation | Net VND |
|---|---:|---:|---:|---:|---|---:|
| 101 | 12 | 12 | 0 | 0 | 4 × 30 + 10 + 15 + 20 + 1,000 = 1,165 | 29,125,000 |
| 102 | 15 | 13 | 0 | 2 | 4 × 50 − 2 × 20 + 5 + 1,200 − 25 = 1,340 | 33,500,000 |
| 103 | 14 | 14 | 0 | 0 | 4 × 30 + 6 × 5 = 150 | 3,750,000 |
| 104 | 13 | 8 | 5 | 0 | 4 × 30 = 120 | 3,000,000 |
| **All** | **54** | **47** | **5** | **2** | **2,775** | **69,375,000** |

There are zero malformed or invalid rows. The two pure POS errors each have two comma-separated reasons in one quoted CSV field. The Sunday 21:00 Seattle fraud also contains a POS error. Three rows have an error flag but only two receive POS_ERROR as their primary reason.

## Expected analytics

Use event time from the CSV for Q1–Q9. Use Kafka timestamps for measuring display latency. The generated patterns test the analysis logic and cannot establish real-world fraud or demographic trends.

| Question | Expected check |
|---|---|
| Q1 | Noon leads with 16 of 47 successful transactions. Include all 24 hours when computing hourly anomalies. |
| Q2 | Miami leads with 63,375,000 VND. Seattle has 4,750,000 VND. Report ONLINE separately at 1,250,000 VND. State and ZIP allow location grouping. Population analysis needs a separate source. |
| Q3 | Seattle merchant 9001 leads by count with 22. Miami merchant 9002 leads by net value with 21 successes. |
| Q4 | Baseline 5/54 ≈ 9.26%. At a minimum of 20 attempts, Seattle 4/26 ≈ 15.38% exceeds the baseline and Miami 0/23 does not. Austin 1/1 and ONLINE 0/4 are too small. Each merchant maps to one city. |
| Q5 | Count three successes per User in a closed five-minute window. Friday User 101 switches cards at 10:00, 10:02 and 10:04, interleaved with User 102 at 10:01. User 103 spans exactly 300 seconds Saturday and 301 seconds Sunday. Only Friday and Saturday qualify. A three-minute window finds neither. |
| Q6 | With a test cutoff of 500 USD, two purchases qualify, both in Miami at 19:00 on the weekend. Exclude the Monday −25 USD return. |
| Q7 | All five fraud flags occur in hour 21. Four are in Seattle and one in Austin. Compare against the nine attempts in that hour. |
| Q8 | Friday and Monday together have 21 successes worth 265 USD. Saturday and Sunday have 26 worth 2,510 USD. Each group has two calendar days. |
| Q9 | User 104 has all five fraud flags and one raw error. User 102 has two raw errors. Mean counts per user are 1.25 fraud flags and 0.75 errors. Keep both flags for Q9 and count each attempt once. |

TV2 should read User and both flags from the Kafka input or the SCRUM-26 event table. The six-column Silver schema drops User. TV3 can compare aggregates to the JSON. TV4 should filter to one Gold period grain at a time.

## Verification on 31 December 2026

Seed 25 passed the four [synthetic data tests](../../tests/test_synthetic_data.py). The local Kafka 3.8.1 replay used a temporary broker, a fresh single-partition topic and 1–2 second configured delays. All 54 acknowledgments and 53 waits were recorded. The independent consumer returned the following result.

```text
PASS: 54 ordered UTF-8 JSON records match the source; partition=0 offsets=0..53.
```

This run covered the live Kafka boundary. The downstream checks used local Python functions. The full HDFS and Power BI demonstration belongs to SCRUM-19 and SCRUM-34.
