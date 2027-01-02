# SCRUM-27 · Live feed verification, 31 December 2026

TV1 on `feature/S2-03-realtime-dashboard-feed`, based on `2f897a8`.
Windows, Docker Desktop, Kafka 3.8.1, Spark 3.5.4, Hadoop 3.3.6, Python 3.12 API.
Topic `s203-test-mybn96fg`, partition 0. HDFS root `/tmp/s203-test-mybn96fg`.
Both queries ran on `local[2]` inside the Spark master container, with the
same isolated 25,000 VND/USD test quote. The normal Silver trigger was 30 seconds.
The separate live trigger was one second. The producer used its 1–5 second delays.

## Results

- **54/54 offsets observed.** [Raw timings](S2-03-latency.csv) contain UTC epoch
  milliseconds from the Kafka record and the first host HTTP read of its
  committed position. The probe paused 100 ms between requests. The readings
  include polling delay. The first transaction took 5,222 ms including the
  first nonempty Spark batch. Some batches exceeded the one-second trigger.
- **Proposed feed goal met.** Minimum 867 ms, median 1,857 ms, nearest-rank p95
  2,688 ms (52nd of 54), maximum 5,222 ms. The 5-second display goal budgets
  roughly three seconds for the feed, one second for TV4 polling and one second
  for rendering and variation. This run measured only Kafka to readable data.
  TV4 still needs to confirm the target and measure through screen rendering.
- **Totals matched.** The [fixture](../data/sample/synthetic_expected_results.json)
  produced 47 successes including one refund, 5 fraud, 2 primary POS errors,
  net 69,375,000 VND. The 13-row local regression also passed with two invalid
  records excluded and 10,084,500 VND net.
- **API outage.** Stopped the API and sent the extra $10 purchase at offset 54.
  The live job failed after retries (Docker DNS unavailable). Silver batch 7
  wrote one success and one transaction result. While the API remained offline,
  [Gold](../spark/batch/aggregate_merchant_totals.py) reconciled 48 successes
  worth 69,625,000 VND and published `GOLD/merchant_totals.csv` with 9 daily,
  3 monthly and 3 yearly rows. No daily DAG or Power BI refresh was triggered.
- **Recovery and replay.** Recreated the API with diagnostics disabled and
  verified that the volume still held the initial 54 attempts. The live job
  resumed from the original checkpoint and reported `batch=55 attempts=1 inserted=1`.
  The snapshot reached 55 attempts, 48 successes and 69,625,000 VND, matching
  Gold. A second run with a separate fresh checkpoint replayed all offsets
  (`batch=0 attempts=55 inserted=0`). The complete snapshot remained unchanged.

## Reproduce the run

Use PowerShell at the project root, Docker Desktop and the [producer environment](../producer/README.md).
Set up the [live service](../infra/live/README.md). Enable diagnostics for this test only.
Use a fresh topic each time. The two streaming queries must use the same topic and test paths.
Run the setup once and copy the variable assignments with the same literal topic to the other terminals.

```powershell
$env:LIVE_DIAGNOSTICS = "1"
docker compose --profile kafka --profile hdfs --profile spark --profile live up -d --build
$topic = "s203-test-" + [guid]::NewGuid().ToString("N")
$topic
docker exec odap-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic $topic --partitions 1 --replication-factor 1
$base = "/tmp/$topic"
$today = Get-Date -Format "yyyy-MM-dd"
$fx = @{processing_date=$today; effective_date=$today; source="api"; currency="USD/VND"; rate=25000} | ConvertTo-Json -Compress
docker exec odap-namenode hdfs dfs -mkdir -p "$base/FX"
$fx | docker exec -i odap-namenode hdfs dfs -put - "$base/FX/$today.json"
```

The synthetic quote uses the format expected by the FX reader. It is never written to the shared FX directory.
Use the following variables in each Spark terminal.

```powershell
$base = "/tmp/$topic"
$sparkEnv = @("--env-file",".env.example","--env-file",".env","-e","KAFKA_TOPIC=$topic")
foreach ($name in "FX","GOLD","SILVER","CHECKPOINT","QUARANTINE","TRANSACTION_RESULTS") {
    $sparkEnv += @("-e","HDFS_${name}_DIR=$base/$name")
}
$submit = @("odap-spark-master","/opt/spark/bin/spark-submit","--master","local[2]","--conf","spark.jars.ivy=/tmp/ivy","--packages","org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4")
$live = "/opt/spark-apps/streaming/live_stream.py"

# Terminal A
docker exec @sparkEnv @submit $live

# Terminal B
docker exec @sparkEnv @submit /opt/spark-apps/streaming/silver_stream.py
```

After both queries start, use a third terminal to run the probe. The probe
publishes the CSV once. It requires a fresh, empty single-partition topic.
The probe loads `.env.example`, then `.env`, then process environment variables.
Use `--url`, `--brokers` and `--target-seconds` to override those settings.
The default feed budget is now 3 seconds. The original run used a 5-second
ceiling and its measured p95 also passes the tighter feed budget.

```powershell
$python = ".\.venv\Scripts\python.exe"
& $python -B tests/check_s203_live.py --topic $topic
& $python -B tests/check_s203_live.py --topic $topic --check-only
```

### Interrupt and recover

Run only against a development stack where the live API can be interrupted.
After confirming the 54-row totals, stop just the API. Send the first $10 purchase
as a new transaction. It gets a new offset. Wait for Silver to publish it
and the live query to exhaust its retries. Keep the same test variables.

```powershell
docker compose --profile live stop live-api
$extra = "$env:TEMP/$topic.csv"
Get-Content data/sample/synthetic_pos_transactions.csv -First 2 | Set-Content -Encoding utf8 $extra
& $python -m producer.pos_producer --csv $extra --topic $topic --brokers localhost:9092
# In Terminal A with the same Spark environment, after Silver processes offset 54
docker exec @sparkEnv odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/spark-apps/batch/aggregate_merchant_totals.py
docker exec odap-namenode hdfs dfs -cat "$base/GOLD/merchant_totals.csv"

$env:LIVE_DIAGNOSTICS = "0"
docker compose --profile live up -d --wait live-api
$read = "http://127.0.0.1:8090/api/v1/summary?topic=$topic"
Invoke-RestMethod $read
docker exec @sparkEnv @submit $live --available-now
if ($LASTEXITCODE) { throw "Recovery failed" }
$recovered = Invoke-RestMethod $read
if ($recovered.attempt_count -ne 55 -or $recovered.success_count -ne 48 -or $recovered.net_amount_vnd -ne 69625000) {
    throw "Recovered totals differ"
}
# Force the same Kafka positions through the live API again with a separate test checkpoint.
docker exec @sparkEnv -e "HDFS_CHECKPOINT_DIR=$base/REPLAY" @submit $live --available-now
if ($LASTEXITCODE) { throw "Replay failed" }
if (($recovered | ConvertTo-Json) -ne ((Invoke-RestMethod $read) | ConvertTo-Json)) {
    throw "Replay changed the snapshot"
}
```
