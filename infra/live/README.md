# S2-03 · Spark live feed for TV4

The live query consumes the same Kafka topic as Silver with an independent
checkpoint. Every second it checks for new messages. For each nonempty batch
it applies the existing Silver classification and rounding rules, then sends
one sanitized list of at most 500 attempts to the API. The API commits the
whole list to SQLite before it acknowledges delivery. Silver keeps its
30-second trigger and its existing Parquet, quarantine and results outputs.

## Run from the repository root in PowerShell

Prepare `.env` as described in the [project README](../../README.md). Add the
`LIVE_*` settings from [the template](../../.env.example) to an older file.
The commands below load template defaults before local overrides.

```powershell
docker compose --profile kafka --profile hdfs --profile spark --profile live up -d --build
Invoke-RestMethod http://127.0.0.1:8090/health
```

Follow the [HDFS setup](../../docs/handoff-S1-06-hdfs.md) on a new stack.
Create the topic with the [producer](../../producer/README.md) and ensure
[a valid FX quote](../../spark/fx/README.md) exists. For an isolated run,
use the [test recipe](../../tests/S2-03-run.md) instead of the default topic.

```powershell
docker exec --env-file .env.example --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" --conf spark.jars.ivy=/tmp/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 /opt/spark-apps/streaming/live_stream.py
```

Run the [Silver query](../../spark/streaming/README.md) separately for the daily
pipeline. Append `--available-now` to the live command for a finite catch-up run.
Run only one live writer per topic. A new checkpoint starts at the earliest
retained Kafka offset.

## TV4 read contract

```powershell
$api = "http://127.0.0.1:8090"
Invoke-RestMethod "$api/api/v1/summary"
# Supply an explicit topic when the Spark process overrides KAFKA_TOPIC.
Invoke-RestMethod "$api/api/v1/summary?topic=$topic"
```

Example after the 54-row synthetic replay at 25,000 VND/USD (illustrative timestamps).

```json
{
  "topic": "pos_transactions",
  "attempt_count": 54,
  "success_count": 47,
  "net_amount_vnd": 69375000,
  "fraud_count": 5,
  "pos_error_count": 2,
  "return_count": 1,
  "latest_kafka_ms": 1798726508121,
  "updated_at": "2026-12-31T14:15:13.000+00:00"
}
```

- Poll once per second from a local dashboard backend. Replace the displayed
  totals with every successful response. Do not add snapshots together.
  The API sends `Cache-Control: no-store`. For a browser UI use a same-origin proxy.
- Totals cover all stored attempts for the requested topic. Invalid records
  remain in Silver's quarantine path. Fraud takes precedence over POS error.
  Returns are successes with negative VND and reduce the net total.
- `latest_kafka_ms` is the largest Kafka timestamp in UTC epoch milliseconds.
  `updated_at` is the latest accepted batch's server receipt time in UTC.
  Both are null before the first valid attempt. Neither is the CSV transaction time.
  On HTTP failure retain the last good values, mark them stale and retry.
  An idle topic can also have an old timestamp. Health tests only the API and DB.
- Amounts are whole VND. SQLite stores their exact decimal digits and the service
  sums with Python integers. Use a lossless JSON parser for totals beyond
  JavaScript's safe integer range.
- No raw payloads, user or card identifiers enter the API. Host port 8090 is
  loopback-only. Spark posts to `/internal/batches` on the separate unpublished
  port 8091. This demo assumes a trusted Docker network.

## Configuration and recovery

| Variable | Default and use |
|---|---|
| `KAFKA_TOPIC` | `pos_transactions`, default summary and Spark input |
| `LIVE_API_HOST_PORT` | `8090`, local read port |
| `LIVE_API_INTERNAL_URL` | `http://live-api:8091`, Spark write base URL |
| `LIVE_TRIGGER_SECONDS` | `1`, positive integer |
| `LIVE_HTTP_TIMEOUT_SECONDS` | `3` per attempt |
| `LIVE_HTTP_MAX_RETRIES` | `3` retries after the initial request, with bounded backoff |
| `LIVE_DB_PATH` | `/var/lib/odap-live/events.db`, keep under the mounted `live_data` volume |
| `LIVE_DIAGNOSTICS` | `0`. Set to `1` for the test-only receipts route (latest 500 positions and Kafka times). |
| `LIVE_TARGET_LATENCY_SECONDS` | `3`, Kafka-to-API p95 ceiling. Reserve 2 more seconds for the proposed 5-second display target. |

For an outage, bring the API back and rerun the same live command with the
same topic and checkpoint. A failed delivery stops the live query after retries.
The key `(topic, partition, offset)` prevents duplicates if the commit succeeded
but its response was lost. Republishing the CSV produces new offsets. Use fresh
topic names and matching isolated paths for new experiments.

Keep the SQLite volume and `HDFS_CHECKPOINT_DIR/s2-03/<topic>` together. A
checkpoint alone cannot rebuild lost SQLite history. Each query pins the latest
valid rate in its own checkpoint per batch. A quote change between the two
queries can cause different VND results for boundary events. Use a fixed quote
for reconciliation. The service scans one topic per read and retains its history.
This is sized for the project's single POS demo, with no automatic retention.
