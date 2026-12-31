# S1-05 / SCRUM-8: POS CSV → Kafka

One source row becomes one UTF-8 JSON object on Kafka. Keep all 15 column names and all values as strings, including blank cells, quoted commas, leading zeros, refunds, fraud flags and POS errors. The source of truth is [the merged Kafka contract](../schemas/README.md). There is no transaction ID, currency conversion, filtering or deduplication at this stage.

For the 54-row multi-user demo, run `python -m producer.generate_synthetic_data --seed 25` from the repository root. See the [SCRUM-25 replay guide and hand calculations](../data/sample/S2-01-synthetic.md) for the isolated Kafka topic and expected Q1–Q9 results.

## Run from the repository root (PowerShell, Python 3.10+)

Only Kafka is needed. Use a new topic for each verification run, not the shared integration topic.

```powershell
docker compose --profile kafka up -d kafka
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r producer/requirements.txt
$python = ".\.venv\Scripts\python.exe"
$topic = "pos_check_" + [guid]::NewGuid().ToString("N")
$csv = "data/sample/sample_pos_transactions.csv"   # or any local source CSV
& $python -m producer.pos_producer --csv $csv --topic $topic
& $python tests/verify_pos_topic.py --csv $csv --topic $topic --brokers localhost:9092
```

If the S1-03 fixture is not yet merged into your checkout but the handoff commit is available locally, extract it into a temporary **file**, without changing branches or copying it into the repo:

```powershell
$csv = Join-Path $env:TEMP ("s105-" + [guid]::NewGuid().ToString("N") + ".csv")
python -c "import pathlib,subprocess,sys; pathlib.Path(sys.argv[1]).write_bytes(subprocess.check_output(['git','show','2e7f7bb5b54b0d7f0dfa535b0483e93e66b919ce:data/sample/sample_pos_transactions.csv']))" $csv
(Get-FileHash -Algorithm SHA256 $csv).Hash
```

Expected SHA-256: `67e547b5d4afc64833ae255d691d7632698a067a64104aadeecf7474145aac61`. Run the producer and verifier above with that `$csv`. Expect **13 broker acknowledgments, 12 wait lines in [1, 5] seconds, and 13 ordered records** matching every source field. No sleep precedes the first or follows the last event. The logged waits are the chosen simulator delays; wall-clock times also include acknowledgement and scheduling overhead. Eight successful downstream Silver rows is **not** the Kafka acceptance count.

## Configuration and reruns

Priority: CLI (`--csv`, `--brokers`, `--topic`) → process environment → repo-root `.env` → [.env.example](../.env.example). Inputs are `RAW_CSV_PATH`, `KAFKA_BOOTSTRAP_SERVERS_HOST`, `KAFKA_TOPIC`, `PRODUCER_MIN_DELAY_SEC` and `PRODUCER_MAX_DELAY_SEC`. Configured relative CSV paths resolve from repo root; an explicit relative `--csv` resolves from the current directory. From the host use the advertised **host** broker; for a client in the Compose network use `--brokers kafka:29092`. Start your normal integration run with `python -m producer.pos_producer` using the configured topic.

The simulator ensures the topic exists (one partition, replication factor one on this single-broker stack). Existing topics are not reconfigured. Each row goes to partition 0 and must be acknowledged before sending the next one. The client retries within a bounded delivery timeout; a malformed row or unconfirmed delivery stops the run with a nonzero status. Previously acknowledged records remain in Kafka. Replaying a CSV appends again; idempotent client retries do not deduplicate separate runs. The verification command reads a **fresh single-partition test topic** from offset zero without committing offsets. Do not reset shared topics or consumer checkpoints.

Offline unit tests (after dependency installation):

```powershell
& $python -m unittest discover -s tests -p 'test_*pos*.py' -v
```
