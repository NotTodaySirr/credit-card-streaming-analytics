"""Time a fresh 54-row S2-03 replay from Kafka timestamp to first HTTP read."""

import argparse
import json
import math
import os
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data/sample"
sys.path.insert(0, str(ROOT))


def verify_summary(summary, expected):
    metrics = dict(attempt_count=expected["attempts"], success_count=expected["success"],
                   net_amount_vnd=expected["net_vnd"], fraud_count=expected["FRAUD"],
                   pos_error_count=expected["POS_ERROR"], return_count=1)
    for key, value in metrics.items():
        if summary[key] != value:
            raise AssertionError(f"{key}: expected {value}, got {summary[key]}")
    print("PASS summary", json.dumps(summary))


def measure(read, publish, count):
    if read("receipts"):
        raise ValueError("Use a fresh isolated topic for latency measurement")
    observed = {}
    deadline = time.monotonic() + 360
    with ThreadPoolExecutor(max_workers=1) as executor:
        delivery = executor.submit(publish)
        while len(observed) < count:
            if delivery.done() and delivery.result() != 0:
                raise RuntimeError("Producer failed")
            if time.monotonic() > deadline:
                raise TimeoutError(f"Only observed {len(observed)} of {count} offsets")
            receipts = read("receipts")
            now = time.time_ns() // 1_000_000
            for row in receipts:
                key = row["partition"], row["offset"]
                if key in observed:
                    continue
                lag = now - row["kafka_ms"]
                if lag < 0:
                    raise ValueError("Negative latency. Check clock synchronization.")
                observed[key] = lag
                print(f"partition={key[0]} offset={key[1]} kafka_ms={row['kafka_ms']} "
                      f"read_ms={now} latency_ms={lag}", flush=True)
            time.sleep(0.1)
        if delivery.result() != 0 or set(observed) != {(0, i) for i in range(count)}:
            raise AssertionError("Expected one partition with contiguous offsets starting at zero")
    return sorted(observed.values())


def parse_args(argv=None):
    env = {**dotenv_values(ROOT / ".env.example", encoding="utf-8-sig"),
           **dotenv_values(ROOT / ".env", encoding="utf-8-sig"), **os.environ}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--url", default=f"http://127.0.0.1:{env['LIVE_API_HOST_PORT']}")
    parser.add_argument("--brokers", default=env["KAFKA_BOOTSTRAP_SERVERS_HOST"])
    parser.add_argument("--target-seconds", type=float, default=env["LIVE_TARGET_LATENCY_SECONDS"])
    parser.add_argument("--check-only", action="store_true", help="Reconcile without republishing")
    args = parser.parse_args(argv)
    if not args.topic.startswith("s203-test-"):
        parser.error("Use an isolated s203-test- topic")
    if not math.isfinite(args.target_seconds) or args.target_seconds <= 0:
        parser.error("--target-seconds must be finite and positive")
    return args


def main():
    args = parse_args()

    def read(endpoint):
        url = args.url.rstrip("/") + "/api/v1/" + endpoint + "?" + urlencode({"topic": args.topic})
        with urlopen(url, timeout=3) as response:
            return json.load(response)

    expected = json.loads((SAMPLE / "synthetic_expected_results.json").read_text())["total"]
    if not args.check_only:
        from producer import pos_producer

        def publish():
            return pos_producer.main(["--topic", args.topic, "--brokers", args.brokers,
                                      "--csv", str(SAMPLE / "synthetic_pos_transactions.csv")])

        values = measure(read, publish, expected["attempts"])
        p95 = values[math.ceil(0.95 * len(values)) - 1]
        print(f"feed_ms n={len(values)} min={min(values)} median={statistics.median(values)} "
              f"p95={p95} max={max(values)}")
        if p95 > args.target_seconds * 1000:
            raise AssertionError("Feed p95 exceeded target")
    verify_summary(read("summary"), expected)


if __name__ == "__main__":
    main()
