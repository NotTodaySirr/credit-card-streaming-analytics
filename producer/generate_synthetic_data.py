"""S2-01: generate a repeatable, fictional POS feed for the HD10 analytics demo."""

import argparse
import csv
import json
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SEED = 25
DEFAULT_OUTPUT = ROOT / "data/sample/synthetic_pos_transactions.csv"

# Merchant ID, city, state, ZIP, MCC. No real card or customer identifiers.
SEATTLE = ("9001", "Seattle", "WA", "98101", "5411")
MIAMI = ("9002", "Miami", "FL", "33101", "5732")
ONLINE = ("9003", "ONLINE", "", "", "5999")
AUSTIN = ("9004", "Austin", "TX", "78701", "5812")


def transaction(day, clock, user, merchant, usd, *, card="01", fraud=False, error=""):
    """January 1–4, 2027 covers Friday through Monday. POS fields are strings."""
    name, city, state, zipcode, mcc = merchant
    return {
        "User": str(user), "Card": card, "Year": "2027", "Month": "1", "Day": str(day),
        "Time": clock, "Amount": f"${usd}.00",
        "Use Chip": "Online Transaction" if merchant == ONLINE else "Chip Transaction",
        "Merchant Name": name, "Merchant City": city, "Merchant State": state,
        "Zip": zipcode, "MCC": mcc, "Errors?": error, "Is Fraud?": "Yes" if fraud else "No",
    }


def generate_rows(seed: int) -> list[dict[str, str]]:
    # Vary only the seconds of routine events. Counts, money and edge cases stay fixed.
    rng = random.Random(seed)

    def at(hour_minute):
        return f"{hour_minute}:{rng.randrange(60):02d}"

    rows = []
    for day in range(1, 5):
        rows.extend([
            transaction(day, at("08:00"), 101, SEATTLE, 10),
            transaction(day, at("08:30"), 102, MIAMI, 20),
            transaction(day, at("12:00"), 102, SEATTLE, 10),
            transaction(day, at("12:15"), 103, MIAMI, 20),
            transaction(day, at("12:30"), 103, SEATTLE, 10),
            transaction(day, at("12:45"), 104, MIAMI, 20),
            transaction(day, at("18:00"), 104, SEATTLE, 10),
            transaction(day, at("18:30"), 101, MIAMI, 20),
            transaction(day, at("21:00"), 104, SEATTLE, 10, fraud=True,
                        error="Bad PIN" if day == 3 else ""),
            transaction(day, at("21:30"), 102, MIAMI, 20,
                        error="Bad PIN,Insufficient Balance" if day in (1, 4) else ""),
        ])

    # User 101 switches cards. User 102 shares the card label but not the burst.
    rows.extend([
        transaction(1, "10:00:00", 101, ONLINE, 10),
        transaction(1, "10:01:00", 102, ONLINE, 5),
        transaction(1, "10:02:00", 101, ONLINE, 15, card="02"),
        transaction(1, "10:04:00", 101, ONLINE, 20),
        transaction(2, "19:00:00", 101, MIAMI, 1000),
        transaction(3, "19:00:00", 102, MIAMI, 1200),
        transaction(4, "14:00:00", 102, MIAMI, -25),
        transaction(4, "21:55:00", 104, AUSTIN, 30, fraud=True),
    ])
    # A closed five-minute window includes Saturday's third event but excludes Sunday's.
    for day, last in [(2, "16:05:00"), (3, "16:05:01")]:
        for clock in ("16:00:00", "16:02:00", last):
            rows.append(transaction(day, clock, 103, SEATTLE, 5))

    return sorted(rows, key=lambda row: (int(row["Day"]), row["Time"]))


def write_csv(path: Path, seed: int) -> None:
    schema = json.loads((ROOT / "schemas/kafka.schema.json").read_text(encoding="utf-8"))
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=schema["required"], lineterminator="\n")
        writer.writeheader()
        writer.writerows(generate_rows(seed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    write_csv(args.output, args.seed)
    print(f"Wrote {args.output} (seed={args.seed})")


if __name__ == "__main__":
    main()
