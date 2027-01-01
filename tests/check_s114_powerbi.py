"""S1-14: compare table data exported from Power BI with the Gold CSV, row by row.

Export the reconciliation table once per grain (visual menu > Export data > .csv),
then run from the repository root:

    python tests/check_s114_powerbi.py day.csv month.csv year.csv

Gold is read from HDFS over WebHDFS. Use --gold to compare with a local file.
For an export taken with slicers applied, repeat them as --merchant and --period.
"""

import argparse
import csv
import io
import os
import re
import sys
from pathlib import Path
from urllib.request import urlopen

GOLD_COLUMNS = ["period_grain", "period_start", "merchant_name",
                "total_amount_vnd", "transaction_count"]
EXPORT_COLUMNS = ["Period", "merchant_name", "Total VND", "Transactions"]
GRAINS = ("day", "month", "year")


def default_gold():
    base = os.environ.get("HDFS_WEBHDFS_URL", "http://localhost:9870").rstrip("/")
    folder = os.environ.get("HDFS_GOLD_DIR", "/credit_card/gold").strip("/")
    return f"{base}/webhdfs/v1/{folder}/merchant_totals.csv?op=OPEN"


def read_text(source):
    if re.match(r"https?://", str(source)):
        with urlopen(source, timeout=30) as response:
            return response.read().decode("utf-8-sig")
    return Path(source).read_text(encoding="utf-8-sig")


def whole(text):
    """Parse a whole number, allowing thousands separators and a zero fraction."""
    value = text.strip().replace("\u2212", "-")
    if re.fullmatch(r"-?\d{1,3}(?:([.,\s])\d{3})(?:\1\d{3})*", value):
        value = re.sub(r"[.,\s]", "", value)
    else:
        value = re.sub(r"[.,]0+$", "", value)
    if not re.fullmatch(r"-?\d+", value):
        raise ValueError(f"Not a whole number: {text!r}")
    return int(value)


def parse_period(text):
    """Turn dd/MM/yyyy, MM/yyyy or yyyy into (grain, ISO period_start)."""
    parts = re.split(r"[/.-]", text.strip())
    if [len(p) for p in parts] not in ([4], [2, 4], [2, 2, 4]) or not all(
            p.isdecimal() for p in parts):
        raise ValueError(f"Unexpected Period value: {text!r}")
    grain = {3: "day", 2: "month", 1: "year"}[len(parts)]
    return grain, "-".join((parts[::-1] + ["01", "01"])[:3])


def load_gold(text):
    """Return {grain: {(period_start, merchant): (vnd, count)}} after basic checks."""
    reader = csv.reader(io.StringIO(text, newline=""))
    if next(reader, None) != GOLD_COLUMNS:
        raise ValueError(f"Gold header must be {','.join(GOLD_COLUMNS)}")
    gold = {grain: {} for grain in GRAINS}
    for grain, start, merchant, vnd, count in reader:
        if (start, merchant) in gold[grain]:
            raise ValueError(f"Duplicate Gold row: {grain} {start} {merchant}")
        gold[grain][start, merchant] = int(vnd), int(count)
    if not gold["day"]:
        raise ValueError("Gold has no data rows")
    if len({totals(rows) for rows in gold.values()}) != 1:
        raise ValueError("Gold grains disagree: "
                         + str({grain: totals(rows) for grain, rows in gold.items()}))
    return gold


def load_export(text):
    """Return (grain, {(period_start, merchant): (vnd, count)}) from one export."""
    header = text.split("\n", 1)[0]
    delimiter = max(",;\t", key=header.count)
    reader = csv.DictReader(io.StringIO(text, newline=""), delimiter=delimiter)
    missing = [name for name in EXPORT_COLUMNS if name not in (reader.fieldnames or [])]
    if missing:
        raise ValueError(f"Export is missing columns {missing}, found {reader.fieldnames}")
    rows, grains = {}, set()
    for row in reader:
        if row["Period"] == "Total":
            continue
        grain, start = parse_period(row["Period"])
        key = start, row["merchant_name"]
        if key in rows:
            raise ValueError(f"Duplicate export row: {row['Period']} {row['merchant_name']}")
        grains.add(grain)
        rows[key] = whole(row["Total VND"]), whole(row["Transactions"])
    if len(grains) != 1:
        raise ValueError(f"Export must contain exactly one grain, found {sorted(grains)}")
    return grains.pop(), rows


def totals(rows):
    return sum(v for v, _ in rows.values()), sum(c for _, c in rows.values())


def differences(expected, actual):
    for key in sorted(expected.keys() | actual.keys()):
        if expected.get(key) != actual.get(key):
            yield key, expected.get(key), actual.get(key)


def check(name, text, gold, merchant=None, period=None, limit=20):
    """Print the result for one export and return True when every row matches."""
    grain, actual = load_export(text)
    wanted = parse_period(period) if period else None
    if wanted and wanted[0] != grain:
        raise ValueError(f"--period {period} is a {wanted[0]}, but the export has grain {grain}")
    expected = {key: value for key, value in gold[grain].items()
                if (not wanted or key[0] == wanted[1]) and (not merchant or key[1] == merchant)}
    found = list(differences(expected, actual))
    for label, rows in (("gold", expected), ("powerbi", actual)):
        vnd, count = totals(rows)
        print(f"  {label:<8} rows={len(rows):,} sum_vnd={vnd:,} transactions={count:,}")
    for (start, who), want, got in found[:limit]:
        print(f"  DIFF {start} {who}: gold={want or 'missing'} powerbi={got or 'missing'}")
    if len(found) > limit:
        print(f"  ... {len(found) - limit:,} more")
    print(f"{'FAIL' if found else 'PASS'} {grain}: {name} ({len(found):,} differing rows)")
    return not found


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("exports", nargs="+", help="CSV files exported from the Power BI table")
    parser.add_argument("--gold", default=default_gold(), help="Gold URL or path (default: %(default)s)")
    parser.add_argument("--merchant", help="Merchant slicer value used for the export")
    parser.add_argument("--period", help="Period slicer value, for example 09/2002")
    # Merchant IDs can start with "-", which argparse would read as an option.
    argv = list(sys.argv[1:] if argv is None else argv)
    for i in range(len(argv) - 1, 0, -1):
        if argv[i - 1] == "--merchant":
            argv[i - 1:i + 1] = [f"--merchant={argv[i]}"]
    args = parser.parse_args(argv)

    passed = True
    try:
        gold = load_gold(read_text(args.gold))
        print(f"Gold: {args.gold}")
        for name in args.exports:
            passed &= check(name, read_text(name), gold, args.merchant, args.period)
    except (OSError, ValueError, KeyError) as exc:
        print(f"ERROR {exc}", file=sys.stderr)
        return 2
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
