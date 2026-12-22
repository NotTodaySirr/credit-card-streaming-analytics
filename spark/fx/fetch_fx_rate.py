"""Daily Vietcombank USD/VND transfer rate."""
import argparse
import json
import logging
import os
import re
import uuid
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from html.parser import HTMLParser
from pathlib import Path
from urllib.request import urlopen


class ExchangePage(HTMLParser):
    table = None

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if tag == "input" and fields.get("id") == "currentDataExchange":
            self.table = json.loads(fields["value"])


def parse_api(body):
    root = ET.fromstring(body)
    day = datetime.strptime(root.findtext("DateTime").split()[0], "%m/%d/%Y")
    row = root.find("./Exrate[@CurrencyCode='USD']")
    if row is None:
        raise ValueError("Missing USD in XML")
    return day.date(), row.attrib["Transfer"]


def parse_page(body):
    page = ExchangePage()
    page.feed(body.decode("utf-8"))
    page.close()
    if page.table:
        for row in page.table["Data"]:
            if row["currencyCode"] == "USD":
                return datetime.fromisoformat(page.table["Date"]).date(), row["transfer"]
    raise ValueError("Missing USD in currentDataExchange")


def validate(value):
    if not re.fullmatch(r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]{1,2})?", str(value)):
        raise ValueError(f"Invalid USD/VND rate {value!r}")
    rate = Decimal(str(value).replace(",", ""))
    if rate <= 0:
        raise ValueError("Expected positive USD/VND rate")
    return float(rate)


def download(key):
    with urlopen(os.environ[key], timeout=15) as response:
        return response.read()


class LocalStore:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def names(self):
        return [p.name for p in self.root.iterdir()]

    def read(self, name):
        return (self.root / name).read_text(encoding="utf-8")

    def write(self, name, body):
        temp = self.root / ("." + uuid.uuid4().hex)
        temp.write_text(body, encoding="utf-8")
        temp.replace(self.root / name)


class HadoopStore:
    def __init__(self, spark):
        sc = spark.sparkContext
        hadoop = sc._jvm.org.apache.hadoop
        self.path = hadoop.fs.Path
        self.root = self.path(os.environ["HDFS_NAMENODE_URL"].rstrip("/") + "/" +
                              os.environ["HDFS_FX_DIR"].strip("/"))
        conf = sc._jsc.hadoopConfiguration()
        self.fs = self.root.getFileSystem(conf)
        self.context = hadoop.fs.FileContext.getFileContext(self.root.toUri(), conf)
        self.options = sc._gateway.new_array(hadoop.fs.Options.Rename, 1)
        self.options[0] = hadoop.fs.Options.Rename.OVERWRITE
        self.fs.mkdirs(self.root)

    def names(self):
        return [s.getPath().getName() for s in self.fs.listStatus(self.root)]

    def read(self, name):
        stream = self.fs.open(self.path(self.root, name))
        try:
            return stream.readLine()  # single ASCII JSON line
        finally:
            stream.close()

    def write(self, name, body):
        temp = self.path(self.root, "." + uuid.uuid4().hex)
        stream = self.fs.create(temp, False)
        try:
            stream.writeBytes(body)
        finally:
            stream.close()
        self.context.rename(temp, self.path(self.root, name), self.options)


def last_valid(store, today):
    for name in sorted(store.names(), reverse=True):
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}\.json", name):
            continue
        if name > f"{today}.json":
            continue
        body = store.read(name)
        try:
            record = json.loads(body)
            effective = date.fromisoformat(record["effective_date"])
            processed = date.fromisoformat(record["processing_date"])
            if (effective > processed or name != f"{processed}.json"
                    or record["currency"] != "USD/VND"
                    or record["source"] not in ("api", "scrape", "cached_last_valid")):
                raise ValueError("Invalid FX metadata")
            return effective, validate(record["rate"])
        except (KeyError, ValueError, TypeError) as exc:
            logging.error("Ignoring invalid FX file %s: %s", name, exc)
    return None


def run(store, today, fetch=download):
    previous = last_valid(store, today)
    for source, key, parse in [
        ("api", "VCB_FX_API_URL", parse_api),
        ("scrape", "VCB_FX_SCRAPE_URL", parse_page),
    ]:
        try:
            effective, raw = parse(fetch(key))
            rate = validate(raw)
            if effective > today or (previous and effective < previous[0]):
                raise ValueError(f"Future or outdated quote dated {effective}")
            break
        except Exception as exc:
            logging.error("Vietcombank %s failed: %s", source, exc)
    else:
        if not previous:
            raise RuntimeError("API and scrape failed. No valid USD/VND cache. Stop processing.")
        effective, rate = previous
        source = "cached_last_valid"
        logging.error("API and scrape failed. Reusing USD/VND %s from %s", rate, effective)

    result = dict(currency="USD/VND", processing_date=today.isoformat(),
                  effective_date=effective.isoformat(), rate=rate, source=source)
    body = json.dumps(result)
    store.write(f"{today}.json", body + "\n")
    logging.info("Saved %s", body)
    return result


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser()
    parser.add_argument("--local-dir", help="Use a local directory for testing")
    args = parser.parse_args()
    today = datetime.now(timezone(timedelta(hours=7))).date()
    if args.local_dir:
        run(LocalStore(args.local_dir), today)
    else:
        from pyspark.sql import SparkSession
        session = SparkSession.builder.appName("fetch_fx_rate").getOrCreate()
        try:
            run(HadoopStore(session), today)
        finally:
            session.stop()
