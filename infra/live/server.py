"""S2-03 demo service. Only publish the read listener to the host."""

import json
import os
import sqlite3
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.parse import parse_qs, urlsplit

from .store import LiveStore, validate_topic


class JsonHandler(BaseHTTPRequestHandler):
    def __init__(self, *args, store, **kwargs):
        self.store = store
        super().__init__(*args, **kwargs)

    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def reply(self, status, data):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


class Dashboard(JsonHandler):
    def __init__(self, *args, topic, diagnostics=False, **kwargs):
        self.topic = topic
        self.diagnostics = diagnostics
        super().__init__(*args, **kwargs)

    def do_GET(self):
        try:
            url = urlsplit(self.path)
            topic = parse_qs(url.query, keep_blank_values=True).get("topic", [self.topic])[0]
            if url.path == "/health":
                self.store.check()
                self.reply(200, {"status": "ok"})
            elif url.path == "/api/v1/summary":
                self.reply(200, self.store.summary(topic))
            elif self.diagnostics and url.path == "/api/v1/receipts":
                self.reply(200, self.store.receipts(topic))
            else:
                self.reply(404, {"error": "Unknown endpoint"})
        except ValueError as exc:
            self.reply(400, {"error": str(exc)})
        except sqlite3.Error:
            self.reply(503, {"error": "Storage unavailable"})


class Ingestion(JsonHandler):
    def do_POST(self):
        if self.path != "/internal/batches":
            return self.reply(404, {"error": "Unknown endpoint"})
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 256 * 1024:
                raise ValueError("Invalid batch size")
            events = json.loads(self.rfile.read(size))
            inserted = self.store.append(events)
            self.reply(200, {"inserted": inserted})
        except (ValueError, RecursionError):
            self.reply(400, {"error": "Invalid batch"})
        except sqlite3.Error:
            self.reply(503, {"error": "Storage unavailable"})


def main():
    store = LiveStore(os.environ["LIVE_DB_PATH"])
    dashboard = partial(Dashboard, store=store, topic=validate_topic(os.environ["KAFKA_TOPIC"]),
                        diagnostics=os.getenv("LIVE_DIAGNOSTICS") == "1")
    with ThreadingHTTPServer(("", 8090), dashboard) as reader, \
            ThreadingHTTPServer(("", 8091), partial(Ingestion, store=store)) as writer:
        Thread(target=writer.serve_forever, daemon=True).start()
        try:
            reader.serve_forever()
        finally:
            writer.shutdown()


if __name__ == "__main__":
    main()
