import contextlib
import csv
import io
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import check_s114_powerbi as s114

GOLD = Path(__file__).resolve().parents[1] / "data/sample/sample_gold_merchant_totals.csv"
MERCHANT = "-727612092139916043"


def export(grain, number=str, delimiter=",", keep=lambda row: True):
    """Build what Power BI exports for one grain of the sample Gold."""
    out = io.StringIO()
    writer = csv.writer(out, delimiter=delimiter)
    writer.writerow(s114.EXPORT_COLUMNS)
    with GOLD.open(encoding="utf-8", newline="") as source:
        for row in csv.DictReader(source):
            if row["period_grain"] == grain and keep(row):
                parts = row["period_start"].split("-")[::-1]
                period = "/".join(parts[{"day": 0, "month": 1, "year": 2}[grain]:])
                writer.writerow([period, row["merchant_name"],
                                 number(int(row["total_amount_vnd"])), row["transaction_count"]])
    return out.getvalue()


class PowerBiCheckTests(unittest.TestCase):
    def run_main(self, text, *options, gold=GOLD):
        output = io.StringIO()
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "export.csv"
            path.write_text(text, encoding="utf-8-sig", newline="")
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
                code = s114.main([str(path), "--gold", str(gold), *options])
        return code, output.getvalue()

    def test_every_grain_matches(self):
        for grain, rows in (("day", 7), ("month", 6), ("year", 5)):
            with self.subTest(grain=grain):
                code, output = self.run_main(export(grain))
                self.assertEqual(code, 0, output)
                self.assertIn(f"powerbi  rows={rows} sum_vnd=10,084,500 transactions=8", output)

    def test_formatted_numbers_and_semicolons(self):
        for number in (lambda n: f"{n:,}", lambda n: f"{n:,}".replace(",", "."), lambda n: f"{n}.0"):
            code, output = self.run_main(export("day", number, ";"))
            self.assertEqual(code, 0, output)

    def test_reports_changed_missing_and_extra_rows(self):
        text = export("day").replace("3352250", "3352251").replace("-2475000", "2475000")
        code, output = self.run_main(text)
        self.assertEqual(code, 1)
        self.assertIn("(2 differing rows)", output)
        lines = export("day").splitlines()
        code, output = self.run_main("\n".join(lines[:-1] + ["04/01/2003,new,5,1"]))
        self.assertEqual(code, 1)
        self.assertIn("powerbi=missing", output)
        self.assertIn("gold=missing", output)

    def test_rounded_merchant_id_fails(self):
        code, output = self.run_main(export("year").replace(MERCHANT, "-727612092139916000"))
        self.assertEqual(code, 1, output)

    def test_slicers(self):
        text = export("month", keep=lambda r: r["merchant_name"] == MERCHANT)
        self.assertEqual(self.run_main(text)[0], 1)
        self.assertEqual(self.run_main(text, "--merchant", MERCHANT)[0], 0)
        text = export("month", keep=lambda r: r["period_start"] == "2002-09-01")
        self.assertEqual(self.run_main(text, "--period", "09/2002")[0], 0)
        self.assertEqual(self.run_main(text, "--period", "2002")[0], 2)

    def test_rejects_unusable_input(self):
        mixed = export("day") + export("year").split("\n", 1)[1]
        duplicate = export("day") + export("day").splitlines()[1]
        for text in (mixed, duplicate, "a,b\n1,2\n", export("day", keep=lambda r: False)):
            self.assertEqual(self.run_main(text)[0], 2)

    def test_rejects_inconsistent_gold(self):
        text = GOLD.read_text(encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "disagree"):
            s114.load_gold(text.replace("3352250", "3352251", 1))
        with self.assertRaisesRegex(ValueError, "header"):
            s114.load_gold(text.split("\n", 1)[1])

    def test_whole(self):
        for text, value in (("0", 0), ("-2475000", -2475000), ("1,234,567", 1234567),
                            ("1.234", 1234), ("12.00", 12)):
            self.assertEqual(s114.whole(text), value)
        for text in ("1.2E+10", "", "12.5", "1,234.567"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                s114.whole(text)

    def test_reads_gold_through_webhdfs_redirect(self):
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path.startswith("/webhdfs"):
                    self.send_response(307)
                    self.send_header("Location", "/datanode")
                    self.end_headers()
                else:
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(GOLD.read_bytes())

            def log_message(self, *args):
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            url = f"http://127.0.0.1:{server.server_port}/webhdfs/v1/gold.csv?op=OPEN"
            self.assertEqual(self.run_main(export("day"), gold=url)[0], 0)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
