import json
import unittest
from datetime import date, timedelta
from tempfile import TemporaryDirectory
from unittest.mock import Mock

from spark.fx.fetch_fx_rate import LocalStore, run


DAY = date(2026, 12, 21)
XML = b"""<ExrateList><DateTime>12/21/2026 11:57:01 AM</DateTime>
<Exrate CurrencyCode="EUR" Transfer="30,000.00"/>
<Exrate CurrencyCode="USD" Transfer="25,920.00" Sell="26,300.00"/></ExrateList>"""
PAGE = b"""<input id='currentDataExchange' value='{
  "Date":"2026-12-21T00:00:00",
  "Data":[{"currencyCode":"USD","transfer":"25921.50"}]
}'>""".replace(b'"', b'&quot;')


class TestDailyFX(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = LocalStore(temp.name)

    def test_api_only(self):
        fetch = Mock(return_value=XML)
        result = run(self.store, DAY, fetch)
        fetch.assert_called_once_with("VCB_FX_API_URL")
        self.assertEqual(result, dict(currency="USD/VND", rate=25920,
                                      effective_date=str(DAY), processing_date=str(DAY),
                                      source="api"))
        self.assertEqual(json.loads(self.store.read(f"{DAY}.json")), result)

    def test_scrape_on_timeout_or_invalid_xml_rate(self):
        for failure in (TimeoutError(), XML.replace(b"25,920.00", b"0"), b"<bad"):
            with self.subTest(failure=failure), self.assertLogs(level="ERROR"):
                fetch = Mock(side_effect=[failure, PAGE])
                result = run(self.store, DAY, fetch)
                fetch.assert_called_with("VCB_FX_SCRAPE_URL")
                self.assertEqual(result["source"], "scrape")
                self.assertEqual(result["rate"], 25921.5)
        self.assertEqual(self.store.names(), [f"{DAY}.json"])

    def test_outage_across_days_skips_corrupt_cache(self):
        original = run(self.store, DAY, Mock(return_value=XML))
        self.store.write("2026-12-22.json", "broken")
        with self.assertLogs(level="ERROR") as logs:
            result = run(self.store, DAY + timedelta(days=2), Mock(side_effect=TimeoutError))
        self.assertIn("API and scrape failed", " ".join(logs.output))
        self.assertEqual(result, dict(original, processing_date="2026-12-23",
                                      source="cached_last_valid"))
        self.assertEqual(json.loads(self.store.read(f"{DAY}.json")), original)

    def test_no_usable_cache(self):
        with self.assertLogs(level="ERROR"), self.assertRaisesRegex(RuntimeError, "No valid"):
            run(self.store, DAY - timedelta(days=1), Mock(side_effect=[XML, PAGE]))
        self.assertEqual(self.store.names(), [])
