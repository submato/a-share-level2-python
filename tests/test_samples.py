import gzip
import json
import os
from contextlib import nullcontext
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from urllib.error import HTTPError

import dataflow_l2 as sdk


URL = "https://level2.dataflowserver.org/products/level2/api/sample/trades.csv"
ROW = '000001,093000000,"a,b"\r\n'
CSV = ("\ufeffcode,time,note\r\n" + ROW * 100).encode()


class Samples(TestCase):
    def setUp(self):
        self.cache = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        self.get = self.enterContext(patch.object(sdk, "urlopen"))
        self.enterContext(patch.object(sdk.Level2, "_post", side_effect=AssertionError))
        self.client = sdk.Level2(cache_dir=self.cache)

    def test_public_csv_and_cache(self):
        self.get.return_value = BytesIO(CSV)
        rows = self.client.sample_trades()
        self.assertEqual(len(rows), 100)
        self.assertEqual(rows[0], {"code": "000001", "time": "093000000", "note": "a,b"})
        self.assertEqual(sdk.Level2(cache_dir=self.cache, api_key="unused").sample_trades(), rows)
        self.get.assert_called_once_with(URL + "?client=sdk", timeout=15)

    def test_only_cold_public_reads_have_a_client_label(self):
        with self.assertRaises(ValueError):
            sdk.Level2(sample_client="private")
        self.get.return_value = BytesIO(CSV)
        sdk.Level2(cache_dir=self.cache, sample_client="mcp").sample_trades()
        self.get.assert_called_once_with(URL + "?client=mcp", timeout=15)
        self.get.side_effect = AssertionError("cache hit must stay offline")
        self.client.sample_trades()
        self.assertEqual(self.client.cache_hits, {"sample": 1, "download": 0, "empty": 0})
        with TemporaryDirectory() as cache:
            self.get.side_effect = [BytesIO(CSV)]
            sdk.Level2(cache_dir=cache, sample_client=None).sample_trades()
            self.get.assert_called_with(URL, timeout=15)

    def test_repair_cache_and_separate_samples_by_origin(self):
        self.get.side_effect = [BytesIO(CSV) for _ in range(3)]
        self.client.sample_trades()
        next(self.cache.glob("*.csv")).write_bytes(b"invalid")
        self.client.sample_trades()
        sdk.Level2("https://sample.example", self.cache).sample_trades()
        self.assertEqual(self.get.call_count, 3)

    def test_invalid_and_unavailable_samples_are_not_cached(self):
        invalid = [b"", b"a,a\n" + b"x,y\n" * 100, CSV + ROW.encode(),
                   CSV[:-20], b"a,b\nx\n", b'a,b\n"x', b"x" * (1024**2 + 1)]
        for payload in invalid:
            self.get.return_value = BytesIO(payload)
            with self.assertRaises(ValueError):
                self.client.sample_trades()
        self.get.side_effect = HTTPError(URL, 404, "Not Found", {}, None)
        with self.assertRaises(HTTPError):
            self.client.sample_trades()
        self.assertFalse(list(self.cache.glob("*.csv")))

    def test_summary(self):
        for days in (True, 0, 2, "1"):
            with self.assertRaises(ValueError):
                self.client.sample(days)
        self.get.assert_not_called()
        for days in (1, 5, 23, 243):
            summary = {"symbol": "600519.SH", "trade_rows": 10, "trading_days": days}
            self.get.return_value = BytesIO(json.dumps(summary).encode())
            self.assertEqual(self.client.sample(days), summary)
            self.assertEqual(self.client.sample(days), summary)
        self.assertEqual(self.get.call_count, 4)

    def test_dataframe_types_and_empty_result(self):
        path = self.cache / "test.csv.gz"
        path.write_bytes(gzip.compress(b"ex_code,time,trade_id\n000001,093000000,9007199254740993\n"))
        args = ("000001.SZ", "2025-01-02", "2025-01-02")
        with patch.object(self.client, "_download", side_effect=[nullcontext(path), nullcontext(None)]):
            frame = self.client.query(*args)
            self.assertEqual(frame.loc[0, "ex_code"], "000001")
            self.assertEqual(frame.loc[0, "time"], "093000000")
            self.assertEqual(int(frame.loc[0, "trade_id"]), 9007199254740993)
            self.assertEqual(list(self.client.query(*args, fields=["time"]).columns), ["time"])
