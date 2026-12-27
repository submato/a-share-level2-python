import csv
import base64
import gzip
import json
import os
import sys
import warnings
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from http.client import HTTPResponse, RemoteDisconnected
from http.server import BaseHTTPRequestHandler, HTTPServer
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Thread
from unittest import TestCase
from unittest.mock import Mock, patch

import pandas as pd
import pyarrow as pa
import pyarrow.csv as arrow_csv
import pyarrow.parquet as pq
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

import dataflow_l2 as sdk


def response(status=200, body=b"", **headers):
    """Parse a synthetic HTTP response using the real client, without a socket."""
    if isinstance(body, dict):
        body = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    headers.setdefault("Content-Length", len(body))
    head = f"HTTP/1.1 {status} Test\r\n"
    head += "".join(f"{name}: {value}\r\n" for name, value in headers.items())
    socket = Mock()
    socket.makefile.return_value = BytesIO(head.encode() + b"\r\n" + body)
    result = HTTPResponse(socket)
    result.begin()
    return result


class Level2DownloadTests(TestCase):
    args = ("600519.SH", "2025-03-03", "2025-03-04")
    request_id = "32ebbdfe-c891-4c99-abab-aa09c0278463"

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cache = Path(tmp.name)
        self.enterContext(patch.dict(os.environ, LEVEL2_API_KEY="dedicated-key",
                                     LEVEL2_EDGE_ORIGIN="https://edge.example/"))
        self.https = self.enterContext(patch.object(sdk, "HTTPSConnection"))
        self.http = self.enterContext(patch.object(sdk, "HTTPConnection"))
        self.connection = self.https.return_value
        self.enterContext(patch.object(sdk, "_CHUNK", 17))
        self.csv = gzip.compress(b"symbol,price\n600519.SH,1520\n")
        key = AESGCM.generate_key(bit_length=256)
        nonce = os.urandom(12)
        self.wire = nonce + AESGCM(key).encrypt(nonce, self.csv, None)
        self.receipt = {"key": key.hex(), "bytes": len(self.csv)}

    def client_for(self, **kwargs):
        if kwargs.get("edge_origin") != sdk._SITE:
            # The private fixture serves the old encrypted transport.
            kwargs.setdefault("delivery", "v2")
        return sdk.Level2("https://china.example", self.cache, **kwargs)

    def query(self, wire=None, **overrides):
        headers = {
            "Content-Type": "application/octet-stream",
            "Content-Length": len(self.wire),
            "X-Request-ID": self.request_id,
            "X-Result-Bytes": len(self.csv),
        }
        headers.update(overrides)
        return response(body=self.wire if wire is None else wire, **headers)

    def paths(self):
        return [call.args[1] for call in self.connection.request.call_args_list]

    @staticmethod
    def parquet(**columns):
        sink = BytesIO()
        pq.write_table(pa.table(columns), sink, compression="zstd")
        return sink.getvalue()

    def delivery(self, payload, hint="csv.gz"):
        key = AESGCM.generate_key(bit_length=256)
        nonce = os.urandom(12)
        wire = nonce + AESGCM(key).encrypt(nonce, payload, None)
        query = self.query(wire, **{"Content-Length": len(wire), "X-Result-Bytes": len(payload),
                                    "X-Result-Format": hint})
        return query, response(body={"key": key.hex(), "bytes": len(payload)})

    def test_balance_hint_only_on_official_query_without_replaying_post(self):
        self.connection.getresponse.side_effect = [
            response(402, {"error": "estimated 999 bytes"}),
            response(402, {"error": "insufficient balance"}),
        ]
        official = sdk.Level2(cache_dir=self.cache, edge_origin="https://level2.dataflowserver.org")
        with self.assertRaises(sdk.Level2Error) as caught:
            official.download(*self.args)
        self.assertEqual(caught.exception.status, 402)
        self.assertIn("estimated 999 bytes", str(caught.exception))
        self.assertIn("https://level2.dataflowserver.org/products/level2/api/recharge/?", str(caught.exception))
        self.assertNotIn("dedicated-key", str(caught.exception))
        self.assertNotIn(self.args[0], str(caught.exception))
        self.assertEqual(self.paths(), ["/level2/v3/query"])
        with self.assertRaises(sdk.Level2Error) as custom:
            self.client_for().download(*self.args)
        self.assertNotIn("recharge", str(custom.exception))

    def test_query_busy_exposes_retry_delay_without_replaying_post(self):
        self.connection.getresponse.side_effect = [
            response(429, {"code": "query_busy", "retry_after": 17}),
            response(429, {"code": "other", "retry_after": 17}),
        ]
        client = self.client_for()
        with self.assertRaisesRegex(sdk.Level2Error, "未扣量") as caught:
            client.download(*self.args)
        self.assertEqual(caught.exception.retry_after, 17)
        self.assertEqual(self.paths(), ["/v2/query"])
        with self.assertRaises(sdk.Level2Error) as caught:
            client.download(*self.args)
        self.assertIsNone(caught.exception.retry_after)

    def test_parquet_direct_read_matches_gzip_types_and_export_without_requery(self):
        ids = pa.array([2**64 - 1, None, 2**53 + 1], type=pa.uint64())
        columns = dict(time=pa.array([93000123, 100000000, None], type=pa.uint32()),
                       date=[20250303, 20250303, 20250304],
                       ex_code=["000001"] * 3, bs_flag=["B", "NA", ""],
                       price=pa.array([1520, 1521, 1522], type=pa.int32()),
                       **dict.fromkeys(("trade_id", "order_id", "ex_order_id",
                                        "ask_order_id", "bid_order_id"), ids))
        payload = self.parquet(**columns)
        self.connection.getresponse.side_effect = self.delivery(payload)
        client = self.client_for()
        with patch.object(pd, "read_csv", side_effect=AssertionError("expected direct Parquet read")):
            frame = client.query(*self.args)
        self.assertEqual(client.last_timings["confirmed_bytes"], len(payload))
        self.assertEqual(client.last_timings["delivery_format"], "parquet")
        self.assertGreaterEqual(client.last_timings["total_s"], client.last_timings["frame_s"])
        self.assertEqual(list(frame), list(columns))
        self.assertEqual(frame.loc[0, "time"], "093000123")
        self.assertEqual(frame.loc[0, "date"], "20250303")
        self.assertEqual(frame.loc[0, "ex_code"], "000001")
        self.assertEqual(frame.loc[1, "bs_flag"], "NA")
        self.assertTrue(pd.isna(frame.loc[2, "bs_flag"]))
        self.assertTrue(pd.isna(frame.loc[2, "time"]))
        for name in list(columns)[5:]:
            self.assertEqual(str(frame[name].dtype), "UInt64")
            self.assertEqual(int(frame[name][0]), 2**64 - 1)
            self.assertTrue(pd.isna(frame[name][1]))
            self.assertEqual(int(frame[name][2]), 2**53 + 1)
        raw, = self.cache.rglob("*.parquet")
        self.assertEqual(raw.read_bytes(), payload)
        self.assertFalse(list(self.cache.rglob("*.gz")))
        path = client.download(*self.args)
        self.assertEqual(client.last_timings["source"], "cache")
        self.assertGreaterEqual(client.last_timings["csv_s"], 0)
        self.assertNotIn("confirm_s", client.last_timings)
        self.assertEqual(path.suffixes, [".csv", ".gz"])
        with gzip.open(path, "rt", newline="") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual(list(rows[0]), list(columns))
        self.assertEqual(rows[0]["time"], "093000123")
        self.assertEqual(rows[0]["trade_id"], str(2**64 - 1))
        self.assertEqual(rows[1]["trade_id"], "")
        self.assertEqual(rows[2]["time"], "")
        with patch.object(pd, "read_csv", side_effect=AssertionError("CSV must not shadow Parquet")):
            pd.testing.assert_frame_equal(frame, client.query(*self.args))
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])
        # Same content as a directly delivered gzip, despite misleading format headers.
        self.connection.getresponse.side_effect = self.delivery(path.read_bytes(), hint="parquet")
        pd.testing.assert_frame_equal(frame, client.query(*self.args, refresh=True))
        self.assertFalse(raw.exists())
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"] * 2)

    def legacy_pending(self, client, response):
        _, prefix, _ = client._cache_scope(self.args[0])
        body = dict(symbol=self.args[0], start_date=self.args[1], end_date=self.args[2], channel="trades")
        wire = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
        directory = self.cache / "v1" / sha256(prefix + wire).hexdigest()
        directory.mkdir(parents=True)
        with response:
            sdk._receive(response, directory)
        return directory

    def test_public_prefix_and_parquet_lost_confirmation_only_retries_receipt(self):
        query, receipt = self.delivery(self.parquet(time=[93000000]))
        self.connection.getresponse.side_effect = [TimeoutError(), receipt]
        client = self.client_for(edge_origin="https://level2.dataflowserver.org")
        self.legacy_pending(client, query)
        with self.assertRaises(TimeoutError):
            client.query(*self.args)
        pending, = self.cache.rglob("*.pending")
        with self.assertWarnsRegex(RuntimeWarning, "本次未重新查询"):
            path = client.download(*self.args, refresh=True)
        self.assertFalse(pending.exists())
        self.assertEqual(client.query(*self.args).loc[0, "time"], "093000000")
        self.assertTrue(path.is_file())
        self.assertEqual(self.paths(), ["/level2/v1/confirm"] * 2)
        first, retry = self.connection.request.call_args_list
        self.assertEqual(first, retry)

    def test_old_gzip_cache_then_parquet_refresh_invalidates_each_old_export(self):
        old = self.legacy_etf("588080.SH") / "result.csv.gz"
        old.write_bytes(self.csv)
        args = ("588080.SH", *self.args[1:], "quotes")
        client = self.client_for()
        self.assertEqual(client.query(*args).loc[0, "price"], 1520)
        self.assertEqual(client.download(*args), old)
        self.assertEqual(self.paths(), [])
        self.connection.getresponse.side_effect = [
            *self.delivery(self.parquet(price=[10])), *self.delivery(self.parquet(price=[20])),
            response(204),
        ]
        for price in (10, 20):
            self.assertEqual(client.query(*args, refresh=True).loc[0, "price"], price)
            self.assertFalse(old.exists())
            self.assertEqual(client.download(*args), old)
            self.assertEqual(pd.read_csv(old).loc[0, "price"], price)
        self.assertIsNone(client.download(*args, refresh=True))
        self.assertFalse(old.exists())
        self.assertFalse(list(self.cache.rglob("*.parquet")))
        self.assertTrue(client.query(*args).empty)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"] * 2 + ["/v2/query"])

    def test_local_export_failure_resumes_even_with_refresh_and_clear_counts_once(self):
        self.connection.getresponse.side_effect = self.delivery(self.parquet(time=["093000012"]))
        with patch.object(arrow_csv, "write_csv", side_effect=OSError("disk full")):
            with self.assertRaisesRegex(OSError, "disk full"):
                self.client_for().download(*self.args, refresh=True)
        self.assertFalse(list(self.cache.rglob("*.gz")))
        self.assertFalse(list(self.cache.rglob("*.part")))
        self.assertFalse(list(self.cache.rglob("*.pending")))
        client = self.client_for()
        self.assertEqual(client.query(*self.args).loc[0, "time"], "093000012")
        with self.assertWarnsRegex(RuntimeWarning, "仅恢复本地转换"):
            path = client.download(*self.args, refresh=True)
        self.assertTrue(path.is_file())
        self.assertFalse(list(self.cache.rglob("converting")))
        self.assertEqual(client.clear_cache(self.args[0]), 1)
        self.assertFalse(path.exists())
        self.assertFalse(list(self.cache.rglob("*.parquet")))
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])

    def test_streaming_csv_writes_one_header_and_regenerates_deleted_export(self):
        payload = self.parquet(time=[93000000] * 65537)
        self.connection.getresponse.side_effect = self.delivery(payload)
        client = self.client_for()
        with patch.object(arrow_csv, "write_csv", wraps=arrow_csv.write_csv) as write:
            path = client.download(*self.args)
            self.assertEqual(write.call_count, 2)
            self.assertEqual(client.download(*self.args), path)
            self.assertEqual(write.call_count, 2)
        path.unlink()
        with gzip.open(client.download(*self.args), "rt", newline="") as stream:
            reader = csv.reader(stream)
            self.assertEqual(next(reader), ["time"])
            self.assertEqual(sum(row == ["093000000"] for row in reader), 65537)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])

    def test_refresh_waiting_for_export_shares_query(self):
        self.connection.getresponse.side_effect = self.delivery(self.parquet(price=[42]))
        writing, release, waiting = Event(), Event(), Event()
        write, lock = arrow_csv.write_csv, sdk._locked

        def pause(*args, **kwargs):
            writing.set()
            self.assertTrue(release.wait(timeout=5))
            write(*args, **kwargs)

        def entering(directory):
            waiting.set()
            return lock(directory)

        with patch.object(arrow_csv, "write_csv", pause), ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(self.client_for().download, *self.args, refresh=True)
            self.assertTrue(writing.wait(timeout=5))
            with patch.object(sdk, "_locked", entering):
                second = pool.submit(self.client_for().query, *self.args, refresh=True)
                try:
                    self.assertTrue(waiting.wait(timeout=5))
                    self.assertFalse(second.done())
                finally:
                    release.set()
                self.assertTrue(first.result(timeout=5).is_file())
                self.assertEqual(second.result(timeout=5).loc[0, "price"], 42)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])

    def test_unknown_authenticated_format_is_not_published_or_requeried(self):
        query, receipt = self.delivery(b"not a supported file", hint="parquet")
        self.connection.getresponse.side_effect = [query, response(body={"key": "00" * 32,
                                                   "bytes": len(b"not a supported file")}), receipt]
        with self.assertRaises(InvalidTag):
            self.client_for().download(*self.args)
        with self.assertRaisesRegex(sdk.Level2Error, "format"):
            self.client_for().query(*self.args)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm", "/v1/confirm"])
        self.assertTrue(list(self.cache.rglob("*.pending")))
        for pattern in ("*.gz", "*.parquet", "*.part"):
            self.assertFalse(list(self.cache.rglob(pattern)))

    def test_xshg_calendar_matches_service_and_does_not_guess_future_holidays(self):
        days = list(sdk._trading_days("2007-01-01", "2026-12-31"))
        self.assertEqual(len(days), 4860)
        self.assertEqual(sha256(",".join(days).replace("-", "").encode()).hexdigest(),
                         "be767f66daac867cca16c88e3bab836d51b791176c1ca3ba684677706eb039fa")
        self.assertEqual(list(sdk._trading_days("2027-01-01", "2027-01-03")), ["2027-01-01"])

    def test_closed_dates_are_local_including_holiday_week_and_refresh(self):
        client = self.client_for()
        for start, end in [("2026-12-19", "2026-12-20"), ("2026-10-01", "2026-10-07"),
                           ("2026-02-14", "2026-02-23")]:
            self.assertIsNone(client.download("588080.SH", start, end, refresh=True))
            frame = client.query("588080.SH", start, end, fields=["time"])
            self.assertTrue(frame.empty)
            self.assertEqual(list(frame), ["time"])
            self.assertEqual(client.last_timings, {"source": "closed"})
            self.assertEqual(client.download_batch(["588080"], start, end), [])
        self.https.assert_not_called()
        self.assertFalse(list(self.cache.iterdir()))

    def test_batch_validates_before_billing_and_preserves_single_range(self):
        client = self.client_for()
        for symbols in ([], "588080", ["600519", "invalid"]):
            with self.assertRaises(ValueError):
                client.download_batch(symbols, "2026-12-18", "2026-12-21")
        for start, end in [("2026-12-20", "2026-12-19"), ("2026-02-30", "2026-03-01")]:
            with self.assertRaises(ValueError):
                client.download_batch(["600519"], start, end)
        with self.assertRaises(ValueError):
            client.download("600519", "2026-12-19", "2026-12-19", start_time="25:00:00")
        self.https.assert_not_called()
        self.connection.getresponse.side_effect = [response(204)]
        client.download("600519", "2026-12-19", "2026-12-21")
        sent = json.loads(self.connection.request.call_args.args[2])
        self.assertEqual((sent["start_date"], sent["end_date"]), ("2026-12-19", "2026-12-21"))

    def test_serial_batch_skips_holidays_deduplicates_and_resumes_confirmation(self):
        args = (["588080.SH", "588080.SZ", "600519.SH"], "2026-09-30", "2026-10-08", "quotes")
        opts = dict(fields=["time"], start_time="09:30:00")
        self.connection.getresponse.side_effect = [
            self.query(), response(body=self.receipt), self.query(), TimeoutError(),
            response(body=self.receipt), response(204), response(204),
        ]
        with self.assertRaises(TimeoutError) as ctx:
            self.client_for().download_batch(*args, **opts)
        self.assertIn("600519.SH 2026-09-30", ctx.exception.__notes__[0])
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"] * 2)
        results = self.client_for().download_batch(*args, **opts)
        self.assertEqual([(sym, day, path is None) for sym, day, path in results], [
            ("588080.SH", "2026-09-30", False), ("600519.SH", "2026-09-30", False),
            ("588080.SH", "2026-10-08", True), ("600519.SH", "2026-10-08", True),
        ])
        self.assertEqual(self.client_for().download_batch(*args, **opts), results)
        self.assertEqual(self.paths()[4:], ["/v1/confirm", "/v2/query", "/v2/query"])
        for call in self.connection.request.call_args_list:
            if call.args[1] == "/v2/query":
                sent = json.loads(call.args[2])
                self.assertEqual(sent["start_date"], sent["end_date"])
                self.assertEqual(sent["fields"], ["time"])
                self.assertEqual(sent["start_time"], "09:30:00")

    def test_stale_keepalive_retries_only_identical_confirmation(self):
        self.connection.getresponse.side_effect = [
            self.query(), RemoteDisconnected("stale"), response(body=self.receipt),
        ]
        client = self.client_for()
        self.assertEqual(client.download(*self.args).read_bytes(), self.csv)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm", "/v1/confirm"])
        calls = self.connection.request.call_args_list
        self.assertEqual(calls[1].args[2], calls[2].args[2])
        self.assertTrue(client.last_timings["confirm_reconnect"])
        self.assertFalse(list(self.cache.rglob("*.pending")))

    def test_http11_multiple_downloads_and_confirms_use_one_socket(self):
        from http.client import HTTPConnection

        requests = []
        wire, receipt = self.wire, json.dumps(self.receipt).encode()
        request_id, size = self.request_id, len(self.csv)

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                requests.append((self.path, self.client_address))
                self.send_response(200)
                if self.path == "/v2/query":
                    payload = wire
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("X-Request-ID", request_id)
                    self.send_header("X-Result-Bytes", str(size))
                    self.send_header("Server-Timing", "admit;dur=100, export;dur=200.00")
                else:
                    payload = receipt
                    self.send_header("Server-Timing", "confirm;dur=30.00")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        with HTTPServer(("127.0.0.1", 0), Handler) as server, patch.object(sdk, "HTTPConnection", HTTPConnection):
            worker = Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                with self.client_for(edge_origin=f"http://127.0.0.1:{server.server_port}") as client:
                    self.assertEqual(client.download(*self.args).read_bytes(), self.csv)
                    self.assertFalse(client.last_timings["query_connection_reused"])
                    self.assertEqual(client.download("600000.SH", *self.args[1:]).read_bytes(), self.csv)
                    self.assertTrue(client.last_timings["query_connection_reused"])
                    self.assertGreaterEqual(client.last_timings["total_s"], client.last_timings["query_s"])
            finally:
                server.shutdown()
                worker.join(timeout=5)
        self.assertEqual([p for p, _ in requests], ["/v2/query", "/v1/confirm"] * 2)
        self.assertEqual(len({addr for _, addr in requests}), 1)
        self.assertIsNone(client._idle)
        timings = client.last_timings
        self.assertEqual(timings["delivery_format"], "csv.gz")
        self.assertEqual(timings["confirmed_bytes"], len(self.csv))
        self.assertTrue(timings["reused_connection"])
        self.assertEqual(timings["server_export_s"], 0.2)
        self.assertEqual(timings["server_confirm_s"], 0.03)
        for phase in ("query_s", "download_s", "confirm_s", "decrypt_s"):
            self.assertGreaterEqual(timings[phase], 0)
        client.download(*self.args)
        self.assertEqual(client.last_timings, {"source": "cache"})

    def test_stale_query_is_never_replayed_and_timeout_is_restored(self):
        client = self.client_for()
        self.connection.getresponse.side_effect = [
            self.query(), response(body=self.receipt), RemoteDisconnected("closed during send")]
        client.download(*self.args)
        with patch.object(sdk.select, "select", return_value=([], [], [])):
            with self.assertRaises(RemoteDisconnected):
                client.download("600000.SH", *self.args[1:])
        self.assertTrue(client.last_timings["query_connection_reused"])
        self.connection.sock.settimeout.assert_called_with(1800)
        self.assertIsNone(client._idle)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm", "/v2/query"])

    def test_reject_idle_for_other_origin_process_age_or_peer_close(self):
        client = self.client_for()
        edge = sdk._edge_url(client._edge)
        for pid, target, age, readable in [
            (os.getpid(), sdk._edge_url("https://other.example"), 0, False),
            (-1, edge, 0, False), (os.getpid(), edge, 16, False), (os.getpid(), edge, 0, True),
        ]:
            conn = Mock()
            client._swap_idle((pid, target, sdk.perf_counter() - age, conn))
            with patch.object(sdk.select, "select", return_value=([conn.sock] if readable else [], [], [])):
                self.assertIsNone(client._take_idle(edge))
            conn.close.assert_called_once()

    def test_keepalive_can_be_disabled_and_incomplete_receipt_is_not_reused(self):
        self.connection.getresponse.side_effect = [
            self.query(), response(body=self.receipt), self.query(),
            response(body=self.receipt, **{"Content-Length": 5000})]
        client = self.client_for(keep_alive=False)
        client.download(*self.args)
        self.assertIsNone(client._idle)
        other = self.client_for()
        with self.assertRaisesRegex(sdk.Level2Error, "Incomplete"):
            other.download("600000.SH", *self.args[1:])
        self.assertIsNone(other._idle)
        self.assertEqual(len(list(self.cache.rglob("*.pending"))), 1)

    def direct(self, payload=None, fmt="csv.gz", **headers):
        payload = self.csv if payload is None else payload
        return response(body=payload, **{"Content-Type": "application/octet-stream",
                                         "X-Request-ID": self.request_id,
                                         "X-Result-Bytes": str(len(payload)),
                                         "X-Result-Format": fmt, **headers})

    def test_official_default_is_direct_and_persists_identity_before_send(self):
        with self.assertRaises(ValueError):
            self.client_for(delivery="auto")
        origin = "https://level2.dataflowserver.org"
        client = self.client_for(edge_origin=origin)
        keys = []

        def check(method, path, body, headers):
            self.assertEqual(path, "/level2/v3/query")
            self.assertEqual(headers["X-Level2-SDK-Version"], sdk.__version__)
            self.assertEqual(headers["X-Level2-Missing"], "report")
            self.assertEqual(headers["X-Level2-Partial"], "report")
            key = headers["Idempotency-Key"]
            self.assertRegex(key, "^" + sdk._REQUEST_ID + "$")
            state, = self.cache.rglob("v3-retry")
            self.assertTrue(state.read_text().startswith(key + ":"))
            self.assertNotIn("dedicated-key", state.read_text())
            keys.append(key)

        self.connection.request.side_effect = check
        self.connection.getresponse.side_effect = [
            RemoteDisconnected("lost"), response(503), self.direct(), self.direct()]
        for _ in range(2):
            with self.assertRaisesRegex(sdk.Level2Error, "可能已扣量"):
                client.download(*self.args)
            client = self.client_for(edge_origin=origin)
        self.assertEqual(client.clear_cache(self.args[0]), 0)
        with self.assertRaisesRegex(sdk.Level2Error, "未完成的订单"):
            self.client_for(edge_origin=origin, delivery="v2").download(*self.args)
        path = client.download(*self.args)
        self.assertEqual(path.read_bytes(), self.csv)
        self.assertEqual(client.last_timings["delivered_bytes"], len(self.csv))
        self.assertEqual(client.last_timings["source"], "resume")
        self.assertEqual(self.client_for(edge_origin=origin).download(*self.args), path)
        self.assertEqual(len(keys), 3)
        self.assertEqual(len(set(keys)), 1)
        client.download(*self.args, refresh=True)
        self.assertNotEqual(keys[0], keys[-1])
        self.assertFalse(list(self.cache.rglob("v3-retry")))

    def test_official_does_not_downgrade_or_retry_a_rejected_export(self):
        with patch.dict(os.environ, LEVEL2_EDGE_ORIGIN=sdk._SITE):
            with self.assertRaisesRegex(sdk.Level2Error, "旧下载方式"):
                sdk.Level2(cache_dir=self.cache, delivery="v2").download(*self.args)
            self.assertFalse(self.paths())
            client = sdk.Level2(cache_dir=self.cache)
            self.connection.getresponse.side_effect = [
                response(503, {"code": "export_failed", "error": "文件未就绪。本次未扣流量。"}),
                self.direct()]
            with self.assertRaisesRegex(sdk.Level2Error, "未扣流量"):
                client.download(*self.args)
            self.assertEqual(self.paths(), ["/level2/v3/query"])
            self.assertFalse(list(self.cache.rglob("v3-retry")))
            self.assertEqual(client.download(*self.args).read_bytes(), self.csv)
            self.assertEqual(self.paths(), ["/level2/v3/query"] * 2)

    def test_direct_failed_refresh_is_not_replaced_or_rebilled_on_409_410(self):
        client = self.client_for(delivery="v3")
        self.connection.getresponse.side_effect = [
            self.direct(), self.direct(self.csv[:-2], **{"X-Result-Bytes": str(len(self.csv)),
                                                         "Content-Length": str(len(self.csv))}),
            response(409), response(410)]
        path = client.download(*self.args)
        for status in (None, 409, 410):
            with self.assertRaises(sdk.Level2Error) as error:
                client.download(*self.args, refresh=True)
            self.assertEqual(error.exception.status, status)
            self.assertTrue(error.exception.retry_file.exists())
            self.assertEqual(path.read_bytes(), self.csv)
        keys = [c.args[3]["Idempotency-Key"] for c in self.connection.request.call_args_list]
        self.assertEqual(len(set(keys[1:])), 1)
        self.assertNotEqual(keys[0], keys[1])
        self.assertEqual(self.paths(), ["/v3/query"] * 4)

    def test_direct_empty_notices_rejection_and_old_confirmation(self):
        client = self.client_for(delivery="v3")
        self.connection.getresponse.side_effect = [
            self.query(), response(503), response(body=self.receipt), response(402),
            response(204, **{"X-Level2-Missing-Days": "2025-03-03"})]
        with self.assertRaises(sdk.Level2Error):
            self.client_for().download(*self.args)
        self.assertEqual(client.download(*self.args).read_bytes(), self.csv)
        self.assertEqual(self.paths()[-1], "/v1/confirm")
        with self.assertRaises(sdk.Level2Error) as error:
            client.download(*self.args, refresh=True)
        self.assertEqual(error.exception.status, 402)
        self.assertFalse(list(self.cache.rglob("v3-retry")))
        for refresh in (True, False):
            with self.assertWarnsRegex(RuntimeWarning, "2025-03-03"):
                self.assertIsNone(client.download(*self.args, refresh=refresh))
        self.assertEqual(self.paths().count("/v3/query"), 2)

    def test_direct_clipped_retry_uses_original_effective_date(self):
        client = self.client_for(delivery="v3")
        self.connection.getresponse.side_effect = [
            response(body={"latest": self.args[2]}), RemoteDisconnected("lost"), self.direct()]
        args = (*self.args[:2], "2099-12-31")
        with self.assertWarns(RuntimeWarning), self.assertRaises(sdk.Level2Error):
            client.download(*args)
        with self.assertWarnsRegex(RuntimeWarning, "原截止日"):
            self.assertEqual(client.download(*args).read_bytes(), self.csv)
        _, first, second = self.connection.request.call_args_list
        self.assertEqual(first, second)
        self.assertEqual(json.loads(first.args[2])["end_date"], self.args[2])

    def test_direct_parquet_preserves_notices_and_shares_csv_export(self):
        client = self.client_for(delivery="v3")
        data = self.parquet(price=[3, 4])
        item = {"code": "source_note", "level": "info", "message": "上游提示。"}
        self.connection.getresponse.return_value = self.direct(data, "parquet", **self.notice_headers(item))
        with self.assertWarnsRegex(RuntimeWarning, "上游提示"):
            self.assertEqual(client.query(*self.args).price.tolist(), [3, 4])
        with self.assertWarnsRegex(RuntimeWarning, "上游提示"):
            path = client.download(*self.args)
        self.assertIn(b"price", gzip.decompress(path.read_bytes()))
        self.assertEqual(self.paths(), ["/v3/query"])

    def legacy_etf(self, symbol):
        prefix = sha256(b"dedicated-key").digest() + b"https://edge.example\0"
        query = dict(symbol=symbol, start_date=self.args[1], end_date=self.args[2], channel="quotes")
        body = json.dumps(query, sort_keys=True, separators=(",", ":")).encode()
        directory = self.cache / "v1" / sha256(prefix + body).hexdigest()
        directory.mkdir(parents=True, exist_ok=True)
        return directory

    def test_etf_aliases_share_results_and_refresh_supersedes_legacy_empty(self):
        dates = (*self.args[1:], "quotes")
        old = self.legacy_etf("588080.SZ")
        (old / "empty").touch()
        client = self.client_for()
        self.assertIsNone(client.download("588080", *dates))
        self.assertEqual(self.paths(), [])
        self.connection.getresponse.side_effect = [
            self.query(), response(body=self.receipt), response(204), response(204),
        ]
        path = client.download("588080.sz", *dates, refresh=True)
        self.assertEqual(json.loads(self.connection.request.call_args_list[0].args[2])["symbol"], "588080.sz")
        for code in ("588080", "588080.SH", "588080.SZ", "588080.sh"):
            self.assertEqual(self.client_for().download(code, *dates), path)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])
        self.assertIsNone(client.download("588080.SH", *dates, refresh=True))
        self.assertIsNone(client.download("588080.SZ", *dates))
        self.assertIsNone(client.download("588080.BJ", *dates))
        self.assertEqual(self.paths().count("/v2/query"), 3)

    def test_legacy_alias_pending_recovered_with_warning_then_refresh_is_explicit(self):
        old = self.legacy_etf("588080.SZ")
        pending = sdk._receive(self.query(), old)
        dates = (*self.args[1:], "quotes")
        self.connection.getresponse.side_effect = [response(body=self.receipt), response(204)]
        with self.assertWarnsRegex(RuntimeWarning, "本次未重新查询"):
            path = self.client_for().download("588080.SH", *dates, refresh=True)
        self.assertFalse(pending.exists())
        self.assertEqual(path.read_bytes(), self.csv)
        self.assertEqual(self.client_for().download("588080.SZ", *dates), path)
        self.assertEqual(self.paths(), ["/v1/confirm"])
        self.assertIsNone(self.client_for().download("588080", *dates, refresh=True))
        self.assertEqual(self.paths(), ["/v1/confirm", "/v2/query"])

    def test_overlapping_refreshes_share_one_query_including_empty(self):
        lock = sdk._locked
        codes = ("588080.SZ", "588080", "588080.SH")
        self.connection.getresponse.side_effect = [self.query(), response(body=self.receipt), response(204)]
        for empty in (False, True):
            ready = Barrier(len(codes))

            def synchronized(directory):
                ready.wait(timeout=5)  # All callers took their pre-lock snapshot.
                return lock(directory)

            def fetch(code):
                return self.client_for().download(code, *self.args[1:], refresh=True)

            with patch.object(sdk, "_locked", synchronized), ThreadPoolExecutor(max_workers=3) as pool:
                paths = list(pool.map(fetch, codes))
            self.assertEqual(len(set(paths)), 1)
            self.assertEqual(paths[0] is None, empty)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm", "/v2/query"])

    def test_clear_waits_for_dataframe_read(self):
        import pandas as pd

        reading, release, clearing = Event(), Event(), Event()
        read, lock = pd.read_csv, sdk._locked
        self.connection.getresponse.side_effect = [self.query(), response(body=self.receipt)]

        def pause(*args, **kwargs):
            reading.set()
            self.assertTrue(release.wait(timeout=5))
            return read(*args, **kwargs)

        def entering(directory):
            clearing.set()
            return lock(directory)

        with patch.object(pd, "read_csv", pause), ThreadPoolExecutor(max_workers=2) as pool:
            frame = pool.submit(self.client_for().query, "588080.SH", *self.args[1:])
            self.assertTrue(reading.wait(timeout=5))
            with patch.object(sdk, "_locked", entering):
                clear = pool.submit(self.client_for().clear_cache, "588080")
                try:
                    self.assertTrue(clearing.wait(timeout=5))
                    self.assertFalse(clear.done())
                finally:
                    release.set()
                self.assertEqual(frame.result(timeout=5).loc[0, "price"], 1520)
                self.assertEqual(clear.result(timeout=5), 1)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])

    def test_refresh_replaces_empty_and_nonempty_without_changing_request(self):
        client = self.client_for()
        self.connection.getresponse.side_effect = [
            response(204), self.query(), response(body=self.receipt), response(204),
        ]
        self.assertIsNone(client.download(*self.args))
        frame = client.query(*self.args, refresh=True)
        self.assertEqual(frame.loc[0, "price"], 1520)
        path = client.download(*self.args)
        self.assertFalse((path.parent / "empty").exists())
        self.assertIsNone(client.download(*self.args, refresh=True))
        self.assertFalse(path.exists())
        self.assertIsNone(client.download(*self.args))
        self.assertEqual(self.paths(), ["/v2/query", "/v2/query", "/v1/confirm", "/v2/query"])
        bodies = {c.args[2] for c in self.connection.request.call_args_list if c.args[1] == "/v2/query"}
        self.assertEqual(len(bodies), 1)
        self.assertNotIn("refresh", json.loads(bodies.pop()))

    def test_failed_refresh_preserves_old_file_and_resumes_pending_first(self):
        client = self.client_for()
        self.connection.getresponse.side_effect = [
            self.query(), response(body=self.receipt), response(503),
            self.query(), TimeoutError(), response(body=self.receipt),
        ]
        path = client.download(*self.args)
        path.write_bytes(b"previous")
        with self.assertRaises(sdk.Level2Error):
            client.download(*self.args, refresh=True)
        self.assertEqual(client.download(*self.args).read_bytes(), b"previous")
        with self.assertRaises(TimeoutError):
            client.download(*self.args, refresh=True)
        self.assertEqual(path.read_bytes(), b"previous")
        self.assertEqual(self.client_for().download(*self.args).read_bytes(), self.csv)
        self.assertEqual(self.paths()[-3:], ["/v2/query", "/v1/confirm", "/v1/confirm"])

    def test_clear_is_offline_and_scoped_including_etf_aliases(self):
        client = self.client_for()
        others = [self.client_for(api_key="other"), self.client_for(edge_origin="https://other.example")]
        self.connection.getresponse.side_effect = [
            self.query(), response(body=self.receipt), *[response(204) for _ in range(5)],
            self.query(), TimeoutError(), response(body=self.receipt),
        ]
        dates = self.args[1:]
        path = client.download("588080.SH", *dates)
        client.download("588080", *dates, fields=["time"])
        client.download("588080.SZ", *dates, channel="quotes")
        client.download(*self.args)
        for other in others:
            other.download("588080.SH", *dates)
        with self.assertRaises(TimeoutError):
            client.download("588080.SH", *dates, refresh=True)
        before = self.paths()
        self.assertEqual(client.clear_cache(symbol="588080.sh"), 3)
        self.assertEqual(client.clear_cache("588080"), 0)
        self.assertFalse(path.exists())
        self.assertTrue(list(path.parent.glob("*.pending")))
        client.download(*self.args)
        for other in others:
            other.download("588080.SH", *dates)
        self.assertEqual(self.paths(), before)
        with self.assertWarnsRegex(RuntimeWarning, "本次未重新查询"):
            self.assertEqual(client.download("588080.SH", *dates, refresh=True).read_bytes(), self.csv)
        self.assertEqual(self.paths(), before + ["/v1/confirm"])

    def test_unlabelled_v1_results_are_invalidated_only_for_cleared_symbol(self):
        client = self.client_for()
        prefix = sha256(b"dedicated-key").digest() + b"https://edge.example\0"
        for symbol in ("588080.SH", "600519.SH"):
            query = dict(symbol=symbol, start_date=self.args[1], end_date=self.args[2], channel="trades")
            body = json.dumps(query, sort_keys=True, separators=(",", ":")).encode()
            directory = self.cache / "v1" / sha256(prefix + body).hexdigest()
            directory.mkdir(parents=True)
            (directory / "result.csv.gz").write_bytes(b"old")
        self.assertEqual(client.clear_cache("588080"), 0)
        self.assertEqual(client.download(*self.args).read_bytes(), b"old")
        self.assertEqual(self.paths(), [])
        self.connection.getresponse.side_effect = [self.query(), response(body=self.receipt)]
        for _ in range(2):
            self.assertEqual(self.client_for().download("588080.SH", *self.args[1:]).read_bytes(), self.csv)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])
        self.assertEqual(client.clear_cache("600519"), 1)

    def test_invalid_cache_options_never_send_a_paid_query(self):
        client = self.client_for()
        with self.assertRaises(ValueError):
            client.download(*self.args, refresh="false")
        for invalid in (None, "", "*", "../600519.SH"):
            with self.assertRaises(ValueError):
                client.clear_cache(invalid)
        self.assertEqual(self.paths(), [])

    def test_reported_days_survive_confirmation_retry_and_cache_until_refresh(self):
        client = self.client_for(edge_origin="https://level2.dataflowserver.org")
        directory = self.legacy_pending(client, self.query())
        (directory / "pending-days").write_text("2025-03-03")
        self.connection.getresponse.side_effect = [response(503), response(body=self.receipt), self.direct()]
        with self.assertRaises(sdk.Level2Error):
            client.download(*self.args)
        with self.assertWarnsRegex(RuntimeWarning, "2025-03-03"):
            path = client.download(*self.args)
        self.assertEqual(client.last_missing_days, ("2025-03-03",))
        with self.assertWarnsRegex(RuntimeWarning, "2025-03-03"):
            self.assertEqual(client.download(*self.args), path)
        self.assertEqual(self.paths(), ["/level2/v1/confirm"] * 2)
        confirm, retry = self.connection.request.call_args_list
        self.assertEqual(confirm, retry)
        self.assertNotIn("X-Level2-SDK-Version", confirm.args[3])
        self.assertNotIn("X-Level2-Missing", confirm.args[3])
        client.download(*self.args, refresh=True)
        self.assertEqual(client.last_missing_days, ())
        self.assertFalse((path.parent / "missing-days").exists())

    @staticmethod
    def notice_headers(*items):
        raw = json.dumps(items, ensure_ascii=False).encode()
        return {"X-Level2-Warnings": base64.b64encode(raw).decode()}

    def test_dynamic_notices_survive_resume_and_cache_without_duplicate_legacy_warning(self):
        client = self.client_for(edge_origin="https://level2.dataflowserver.org")
        notice = {"code": "new_source_delay", "level": "info", "message": "上游发布延迟。",
                  "details": {"minutes": 15}}
        partial = {"code": "partial_rows", "level": "warning", "message": "当日仅部分成交可用。"}
        headers = self.notice_headers(notice, partial)
        headers["X-Level2-Partial-Days"] = "2025-03-03:4"
        self.connection.getresponse.side_effect = [
            response(503), self.direct(**headers), self.direct()]
        with self.assertRaises(sdk.Level2Error):
            client.download(*self.args)
        for _ in range(2):
            with warnings.catch_warnings(record=True) as seen:
                warnings.simplefilter("always")
                self.assertEqual(client.download(*self.args).read_bytes(), self.csv)
            self.assertEqual([str(w.message) for w in seen], [notice["message"], partial["message"]])
            self.assertEqual(client.last_dropped_rows, {"2025-03-03": 4})
            self.assertEqual(client.last_warnings, (notice, partial))
            client.last_warnings[0]["details"].clear()
            self.assertEqual(client.last_warnings[0], notice)
        self.assertEqual(self.paths(), ["/level2/v3/query"] * 2)
        client.download(*self.args, refresh=True)
        self.assertEqual(client.last_warnings, ())

    def test_unknown_notice_on_empty_result_and_invalid_header_fallback(self):
        client = self.client_for()
        item = {"code": "special_day", "level": "warning", "message": "当日无交易。"}
        self.connection.getresponse.side_effect = [
            response(204, **self.notice_headers(item)),
            response(204, **{"X-Level2-Warnings": "not-base64", "X-Level2-Missing-Days": "2025-03-03"})]
        for _ in range(2):
            with self.assertWarnsRegex(RuntimeWarning, "当日无交易"):
                self.assertIsNone(client.download(*self.args))
            self.assertEqual(client.last_warnings, (item,))
        with self.assertWarnsRegex(RuntimeWarning, "2025-03-03"):
            client.download(*self.args, refresh=True)
        self.assertEqual(client.last_warnings[0]["code"], "missing_days")
        self.assertEqual(len(self.paths()), 2)

    def test_range_notice_is_not_saved_with_the_clipped_result(self):
        client = self.client_for()
        item = {"code": "end_clipped", "level": "warning", "message": "范围已调整至 2025-03-04。"}
        self.connection.getresponse.side_effect = [
            response(body={"latest": self.args[2]}, **self.notice_headers(item)), response(204)]
        with self.assertWarnsRegex(RuntimeWarning, "范围已调整"):
            client.download(*self.args[:2], "2099-12-31")
        self.assertEqual(client.last_warnings, (item,))
        client.download(*self.args)
        self.assertEqual(client.last_warnings, ())
        self.assertEqual(len(self.paths()), 2)

    def test_future_ranges_resolve_before_cache_and_daily_batch(self):
        client = self.client_for(edge_origin="https://level2.dataflowserver.org")
        args = ("600489.SH", "2026-12-24", "2026-12-31", "orders")
        info = {"latest": "2026-12-25"}
        self.connection.getresponse.side_effect = [
            response(body=info), self.direct(), response(body=info),
            response(body={"latest": "2026-12-28"}), self.direct()]
        with patch.object(sdk, "datetime") as now:
            now.now.return_value.date.return_value = sdk.date(2026, 12, 27)
            with self.assertRaisesRegex(sdk.Level2Error, "未来日期"):
                client.download("600489.SH", "2026-12-29", "2026-12-29", "orders")
            self.assertFalse(self.paths())
            with self.assertWarnsRegex(RuntimeWarning, "2026-12-31.*2026-12-25"):
                path = client.download(*args)
            self.assertEqual(client.download(*args[:2], "2026-12-25", "orders"), path)
            with self.assertWarns(RuntimeWarning), patch.object(client, "download", return_value=path):
                rows = client.download_batch([args[0]], *args[1:])
            self.assertEqual([r[1] for r in rows], ["2026-12-24", "2026-12-25"])
            now.now.return_value.date.return_value = sdk.date(2026, 12, 28)
            with self.assertWarnsRegex(RuntimeWarning, "2026-12-28"):
                self.assertNotEqual(client.download(*args), path)
        self.assertEqual(self.paths()[0], "/level2/v1/availability/orders?end_date=2026-12-31")
        self.assertEqual([json.loads(c.args[2])["end_date"] for c in self.connection.request.call_args_list
                          if c.args[1] == "/level2/v3/query"], ["2026-12-25", "2026-12-28"])

    def test_partial_rows_survive_delivery_retry_and_cache_until_refresh(self):
        client = self.client_for(edge_origin="https://level2.dataflowserver.org")
        args = ("600489.SH", "2021-04-26", "2021-04-26")
        self.connection.getresponse.side_effect = [
            response(503), self.direct(**{"X-Level2-Partial-Days": "2021-04-26:4@102056330"}),
            self.direct()]
        with self.assertRaises(sdk.Level2Error):
            client.download(*args)
        for _ in range(2):
            with self.assertWarnsRegex(RuntimeWarning, "剔除 4 条.*10:20:56.330"):
                self.assertEqual(client.download(*args).read_bytes(), self.csv)
            self.assertEqual(client.last_dropped_rows, {"2021-04-26": 4})
            self.assertEqual(client.last_missing_days, ())
        first, retry = self.connection.request.call_args_list
        self.assertEqual(first, retry)
        self.assertEqual(first.args[3]["X-Level2-Partial"], "report")
        client.download(*args, refresh=True)
        self.assertEqual(client.last_dropped_rows, {})

    def test_malformed_partial_refresh_never_replaces_paid_cache(self):
        client = self.client_for(edge_origin="https://level2.dataflowserver.org")
        self.connection.getresponse.side_effect = [
            self.direct(), response(204, **{"X-Level2-Partial-Days": "bad"})]
        path = client.download(*self.args)
        with self.assertRaisesRegex(sdk.Level2Error, "可能已扣量"):
            client.download(*self.args, refresh=True)
        self.assertEqual(path.read_bytes(), self.csv)
        self.assertEqual(len(list(self.cache.rglob("v3-retry"))), 1)

    def test_empty_range_keeps_coverage_without_confirmation(self):
        client = self.client_for(edge_origin="https://level2.dataflowserver.org")
        self.connection.getresponse.side_effect = [
            response(204, **{"X-Level2-Missing-Days": "2025-03-03,2025-03-04"})]
        for _ in range(2):
            with self.assertWarns(RuntimeWarning):
                self.assertTrue(client.query(*self.args).empty)
            self.assertEqual(client.last_missing_days, self.args[1:])
        self.assertEqual(self.paths(), ["/level2/v3/query"])

    def test_exact_wire_contract_and_persistent_cache(self):
        self.connection.getresponse.side_effect = [self.query(), response(body=self.receipt)]
        options = dict(fields=["price", "time"], start_time="09:30:00", end_time="11:30:00")
        path = self.client_for().download(*self.args, **options)
        self.assertIsInstance(path, Path)
        self.assertEqual(path.suffixes, [".csv", ".gz"])
        self.assertEqual(path.read_bytes(), self.csv)
        self.assertNotIn("dedicated-key", str(path))
        self.assertEqual(self.client_for().download(*self.args, **options), path)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])
        for call in self.https.call_args_list:
            self.assertEqual(call.args[0], "edge.example")
        query, confirm = self.connection.request.call_args_list
        for call in (query, confirm):
            self.assertEqual(call.args[0], "POST")
            self.assertEqual(call.args[3], {"Content-Type": "application/json",
                                            "Authorization": "Bearer dedicated-key"})
        self.assertEqual(json.loads(query.args[2]), {
            "symbol": self.args[0], "start_date": self.args[1], "end_date": self.args[2],
            "channel": "trades", **options,
        })
        self.assertEqual(json.loads(confirm.args[2]), {
            "request_id": self.request_id, "sha256": sha256(self.wire).hexdigest(),
        })
        self.assertFalse(list(self.cache.rglob("*.pending")))

    def test_cache_separates_edge_key_and_query(self):
        self.connection.getresponse.side_effect = [response(204) for _ in range(5)]
        client = self.client_for()
        self.assertIsNone(client.download(*self.args))
        self.assertIsNone(self.client_for().download(*self.args))
        client.download(*self.args, fields=["price"])
        client.download(*self.args, channel="orders")
        self.client_for(api_key="another-key").download(*self.args)
        self.client_for(edge_origin="https://other.example").download(*self.args)
        self.assertEqual(self.paths(), ["/v2/query"] * 5)
        self.assertEqual(set(json.loads(self.connection.request.call_args_list[0].args[2])),
                         {"symbol", "start_date", "end_date", "channel"})

    def test_concurrent_clients_share_one_query(self):
        self.connection.getresponse.side_effect = [self.query(), response(body=self.receipt)]
        ready = Barrier(5)

        def download(_):
            ready.wait(timeout=10)
            return self.client_for().download(*self.args)

        with ThreadPoolExecutor(max_workers=5) as pool:
            paths = list(pool.map(download, range(5)))
        self.assertEqual(len(set(paths)), 1)
        self.assertEqual(paths[0].read_bytes(), self.csv)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])

    def test_truncated_or_invalid_results_are_never_confirmed(self):
        invalid = [
            self.query(self.wire[:-1]),
            self.query(**{"Content-Length": len(self.wire) + 1}),
            self.query(**{"X-Request-ID": self.request_id.replace("-4c99", "-1c99")}),
            self.query(**{"X-Request-ID": self.request_id.upper()}),
            self.query(**{"X-Result-Bytes": "-1"}),
            self.query(**{"Content-Type": "text/html"}),
        ]
        self.connection.getresponse.side_effect = invalid + [self.query(), response(body=self.receipt)]
        for _ in invalid:
            with self.assertRaises(sdk.Level2Error):
                self.client_for().download(*self.args)
            for pattern in ("*.part", "*.pending", "*.gz"):
                self.assertFalse(list(self.cache.rglob(pattern)))
        self.assertEqual(self.client_for().download(*self.args).read_bytes(), self.csv)
        self.assertEqual(self.paths(), ["/v2/query"] * (len(invalid) + 1) + ["/v1/confirm"])

    def test_confirmation_interruption_and_failed_authentication_resume_without_requery(self):
        self.connection.getresponse.side_effect = [
            self.query(), TimeoutError(), response(503, {"error": "retry later"}),
            response(body=dict(self.receipt, bytes=len(self.csv) + 1)),
            response(body=dict(self.receipt, key="ab")),
            response(body=dict(self.receipt, key="00" * 32)), response(body=self.receipt),
        ]
        for error in (TimeoutError, sdk.Level2Error, sdk.Level2Error, sdk.Level2Error, InvalidTag):
            with self.assertRaises(error):
                self.client_for().download(*self.args)
            pending, = self.cache.rglob("*.pending")
            self.assertEqual(pending.read_bytes(), self.wire)
            self.assertFalse(list(self.cache.rglob("*.gz")))
            self.assertFalse(list(self.cache.rglob("*.part")))
        self.assertEqual(self.client_for().download(*self.args).read_bytes(), self.csv)
        self.assertEqual(self.paths(), ["/v2/query"] + ["/v1/confirm"] * 6)
        self.assertEqual(len({c.args[2] for c in self.connection.request.call_args_list[1:]}), 1)

    def test_corrupt_pending_fails_closed(self):
        self.connection.getresponse.side_effect = [self.query(), ConnectionResetError()]
        with self.assertRaises(ConnectionResetError):
            self.client_for().download(*self.args)
        pending, = self.cache.rglob("*.pending")
        pending.write_bytes(self.wire[:-1])
        with self.assertRaisesRegex(sdk.Level2Error, "Corrupt pending"):
            self.client_for().download(*self.args)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])

    def test_expiry_requires_explicit_retry(self):
        self.connection.getresponse.side_effect = [
            self.query(), response(410, {"error": "expired"}), response(204),
        ]
        with self.assertRaisesRegex(sdk.Level2Error, "410: expired"):
            self.client_for().download(*self.args)
        self.assertEqual(self.paths(), ["/v2/query", "/v1/confirm"])
        self.assertIsNone(self.client_for().download(*self.args))
        self.assertEqual(self.paths()[-1], "/v2/query")

    def test_http_errors_and_redirects_are_not_cached_or_followed(self):
        self.connection.getresponse.side_effect = [
            response(307, Location="https://another.example/v2/query"),
            response(403, {"error": "not allowed"}), response(204),
        ]
        with self.assertRaisesRegex(sdk.Level2Error, "307"):
            self.client_for().download(*self.args)
        with self.assertRaisesRegex(sdk.Level2Error, "403: not allowed"):
            self.client_for().download(*self.args)
        self.assertIsNone(self.client_for().download(*self.args))
        self.assertEqual(self.paths(), ["/v2/query"] * 3)

    def test_only_explicit_secure_edges_or_loopback(self):
        for origin in ("", "http://example.org", "http://localhost.example", "https://user@edge.example",
                       "https://edge.example/path", "http://[::1]example.org"):
            with self.subTest(origin=origin), self.assertRaises(ValueError):
                self.client_for(edge_origin=origin).download(*self.args)
        with self.assertRaises(ValueError):
            self.client_for(api_key="").download(*self.args)
        self.https.assert_not_called()
        self.http.assert_not_called()
        self.http.return_value.getresponse.return_value = response(204)
        self.assertIsNone(self.client_for(edge_origin="http://127.0.0.1:9999").download(*self.args))
        self.assertEqual(self.http.call_args.args, ("127.0.0.1", 9999))

    def test_sample_without_crypto_and_paid_import_before_network(self):
        sample = {"symbol": "600519.SH", "trading_days": 1, "trade_rows": 27297}
        with patch.dict(sys.modules, {"cryptography.hazmat.primitives": None}), \
                patch.object(sdk, "urlopen", return_value=BytesIO(json.dumps(sample).encode())) as get:
            client = self.client_for()
            self.assertEqual(client.sample(), sample)
            get.assert_called_once_with("https://china.example/products/level2/api/sample/v2/1/", timeout=15)
            with self.assertRaises(ImportError):
                client.download(*self.args)
        self.https.assert_not_called()
