import gzip
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from http.client import HTTPResponse
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest.mock import Mock, patch

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from unittest import TestCase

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

    def test_exact_wire_contract_and_persistent_cache(self):
        self.connection.getresponse.side_effect = [self.query(), response(body=self.receipt)]
        options = dict(fields=["price", "time"], start_time="09:30:00", end_time="11:30:00")
        path = self.client_for().download(*self.args, **options)
        self.assertIsInstance(path, Path)
        self.assertEqual(path.suffixes, [".csv", ".gz"])
        self.assertEqual(path.read_bytes(), self.csv)
        self.assertNotIn("dedicated-key", str(path))
        self.assertEqual(self.client_for().download(*self.args, **options), path)
        self.assertEqual(self.paths(), ["/v1/query", "/v1/confirm"])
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
        self.assertEqual(self.paths(), ["/v1/query"] * 5)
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
        self.assertEqual(self.paths(), ["/v1/query", "/v1/confirm"])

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
        self.assertEqual(self.paths(), ["/v1/query"] * (len(invalid) + 1) + ["/v1/confirm"])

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
        self.assertEqual(self.paths(), ["/v1/query"] + ["/v1/confirm"] * 6)
        self.assertEqual(len({c.args[2] for c in self.connection.request.call_args_list[1:]}), 1)

    def test_corrupt_pending_fails_closed(self):
        self.connection.getresponse.side_effect = [self.query(), ConnectionResetError()]
        with self.assertRaises(ConnectionResetError):
            self.client_for().download(*self.args)
        pending, = self.cache.rglob("*.pending")
        pending.write_bytes(self.wire[:-1])
        with self.assertRaisesRegex(sdk.Level2Error, "Corrupt pending"):
            self.client_for().download(*self.args)
        self.assertEqual(self.paths(), ["/v1/query", "/v1/confirm"])

    def test_expiry_requires_explicit_retry(self):
        self.connection.getresponse.side_effect = [
            self.query(), response(410, {"error": "expired"}), response(204),
        ]
        with self.assertRaisesRegex(sdk.Level2Error, "410: expired"):
            self.client_for().download(*self.args)
        self.assertEqual(self.paths(), ["/v1/query", "/v1/confirm"])
        self.assertIsNone(self.client_for().download(*self.args))
        self.assertEqual(self.paths()[-1], "/v1/query")

    def test_http_errors_and_redirects_are_not_cached_or_followed(self):
        self.connection.getresponse.side_effect = [
            response(307, Location="https://another.example/v1/query"),
            response(403, {"error": "not allowed"}), response(204),
        ]
        with self.assertRaisesRegex(sdk.Level2Error, "307"):
            self.client_for().download(*self.args)
        with self.assertRaisesRegex(sdk.Level2Error, "403: not allowed"):
            self.client_for().download(*self.args)
        self.assertIsNone(self.client_for().download(*self.args))
        self.assertEqual(self.paths(), ["/v1/query"] * 3)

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
