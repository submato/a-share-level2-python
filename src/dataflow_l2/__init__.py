"""DataFlow Level2 historical data client."""
import csv
import io
import json
import os
import re
from contextlib import contextmanager
from hashlib import sha256
from http.client import HTTPConnection, HTTPSConnection
from ipaddress import ip_address
from pathlib import Path
from typing import Optional
from urllib.parse import urlsplit
from urllib.request import urlopen


__all__ = ["Level2", "Level2Error"]

_CHUNK = 1024 * 1024
_MAX_SAMPLE_BYTES = 1024 * 1024
_SITE = "https://level2.dataflowserver.org"
_REQUEST_ID = r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"


class Level2Error(RuntimeError):
    """An edge request failed or returned an invalid result."""

    def __init__(self, message, status=None):
        self.status = status
        super().__init__(f"HTTP {status}: {message}" if status else message)


def _edge_url(origin):
    if not origin or re.search(r"[\s\x00-\x1f\\?#@]", origin):
        raise ValueError("Set LEVEL2_EDGE_ORIGIN to the paid HTTPS origin")
    url = urlsplit(origin)
    host = url.hostname
    if not host or url.path not in ("", "/") or url.scheme not in ("http", "https"):
        raise ValueError("Invalid LEVEL2_EDGE_ORIGIN")
    try:
        loopback = ip_address(host).is_loopback
    except ValueError:
        loopback = host == "localhost"
    if url.scheme != "https" and not loopback:
        raise ValueError("LEVEL2_EDGE_ORIGIN requires HTTPS except on loopback")
    authority = f"[{host}]" if ":" in host else host
    if url.port is not None:
        authority += f":{url.port}"
    if authority != url.netloc.lower():
        raise ValueError("Invalid LEVEL2_EDGE_ORIGIN authority")
    return url


@contextmanager
def _locked(directory):
    """One lock per exact query, released by the OS even after process exit."""
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (directory / "lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl
            fcntl.flock(lock, fcntl.LOCK_EX)
        yield


@contextmanager
def _staging(directory):
    # Only the lock holder uses this path. Never publish a partial or unauthenticated file.
    path = directory / "download.part"
    try:
        yield path
    finally:
        path.unlink(missing_ok=True)


def _commit(part, destination):
    part.replace(destination)
    # Persist the rename before confirming or discarding the only recoverable copy.
    if os.name == "posix":
        directory_fd = os.open(destination.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)


def _receive(response, directory):
    request_id = response.getheader("X-Request-ID", "")
    size = response.getheader("X-Result-Bytes", "")
    if (response.getheader("Content-Type", "").split(";")[0].strip().lower() != "application/octet-stream"
            or not re.fullmatch(_REQUEST_ID, request_id)
            or not re.fullmatch(r"[1-9][0-9]{0,18}", size)
            or response.getheader("Content-Length") != str(int(size) + 28)
            or response.getheader("Transfer-Encoding") is not None):
        raise Level2Error("Invalid encrypted result headers")

    remaining = int(size) + 28
    digest = sha256()
    with _staging(directory) as part:
        with part.open("wb") as out:
            while remaining:
                chunk = response.read(min(_CHUNK, remaining))
                if not chunk:
                    raise Level2Error("Truncated encrypted result")
                out.write(chunk)
                digest.update(chunk)
                remaining -= len(chunk)
            out.flush()
            os.fsync(out.fileno())
        # Commit all retry state together before sending any confirmation.
        pending = directory / f"{request_id}.{size}.{digest.hexdigest()}.pending"
        _commit(part, pending)
    return pending


def _decrypt(pending, result, size, key, ciphers):
    with _staging(result.parent) as part:
        with pending.open("rb") as wire, part.open("wb") as out:
            nonce = wire.read(12)
            wire.seek(-16, os.SEEK_END)
            tag = wire.read(16)
            wire.seek(12)
            decryptor = ciphers.Cipher(ciphers.algorithms.AES(key), ciphers.modes.GCM(nonce, tag)).decryptor()
            remaining = size
            while remaining:
                chunk = wire.read(min(_CHUNK, remaining))
                if not chunk:
                    raise Level2Error("Truncated pending result")
                out.write(decryptor.update(chunk))
                remaining -= len(chunk)
            out.write(decryptor.finalize())
            out.flush()
            os.fsync(out.fileno())
        _commit(part, result)
    pending.unlink()


class Level2:
    def __init__(self, origin=_SITE, cache_dir=None, *, api_key=None, edge_origin=None):
        self._samples = origin.rstrip("/") + "/products/level2/api/sample"
        self.base = self._samples + "/v2"
        self.cache = Path(cache_dir) if cache_dir else Path.home() / ".cache" / "dataflow-l2"
        self._key = os.getenv("LEVEL2_API_KEY") if api_key is None else api_key
        self._edge = os.getenv("LEVEL2_EDGE_ORIGIN", _SITE if origin.rstrip("/") == _SITE else None) \
            if edge_origin is None else edge_origin

    @contextmanager
    def _post(self, edge, path, body):
        # http.client never follows redirects, including 307/308 POST redirects.
        transport = HTTPSConnection if edge.scheme == "https" else HTTPConnection
        # An explicit port prevents http.client from re-parsing bare IPv6 hosts.
        port = edge.port if edge.port is not None else (443 if edge.scheme == "https" else 80)
        # A cold full-year export can take several minutes before the first byte.
        connection = transport(edge.hostname, port, timeout=1800 if path == "/v1/query" else 45)
        try:
            prefix = "/level2" if edge.hostname == "level2.dataflowserver.org" else ""
            connection.request("POST", prefix + path, body, {
                "Authorization": f"Bearer {self._key}",
                "Content-Type": "application/json",
            })
            with connection.getresponse() as response:
                if response.status != 200 and not (path == "/v1/query" and response.status == 204):
                    try:
                        error = json.loads(response.read(65536))
                    except ValueError:
                        error = None
                    message = error.get("error") if isinstance(error, dict) else None
                    if not isinstance(message, str) or self._key in message:
                        message = None
                    raise Level2Error(message or "Unexpected edge response", response.status)
                yield response
        finally:
            connection.close()

    def download(self, symbol, start_date, end_date, channel="trades", *,
                 fields=None, start_time=None, end_time=None) -> Optional[Path]:
        """Return a cached .csv.gz Path for pandas.read_csv, or None for an empty query.

        Retry with identical arguments and the same cache to resume a lost confirmation.
        A 410 means the 30-minute reservation expired; another call can issue a fresh query.
        """
        edge = _edge_url(self._edge)
        if not self._key or not re.fullmatch(r"[!-~]+", self._key):
            raise ValueError("Set LEVEL2_API_KEY to the dedicated API key")
        query = dict(symbol=symbol, start_date=start_date, end_date=end_date, channel=channel)
        options = dict(fields=fields, start_time=start_time, end_time=end_time)
        query.update({name: value for name, value in options.items() if value is not None})
        body = json.dumps(query, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        scope = f"{edge.scheme}://{edge.netloc.lower()}".encode()
        identity = sha256(self._key.encode()).digest() + scope + b"\0" + body
        directory = self.cache / "v1" / sha256(identity).hexdigest()
        result = directory / "result.csv.gz"
        empty = directory / "empty"
        with _locked(directory):
            if result.is_file():
                return result
            if empty.is_file():
                return None

            from cryptography.hazmat.primitives import ciphers

            existing = [p for p in directory.iterdir() if p.suffix == ".pending"]
            if existing:
                pending, = existing  # Fail closed if the cache is ambiguous.
                with pending.open("rb") as wire:
                    digest = sha256()
                    for chunk in iter(lambda: wire.read(_CHUNK), b""):
                        digest.update(chunk)
                if digest.hexdigest() != pending.stem.split(".")[-1]:
                    raise Level2Error("Corrupt pending result; cannot safely retry")
            else:
                with self._post(edge, "/v1/query", body) as response:
                    if response.status == 204:
                        empty.touch()
                        return None
                    pending = _receive(response, directory)

            request_id, size, checksum = pending.stem.split(".")
            if not re.fullmatch(_REQUEST_ID, request_id) or pending.stat().st_size != int(size) + 28:
                raise Level2Error("Invalid pending result; cannot safely retry")
            confirmation = json.dumps({"request_id": request_id, "sha256": checksum}).encode()
            try:
                with self._post(edge, "/v1/confirm", confirmation) as response:
                    receipt = json.loads(response.read(65536))
            except Level2Error as exc:
                if exc.status == 410:
                    pending.unlink()
                raise
            if (not isinstance(receipt, dict) or type(receipt.get("bytes")) is not int
                    or receipt["bytes"] != int(size) or not isinstance(receipt.get("key"), str)
                    or not re.fullmatch(r"[0-9a-fA-F]{64}", receipt["key"])):
                raise Level2Error("Invalid confirmation receipt")
            _decrypt(pending, result, int(size), bytes.fromhex(receipt["key"]), ciphers)
            return result

    def query(self, symbol, start_date, end_date, channel="trades", *,
              fields=None, start_time=None, end_time=None):
        """Read the same cached download as a DataFrame, keeping dates and ticks as text."""
        # Fail before any billable request when the optional dependency is missing.
        import pandas as pd

        path = self.download(symbol, start_date, end_date, channel,
                             fields=fields, start_time=start_time, end_time=end_time)
        if path is None:
            return pd.DataFrame(columns=fields)
        text = ("万得代码", "交易所代码", "自然日", "时间", "成交代码", "委托代码", "BS标志",
                "wind_code", "ex_code", "date", "time", "trade_code", "order_code", "order_type",
                "bs_flag", "trade_flag")
        types = dict.fromkeys(text, "string")
        types.update(dict.fromkeys(("trade_id", "order_id", "ex_order_id",
                                    "ask_order_id", "bid_order_id"), "UInt64"))
        return pd.read_csv(path, compression="gzip", dtype=types,
                           keep_default_na=False, na_values=[""])

    def sample(self, days=1):
        """Return a cached 2025 trade summary for 1, 5, 23 or 243 trading days."""
        if type(days) is not int or days not in (1, 5, 23, 243):
            raise ValueError("days 必须是 1、5、23 或 243")
        url = f"{self.base}/{days}/"
        key = sha256(url.encode()).hexdigest()[:16]
        file = self.cache / f"600519-{days}-{key}.json"
        return self._sample(url, file, lambda payload: self._decode(payload, days))

    def sample_trades(self) -> list[dict[str, str]]:
        """Read the 100 free CSV records, preserving leading zeros and exact IDs."""
        url = self._samples + "/trades.csv"
        key = sha256(url.encode()).hexdigest()[:16]
        return self._sample(url, self.cache / f"trades-{key}.csv", self._decode_trades)

    def _sample(self, url, file, decode):
        # The public GET has no credentials, even when a paid key is configured.
        self.cache.mkdir(mode=0o700, parents=True, exist_ok=True)
        directory = self.cache / "samples" / file.stem
        with _locked(directory):
            try:
                return decode(file.read_bytes())
            except (FileNotFoundError, ValueError):
                pass
            with urlopen(url, timeout=15) as response:
                payload = response.read(_MAX_SAMPLE_BYTES + 1)
            if len(payload) > _MAX_SAMPLE_BYTES:
                raise ValueError("样例超过 1 MiB")
            result = decode(payload)
            with _staging(directory) as part:
                part.write_bytes(payload)
                part.replace(file)
            return result

    @staticmethod
    def _decode_trades(payload):
        reader = csv.reader(io.StringIO(payload.decode("utf-8-sig"), newline=""), strict=True)
        try:
            header = next(reader, [])
            if (len(header) < 2 or len(set(header)) != len(header)
                    or not all(name.strip() for name in header)):
                raise ValueError("样例 CSV 表头无效")
            rows = []
            for row in reader:
                if len(row) != len(header) or len(rows) >= 100:
                    raise ValueError("样例 CSV 列数或行数不符")
                rows.append(dict(zip(header, row)))
        except csv.Error as exc:
            raise ValueError("样例 CSV 格式无效") from exc
        if len(rows) != 100:
            raise ValueError("应有 100 条样例记录")
        return rows

    @staticmethod
    def _decode(payload, days):
        result = json.loads(payload)
        if (not isinstance(result, dict) or result.get("symbol") != "600519.SH"
                or result.get("trading_days") != days or not isinstance(result.get("trade_rows"), int)):
            raise ValueError("汇总与请求不符")
        return result
