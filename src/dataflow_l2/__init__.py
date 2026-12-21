"""DataFlow Level2 historical data client."""
import csv
import io
import json
import os
import re
import warnings
from contextlib import ExitStack, contextmanager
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


def _generation(directory):
    # Snapshot before waiting on the query lock. Unlike mtimes this also works
    # for consecutive empty results on filesystems with coarse timestamps.
    try:
        return (directory / "generation").read_bytes()
    except FileNotFoundError:
        return None


def _published(directory, *, recovered):
    token = (b"resume" if recovered else b"fresh") + os.urandom(16)
    with _staging(directory) as part:
        part.write_bytes(token)
        part.replace(directory / "generation")


def _warn_recovered():
    warnings.warn("已恢复上次下载的确认，本次未重新查询。若仍需刷新，请再次传入 refresh=True，可能再次扣量。",
                  RuntimeWarning, stacklevel=4)


class Level2:
    def __init__(self, origin=_SITE, cache_dir=None, *, api_key=None, edge_origin=None, sample_client="sdk"):
        if sample_client not in ("sdk", "mcp", None):
            raise ValueError("sample_client must be sdk, mcp or None")
        self._sample_client = sample_client if origin.rstrip("/") == _SITE else None
        self.cache_hits = {"sample": 0, "download": 0, "empty": 0}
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

    def _cache_scope(self, symbol):
        edge = _edge_url(self._edge)
        if not self._key or not re.fullmatch(r"[!-~]+", self._key):
            raise ValueError("Set LEVEL2_API_KEY to the dedicated API key")
        name = symbol.strip().upper() if isinstance(symbol, str) else ""
        if not re.fullmatch(r"[0-9]{6}(?:\.(?:SH|SZ|BJ))?|DEMO\.SZ", name):
            raise ValueError("Invalid symbol")
        code, _, venue = name.partition(".")
        if code.startswith(("51", "56", "58")) and venue != "BJ":
            venue = "SH"  # The service combines both Shanghai ETF feeds.
        if not venue:
            if code.startswith(("5", "6", "900")):
                venue = "SH"
            elif code.startswith(("0", "1", "2", "3")):
                venue = "SZ"
            elif code.startswith(("4", "8", "92")):
                venue = "BJ"
            else:
                raise ValueError("Specify the market suffix")
        scope = f"{edge.scheme}://{edge.netloc.lower()}".encode()
        prefix = sha256(self._key.encode()).digest() + scope + b"\0"
        tag = "symbol-" + sha256(prefix + f"{code}.{venue}".encode()).hexdigest()
        return edge, prefix, tag

    def clear_cache(self, symbol: str) -> int:
        """Clear this key and endpoint's paid results for a symbol, without a request.

        Return the number of entries removed immediately. Unlabelled legacy entries
        are invalidated on next access. Pending confirmations are always preserved.
        """
        _, _, tag = self._cache_scope(symbol)
        root = self.cache / "v1"
        # Legacy directory names hash the full query, so they cannot be enumerated
        # by symbol. Mark this scope only; never guess ownership from CSV contents.
        cleared = root / "cleared"
        cleared.mkdir(mode=0o700, parents=True, exist_ok=True)
        (cleared / tag).touch()
        removed = 0
        for marker in root.glob(f"*/{tag}"):
            directory = marker.parent
            if directory.is_symlink() or not re.fullmatch(r"[0-9a-f]{64}", directory.name):
                continue
            with _locked(directory):
                result, empty = directory / "result.csv.gz", directory / "empty"
                if result.is_file() or empty.is_file():
                    result.unlink(missing_ok=True)
                    empty.unlink(missing_ok=True)
                    removed += 1
        return removed

    def download(self, symbol, start_date, end_date, channel="trades", *,
                 fields=None, start_time=None, end_time=None, refresh=False) -> Optional[Path]:
        """Return a cached .csv.gz Path for pandas.read_csv, or None for an empty query.

        refresh=True bypasses completed results and may consume traffic again.
        Retry with identical arguments and the same cache to resume a lost confirmation.
        A 410 means the 30-minute reservation expired; another call can issue a fresh query.
        """
        with self._download(symbol, start_date, end_date, channel, fields, start_time, end_time, refresh) as path:
            return path

    @contextmanager
    def _download(self, symbol, start_date, end_date, channel, fields, start_time, end_time, refresh):
        if type(refresh) is not bool:
            raise ValueError("refresh must be a bool")
        edge, prefix, tag = self._cache_scope(symbol)
        query = dict(symbol=symbol, start_date=start_date, end_date=end_date, channel=channel)
        options = dict(fields=fields, start_time=start_time, end_time=end_time)
        query.update({name: value for name, value in options.items() if value is not None})
        root = self.cache / "v1"

        def encode(name):
            return json.dumps(dict(query, symbol=name), sort_keys=True, separators=(",", ":"),
                              allow_nan=False).encode()

        # Keep the original wire request. Only Shanghai ETFs share a cache key.
        body = encode(symbol)
        name = symbol.strip().upper()
        aliases = []
        if name.startswith(("51", "56", "58")) and not name.endswith(".BJ"):
            code = name[:6]
            aliases = [code, symbol, *(code + "." + suffix for suffix in
                                       ("SZ", "sh", "sz", "Sh", "sH", "Sz", "sZ"))]
            name = code + ".SH"
        else:
            name = symbol
        directory = root / sha256(prefix + encode(name)).hexdigest()
        before = _generation(directory) if refresh else None
        with ExitStack() as locks:
            # Always take the canonical lock first. Include existing v1 aliases
            # so old pending receipts and paid results survive the upgrade.
            locks.enter_context(_locked(directory))
            directories = [directory]
            for alias in aliases:
                old = root / sha256(prefix + encode(alias)).hexdigest()
                if old not in directories and old.is_dir() and not old.is_symlink():
                    locks.enter_context(_locked(old))
                    directories.append(old)
            pending = []
            for entry in directories:
                marker = entry / tag
                if not marker.exists():
                    if (root / "cleared" / tag).exists():
                        (entry / "result.csv.gz").unlink(missing_ok=True)
                        (entry / "empty").unlink(missing_ok=True)
                    marker.touch()
                pending.extend(p for p in entry.iterdir() if p.suffix == ".pending")

            current = _generation(directory)
            joined = refresh and current is not None and before != current
            if not pending and (not refresh or joined):
                # Before 0.1.3 multiple spellings could each hold a result.
                # Once a new result is published, never revive an older alias.
                candidates = directories if current is None else [directory]
                files = [d / f for d in candidates for f in ("result.csv.gz", "empty")
                         if (d / f).is_file()]
                if files:
                    hit = max(files, key=lambda p: p.stat().st_mtime_ns)
                    if joined and current.startswith(b"resume"):
                        _warn_recovered()
                    self.cache_hits["empty" if hit.name == "empty" else "download"] += 1
                    yield None if hit.name == "empty" else hit
                    return

            if len(pending) > 1:
                # Different legacy spellings could have separate reservations.
                # Never confirm more than the one explicitly requested.
                requested = root / sha256(prefix + body).hexdigest()
                pending = [p for p in pending if p.parent == requested]
                if len(pending) != 1:
                    raise Level2Error("存在多笔待确认下载，请保留缓存，用原证券写法重试并核对历史扣量。")
            path = self._fetch(edge, body, directory, pending[0] if pending else None)
            _published(directory, recovered=bool(pending))
            if pending and refresh:
                _warn_recovered()
            yield path

    def _fetch(self, edge, body, directory, pending):
        from cryptography.hazmat.primitives import ciphers

        result = directory / "result.csv.gz"
        empty = directory / "empty"
        if pending is not None:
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
                    result.unlink(missing_ok=True)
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
        empty.unlink(missing_ok=True)
        return result

    def query(self, symbol, start_date, end_date, channel="trades", *,
              fields=None, start_time=None, end_time=None, refresh=False):
        """Read a DataFrame. As with download(), refresh=True may consume traffic again."""
        # Fail before any billable request when the optional dependency is missing.
        import pandas as pd

        # Keep the query lock until pandas finishes opening and reading the file.
        with self._download(symbol, start_date, end_date, channel, fields, start_time, end_time, refresh) as path:
            return self._frame(pd, path, fields)

    @staticmethod
    def _frame(pd, path, fields):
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
                result = decode(file.read_bytes())
            except (FileNotFoundError, ValueError):
                pass
            else:
                self.cache_hits["sample"] += 1
                return result
            # Label only existing public GETs. Never change cache keys or send a cache hit.
            if self._sample_client:
                url += "?client=" + self._sample_client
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
