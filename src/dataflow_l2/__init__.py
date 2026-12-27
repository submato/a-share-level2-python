"""DataFlow Level2 historical data client."""
import base64
import csv
import gzip
import io
import json
import os
import re
import select
import warnings
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from datetime import date, datetime, time as clock, timedelta, timezone
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPSConnection, RemoteDisconnected
from ipaddress import ip_address
from pathlib import Path
from threading import Lock, local
from time import perf_counter
from typing import Optional
from urllib.parse import urlsplit
from urllib.request import urlopen
from uuid import uuid4


__all__ = ["Level2", "Level2Error"]
__version__ = "0.1.11"

_CHUNK = 1024 * 1024
_MAX_SAMPLE_BYTES = 1024 * 1024
_SITE = "https://level2.dataflowserver.org"
_REQUEST_ID = r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
_QUERY = "/v2/query"
_DIRECT = "/v3/query"
_DIRECT_FORMAT = "adaptive"
_RESULTS = ("result.parquet", "result.csv.gz", "empty")
_TEXT = ("万得代码", "交易所代码", "自然日", "时间", "成交代码", "委托代码", "BS标志",
         "wind_code", "ex_code", "date", "time", "trade_code", "order_code", "order_type",
         "bs_flag", "trade_flag")
_IDS = ("trade_id", "order_id", "ex_order_id", "ask_order_id", "bid_order_id")

# Weekday closures from the service's exchange_calendars 4.13.4 XSHG sessions.
# Unknown years skip weekends only: never guess a future weekday closure.
_CLOSURES = {
    2007: "0101 0102 0103 0219 0220 0221 0222 0223 0501 0502 0503 0504 0507 1001 1002 1003 1004 1005 1231",
    2008: "0101 0206 0207 0208 0211 0212 0404 0501 0502 0609 0915 0929 0930 1001 1002 1003",
    2009: "0101 0102 0126 0127 0128 0129 0130 0406 0501 0528 0529 1001 1002 1005 1006 1007 1008",
    2010: "0101 0215 0216 0217 0218 0219 0405 0503 0614 0615 0616 0922 0923 0924 1001 1004 1005 1006 1007",
    2011: "0103 0202 0203 0204 0207 0208 0404 0405 0502 0606 0912 1003 1004 1005 1006 1007",
    2012: "0102 0103 0123 0124 0125 0126 0127 0402 0403 0404 0430 0501 0622 1001 1002 1003 1004 1005",
    2013: "0101 0102 0103 0211 0212 0213 0214 0215 0404 0405 0429 0430 0501 0610 0611 0612 0919 0920 1001 1002 1003 1004 1007",
    2014: "0101 0131 0203 0204 0205 0206 0407 0501 0502 0602 0908 1001 1002 1003 1006 1007",
    2015: "0101 0102 0218 0219 0220 0223 0224 0406 0501 0622 0903 0904 1001 1002 1005 1006 1007",
    2016: "0101 0208 0209 0210 0211 0212 0404 0502 0609 0610 0915 0916 1003 1004 1005 1006 1007",
    2017: "0102 0127 0130 0131 0201 0202 0403 0404 0501 0529 0530 1002 1003 1004 1005 1006",
    2018: "0101 0215 0216 0219 0220 0221 0405 0406 0430 0501 0618 0924 1001 1002 1003 1004 1005 1231",
    2019: "0101 0204 0205 0206 0207 0208 0405 0501 0502 0503 0607 0913 1001 1002 1003 1004 1007",
    2020: "0101 0124 0127 0128 0129 0130 0131 0406 0501 0504 0505 0625 0626 1001 1002 1005 1006 1007 1008",
    2021: "0101 0211 0212 0215 0216 0217 0405 0503 0504 0505 0614 0920 0921 1001 1004 1005 1006 1007",
    2022: "0103 0131 0201 0202 0203 0204 0404 0405 0502 0503 0504 0603 0912 1003 1004 1005 1006 1007",
    2023: "0102 0123 0124 0125 0126 0127 0405 0501 0502 0503 0622 0623 0929 1002 1003 1004 1005 1006",
    2024: "0101 0209 0212 0213 0214 0215 0216 0404 0405 0501 0502 0503 0610 0916 0917 1001 1002 1003 1004 1007",
    2025: "0101 0128 0129 0130 0131 0203 0204 0404 0501 0502 0505 0602 1001 1002 1003 1006 1007 1008",
    2026: "0101 0102 0216 0217 0218 0219 0220 0223 0406 0501 0504 0505 0619 0925 1001 1002 1005 1006 1007",
}


def _date_range(start, end):
    if not all(isinstance(v, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", v) for v in (start, end)):
        raise ValueError("日期格式应为 YYYY-MM-DD")
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if first > last:
        raise ValueError("开始日期不能晚于结束日期")
    return first, last


def _trading_days(start, end):
    first, last = _date_range(start, end)
    for ordinal in range(first.toordinal(), last.toordinal() + 1):
        day = date.fromordinal(ordinal)
        if day.weekday() < 5 and f"{day.month:02}{day.day:02}" not in _CLOSURES.get(day.year, ""):
            yield day.isoformat()


def _check_options(channel, fields, start_time, end_time):
    if not isinstance(channel, str) or channel.strip().lower() not in ("trades", "orders", "quotes"):
        raise ValueError("Invalid channel")
    if fields is not None and (
        not isinstance(fields, (list, tuple)) or not fields
        or any(not isinstance(f, str) or not f.strip() or not f.isprintable() for f in fields)
        or len(set(fields)) != len(fields)
    ):
        raise ValueError("fields 应为非空且不重复的字段列表")
    for value in (start_time, end_time):
        if value is not None and (not isinstance(value, str) or not re.fullmatch(
                r"(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{3})?", value, re.ASCII)):
            raise ValueError("时间格式应为 HH:MM:SS 或 HH:MM:SS.mmm")
    if start_time and end_time and clock.fromisoformat(start_time) > clock.fromisoformat(end_time):
        raise ValueError("开始时间不能晚于结束时间")


class Level2Error(RuntimeError):
    """An edge request failed or returned an invalid result."""

    retry_file = None

    def __init__(self, message, status=None, *, retry_after=None):
        self.status = status
        self.retry_after = retry_after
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


def _read_receipt(response):
    raw = response.read(65537)
    if len(raw) > 65536 or response.length or not response.isclosed():
        raise Level2Error("Incomplete or oversized confirmation receipt")
    return json.loads(raw)


_PARTIAL_DAY = r"[0-9]{4}-[0-9]{2}-[0-9]{2}:[1-9][0-9]{0,9}(?:@[0-9]{9})?"


def _decode_warnings(raw):
    """Optional UTF-8 JSON metadata. Never reject a delivery for an unknown notice."""
    if not raw or len(raw) > 2048:
        return []
    try:
        items = json.loads(base64.b64decode(raw, validate=True).decode("utf-8"))
    except (ValueError, RecursionError):
        return []
    if not isinstance(items, list):
        return []
    return [item for item in items if isinstance(item, dict)
            and isinstance(item.get("code"), str) and re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", item["code"])
            and item.get("level") in ("info", "warning", "error")
            and isinstance(item.get("message"), str) and item["message"].strip()
            and item["message"].isprintable() and isinstance(item.get("details", {}), dict)]


def _coverage_headers(response):
    missing = response.getheader("X-Level2-Missing-Days", "")
    partial = response.getheader("X-Level2-Partial-Days", "")
    if missing and not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:,[0-9]{4}-[0-9]{2}-[0-9]{2}){0,255}", missing):
        raise Level2Error("缺失日期列表异常，未发送扣量确认。")
    if partial and (len(missing) + len(partial) > 2816
                    or not all(re.fullmatch(_PARTIAL_DAY, item) for item in partial.split(","))):
        raise Level2Error("异常记录列表有误，未发送扣量确认。")
    return missing, partial


def _save_missing(directory, name, raw):
    path = directory / name
    if not raw:
        path.unlink(missing_ok=True)
        return
    with _staging(directory) as part:
        with part.open("wb") as out:
            out.write(raw.encode("ascii"))
            out.flush()
            os.fsync(out.fileno())
        _commit(part, path)


def _missing(directory, name="missing-days"):
    try:
        return (directory / name).read_text("ascii")
    except FileNotFoundError:
        return ""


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


def _invalidate(directory, keep=None):
    # The CSV may be either the original delivery or a local Parquet export.
    # A refresh must invalidate that export even when only query() was called.
    for name in (*_RESULTS, "converting", "missing-days", "result-partial", "result-warnings"):
        path = directory / name
        if path != keep:
            path.unlink(missing_ok=True)


def _direct_key(directory, body):
    # Use the same query lock as V2. Persist before the first socket write:
    # even losing *all* response headers doesn't imply a failed charge.
    marker = directory / "v3-retry"
    fingerprint = sha256(_DIRECT_FORMAT.encode() + b"\0" + body).hexdigest()
    try:
        state = marker.read_text("ascii")
    except FileNotFoundError:
        key = str(uuid4())
        _save_missing(directory, marker.name, f"{key}:{fingerprint}")
        return key, False
    key, _, saved = state.partition(":")
    if not re.fullmatch(_REQUEST_ID, key) or saved != fingerprint:
        raise Level2Error("重试记录异常或交付格式不同。请用原 SDK、原参数和缓存核对订单，未发起新查询。")
    return key, True


def _receive_direct(response, directory):
    size = response.getheader("X-Result-Bytes", "")
    fmt = response.getheader("X-Result-Format", "")
    if (response.getheader("Content-Type", "").split(";")[0].strip().lower() != "application/octet-stream"
            or not re.fullmatch(_REQUEST_ID, response.getheader("X-Request-ID", ""))
            or not re.fullmatch(r"[1-9][0-9]{0,18}", size)
            or response.getheader("Content-Length") != size or response.getheader("Transfer-Encoding")
            or response.getheader("Content-Encoding", "identity") != "identity"
            or fmt not in ("csv.gz", "parquet") or (_DIRECT_FORMAT == "csv.gz" and fmt != "csv.gz")):
        raise Level2Error("交付信息异常。")
    result = directory / ("result." + fmt)
    remaining = int(size)
    with _staging(directory) as part:
        with part.open("wb") as out:
            while remaining:
                chunk = response.read(min(remaining, _CHUNK))
                if not chunk:
                    raise Level2Error("文件未收齐。")
                out.write(chunk)
                remaining -= len(chunk)
            out.flush()
            os.fsync(out.fileno())
        with part.open("rb") as src:
            if fmt == "parquet":
                if int(size) < 12 or src.read(4) != b"PAR1":
                    raise Level2Error("Parquet 文件异常。")
                src.seek(-4, 2)
                if src.read(4) != b"PAR1":
                    raise Level2Error("Parquet 文件异常。")
            elif int(size) < 18 or src.read(3) != b"\x1f\x8b\x08":
                raise Level2Error("CSV.gz 文件异常。")
        _commit(part, result)
    return result


def _decrypt(pending, directory, size, key, ciphers):
    with _staging(directory) as part:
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
        # Inspect only authenticated plaintext, never a format hint from HTTP.
        with part.open("rb") as source:
            magic = source.read(4)
        if magic == b"PAR1":
            result = directory / "result.parquet"
        elif magic.startswith(b"\x1f\x8b"):
            result = directory / "result.csv.gz"
        else:
            raise Level2Error("Unknown authenticated result format")
        _commit(part, result)
        _invalidate(directory, keep=result)
    _save_missing(directory, "missing-days", _missing(pending.parent, "pending-days"))
    _save_missing(directory, "result-partial", _missing(pending.parent, "pending-partial"))
    _save_missing(directory, "result-warnings", _missing(pending.parent, "pending-warnings"))
    pending.unlink()
    (pending.parent / "pending-days").unlink(missing_ok=True)
    (pending.parent / "pending-partial").unlink(missing_ok=True)
    (pending.parent / "pending-warnings").unlink(missing_ok=True)
    return result


def _normalize(table):
    """Restore public text and identifier types before any float conversion."""
    import pyarrow as pa
    import pyarrow.compute as pc

    for i, name in enumerate(table.column_names):
        if name not in _TEXT and name not in _IDS:
            continue
        values = table.column(i)
        if name in _TEXT or not pa.types.is_integer(values.type):
            values = values.cast(pa.string())
            values = pc.if_else(pc.equal(values, ""), None, values)
        if name in _IDS:
            values = values.cast(pa.uint64())
        elif name in ("time", "时间"):
            values = pc.utf8_lpad(values, 9, "0")
        table = table.set_column(i, name, values)
    return table


def _parquet_frame(pd, path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    with pq.ParquetFile(path) as source:
        table = _normalize(source.read())
    # Compact integer columns should look like pandas.read_csv's inferred
    # int64 (or float64 with gaps). Only identifiers use nullable UInt64.
    for i, field in enumerate(table.schema):
        if field.name not in _IDS and pa.types.is_integer(field.type):
            values = table.column(i)
            try:
                values = values.cast(pa.int64())
            except pa.ArrowInvalid:
                # A genuine uint64 outside int64's range must stay exact.
                continue
            table = table.set_column(i, field.name, values)
    types = {pa.string(): pd.StringDtype(), pa.uint64(): pd.UInt64Dtype()}
    return table.to_pandas(ignore_metadata=True, types_mapper=types.get)


def _as_csv(path):
    """Export at most one Arrow batch at a time, under the paid query lock."""
    if path is None or path.suffix != ".parquet":
        return path
    directory = path.parent
    target = directory / "result.csv.gz"
    marker = directory / "converting"
    if target.is_file():
        marker.unlink(missing_ok=True)
        return target
    # A failed export (including process exit) must be resumable locally,
    # even when the caller repeats the original refresh=True invocation.
    marker.touch()
    import pyarrow as pa
    import pyarrow.csv as arrow_csv
    import pyarrow.parquet as pq

    with _staging(directory) as part:
        with pq.ParquetFile(path) as source, part.open("wb") as out:
            with gzip.GzipFile(filename="", fileobj=out, mode="wb", compresslevel=1, mtime=0) as sink:
                first = True
                for batch in source.iter_batches(batch_size=65536):
                    table = _normalize(pa.Table.from_batches([batch]))
                    arrow_csv.write_csv(table, sink, write_options=arrow_csv.WriteOptions(include_header=first))
                    first = False
                if first:
                    arrow_csv.write_csv(source.schema_arrow.empty_table(), sink)
            out.flush()
            os.fsync(out.fileno())
        _commit(part, target)
    marker.unlink()
    return target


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
    def __init__(self, origin=_SITE, cache_dir=None, *, api_key=None, edge_origin=None, sample_client="sdk",
                 keep_alive=True, delivery="v3"):
        """Official queries charge for the compressed result before sending it."""
        if delivery not in ("v2", "v3") or type(keep_alive) is not bool:
            raise ValueError("请移除 delivery 参数，keep_alive 应为布尔值。")
        self._delivery = delivery
        if sample_client not in ("sdk", "mcp", None):
            raise ValueError("sample_client must be sdk, mcp or None")
        self._sample_client = sample_client if origin.rstrip("/") == _SITE else None
        self._metrics = local()
        self._keep_alive = keep_alive
        self._idle_lock = Lock()
        self._idle = None
        self.cache_hits = {"sample": 0, "download": 0, "empty": 0}
        self._samples = origin.rstrip("/") + "/products/level2/api/sample"
        self.base = self._samples + "/v2"
        self.cache = Path(cache_dir) if cache_dir else Path.home() / ".cache" / "dataflow-l2"
        self._key = os.getenv("LEVEL2_API_KEY") if api_key is None else api_key
        self._edge = os.getenv("LEVEL2_EDGE_ORIGIN", _SITE if origin.rstrip("/") == _SITE else None) \
            if edge_origin is None else edge_origin

    @property
    def last_missing_days(self):
        """本线程上次查询中该证券无记录的交易日，不含仅时段为空的日期。"""
        return getattr(self._metrics, "missing_days", ())

    @property
    def last_dropped_rows(self):
        """按交易日列出剔除的异常行数，不代表缺失的成交笔数。"""
        return dict(getattr(self._metrics, "dropped_rows", {}))

    @property
    def last_warnings(self):
        """本线程最近一次查询的提示（含缓存命中）；按 code 判断，勿解析文案。"""
        return tuple(deepcopy(getattr(self._metrics, "notices", [])))

    def _notice_header(self, response):
        raw = response.getheader("X-Level2-Warnings", "")
        items = _decode_warnings(raw)
        if not items or (self._key and self._key in json.dumps(items, ensure_ascii=False)):
            return ""
        return raw

    def _report_notices(self, encoded, fallback):
        items = _decode_warnings(encoded)
        codes = {item["code"] for item in items}
        items.extend(item for item in fallback if item["code"] not in codes)
        for item in items:
            self._metrics.notices.append(item)
            warnings.warn(item["message"], RuntimeWarning, stacklevel=4)

    def _report_missing(self, directory):
        fallback = []
        raw = _missing(directory)
        if raw:
            self._metrics.missing_days = tuple(raw.split(","))
            fallback.append({"code": "missing_days", "level": "warning",
                             "message": f"以下交易日无该证券记录，结果未补零：{raw}"})
        partial = _missing(directory, "result-partial")
        if partial:
            notes = []
            for item in partial.split(","):
                day, value = item.split(":")
                count, _, first = value.partition("@")
                self._metrics.dropped_rows[day] = int(count)
                note = f"{day} 剔除 {count} 条异常记录"
                if first:
                    note += f"，早盘有缺口，首笔可用成交为 {first[:2]}:{first[2:4]}:{first[4:6]}.{first[6:]}"
                notes.append(note)
            fallback.append({"code": "partial_rows", "level": "warning",
                             "message": "数据不完整：" + "；".join(notes)})
        self._report_notices(_missing(directory, "result-warnings"), fallback)

    @property
    def last_timings(self):
        """Last download on this thread; elapsed seconds, no identifiers or credentials."""
        return dict(getattr(self._metrics, "timings", {}))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _swap_idle(self, entry):
        # A single client-wide slot. Concurrent callers never share a live request.
        with self._idle_lock:
            old, self._idle = self._idle, entry
        return old

    def close(self):
        """Close the idle connection without interrupting any active download."""
        old = self._swap_idle(None)
        if old:
            old[-1].close()

    def _take_idle(self, edge):
        old = self._swap_idle(None)
        if not old:
            return None
        pid, target, released, conn = old
        try:
            # Readability on an idle HTTP/1.1 socket can mean a peer FIN.
            sock = conn.sock
            if (pid == os.getpid() and edge == target and perf_counter() - released < 15
                    and sock is not None and not select.select([sock], [], [], 0)[0]):
                conn.timeout = 1800
                sock.settimeout(conn.timeout)
                return conn
        except (OSError, TypeError, ValueError):
            pass
        conn.close()
        return None

    @staticmethod
    def _connection(edge, timeout):
        # http.client never follows redirects, including 307/308 POST redirects.
        transport = HTTPSConnection if edge.scheme == "https" else HTTPConnection
        # An explicit port prevents http.client from re-parsing bare IPv6 hosts.
        port = edge.port if edge.port is not None else (443 if edge.scheme == "https" else 80)
        return transport(edge.hostname, port, timeout=timeout)

    def _effective_end(self, start, end, channel):
        first, last = _date_range(start, end)
        today = datetime.now(timezone(timedelta(hours=8))).date()
        if first > today:
            raise Level2Error("不能查询未来日期。本次未扣流量。", 400)
        if last <= today:
            return end
        edge = _edge_url(self._edge)
        prefix = "/level2" if edge.hostname == "level2.dataflowserver.org" else ""
        conn = self._connection(edge, 15)
        try:
            conn.request("GET", f"{prefix}/v1/availability/{channel.strip().lower()}?end_date={end}")
            with conn.getresponse() as response:
                if response.status != 200:
                    raise ValueError
                notices = self._notice_header(response)
                latest = json.loads(response.read(1024))["latest"]
                if (not isinstance(latest, str) or date.fromisoformat(latest).isoformat() != latest
                        or latest > today.isoformat()):
                    raise ValueError
        except (KeyError, TypeError, ValueError, OSError, HTTPException):
            raise Level2Error("暂时无法确认最新可用交易日。本次未扣流量。", 503) from None
        finally:
            conn.close()
        if latest < start:
            raise Level2Error(f"所选区间尚无可用交易日，最新可用交易日为 {latest}。本次未扣流量。", 400)
        self._report_notices(notices, [{"code": "end_clipped", "level": "warning",
                                       "message": f"结束日期 {end} 在未来，已自动截取至最新可用交易日 {latest}。"}])
        return latest

    @contextmanager
    def _post(self, connection, edge, path, body, *, direct_key=None):
        prefix = "/level2" if edge.hostname == "level2.dataflowserver.org" else ""
        headers = {
            "Authorization": f"Bearer {self._key}",
            "Content-Type": "application/json",
        }
        if direct_key:
            headers["Idempotency-Key"] = direct_key
        if direct_key or (prefix and path == _QUERY):
            headers["X-Level2-SDK-Version"] = __version__
            headers["X-Level2-Missing"] = "report"
            headers["X-Level2-Partial"] = "report"
        connection.request("POST", prefix + path, body, headers)
        with connection.getresponse() as response:
            for item in response.getheader("Server-Timing", "").split(","):
                match = re.fullmatch(r"(admit|export|encrypt|reserve|empty|confirm|digest|charge);dur=(\d{1,10}(?:\.\d+)?)",
                                     item.strip(), re.ASCII)
                if match:
                    self._metrics.timings[f"server_{match[1]}_s"] = float(match[2]) / 1000
            if response.status != 200 and not (path in (_QUERY, _DIRECT) and response.status == 204):
                try:
                    error = json.loads(response.read(65536))
                except ValueError:
                    error = None
                message = error.get("error") if isinstance(error, dict) else None
                if not isinstance(message, str) or self._key in message:
                    message = None
                if path in (_QUERY, _DIRECT) and response.status == 402 and edge.hostname == "level2.dataflowserver.org":
                    hint = ("可用流量不足，请缩小查询范围，或查看余额与充值："
                            f"{_SITE}/products/level2/api/recharge/?utm_source=python_sdk"
                            "&utm_medium=client&utm_campaign=level2_2026_q4&utm_content=query_402")
                    raise Level2Error(f"{message}\n{hint}" if message else hint, 402)
                if (path in (_QUERY, _DIRECT) and response.status == 429 and isinstance(error, dict)
                        and error.get("code") == "query_busy"):
                    delay = error.get("retry_after")
                    if type(delay) is not int or not 1 <= delay <= 3600:
                        delay = 30
                    raise Level2Error(message or f"查询繁忙，未受理、未扣量。请在 {delay} 秒后重试。",
                                      429, retry_after=delay)
                failure = Level2Error(message or "Unexpected edge response", response.status)
                failure.export_failed = isinstance(error, dict) and error.get("code") == "export_failed"
                raise failure
            yield response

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
                if any((directory / name).is_file() for name in _RESULTS):
                    _invalidate(directory)
                    removed += 1
        return removed

    def download(self, symbol, start_date, end_date, channel="trades", *,
                 fields=None, start_time=None, end_time=None, refresh=False) -> Optional[Path]:
        """Return a cached .csv.gz Path for pandas.read_csv, or None for an empty query.

        refresh=True bypasses completed results and may consume traffic again.
        Retry with identical arguments and the same cache within 30 minutes of the initial charge.
        A 410 means the retry expired; check billing before starting a new order.
        """
        started = perf_counter()
        with self._download(symbol, start_date, end_date, channel, fields, start_time, end_time,
                            refresh, as_csv=True) as path:
            converting = perf_counter()
            result = _as_csv(path)
            if path is not None and path.suffix == ".parquet":
                self._metrics.timings["csv_s"] = perf_counter() - converting
        if self._metrics.timings["source"] in ("network", "resume"):
            self._metrics.timings["total_s"] = perf_counter() - started
        return result

    def download_batch(self, symbols, start_date, end_date, channel="trades", *,
                       fields=None, start_time=None, end_time=None):
        """Download serially, returning (symbol, trading day, path or None) tuples.

        Each uncached symbol/day is billed separately. Repeat with the same
        arguments and cache to recover an interrupted download.
        """
        if not isinstance(symbols, (list, tuple)) or not symbols:
            raise ValueError("symbols 应为非空证券代码列表")
        _check_options(channel, fields, start_time, end_time)
        unique = {}
        for symbol in symbols:
            # Validate the entire list before making the first billable request.
            _, _, tag = self._cache_scope(symbol)
            unique.setdefault(tag, symbol)
        results = []
        self._metrics.timings = {"source": "closed"}
        self._metrics.notices = []
        end_date = self._effective_end(start_date, end_date, channel)
        batch_notices = self._metrics.notices
        for day in _trading_days(start_date, end_date):
            for symbol in unique.values():
                try:
                    path = self.download(symbol, day, day, channel, fields=fields,
                                         start_time=start_time, end_time=end_time)
                except (Level2Error, OSError, HTTPException) as exc:
                    exc.add_note(f"批量下载停在 {symbol} {day}。保留缓存，使用相同参数重跑可续传。")
                    raise
                finally:
                    if self._metrics.notices is not batch_notices:
                        batch_notices.extend(self._metrics.notices)
                        self._metrics.notices = batch_notices
                results.append((symbol, day, path))
        return results

    @contextmanager
    def _download(self, symbol, start_date, end_date, channel, fields, start_time, end_time,
                  refresh, *, as_csv=False):
        self._metrics.timings = {}
        self._metrics.missing_days = ()
        self._metrics.dropped_rows = {}
        self._metrics.notices = []
        if type(refresh) is not bool:
            raise ValueError("refresh must be a bool")
        edge, prefix, tag = self._cache_scope(symbol)
        _check_options(channel, fields, start_time, end_time)
        _date_range(start_date, end_date)
        query = dict(symbol=symbol, start_date=start_date, end_date=end_date, channel=channel)
        options = dict(fields=fields, start_time=start_time, end_time=end_time)
        query.update({name: value for name, value in options.items() if value is not None})
        root = self.cache / "v1"

        def encode(name):
            return json.dumps(dict(query, symbol=name), sort_keys=True, separators=(",", ":"),
                              allow_nan=False).encode()

        # Only Shanghai ETFs share a cache key. V3 also pins the wire spelling.
        name = symbol.strip().upper()
        aliases = []
        if name.startswith(("51", "56", "58")) and not name.endswith(".BJ"):
            code = name[:6]
            aliases = [code, symbol, *(code + "." + suffix for suffix in
                                       ("SZ", "sh", "sz", "Sh", "sH", "Sz", "sZ"))]
            name = code + ".SH"
        else:
            name = symbol
        # A newly published session must not turn a retry into a longer paid query.
        requested = root / sha256(prefix + encode(name)).hexdigest()
        pinned = _missing(requested, "v3-end")
        if pinned and re.fullmatch(r"\d{4}-\d{2}-\d{2}", pinned) and start_date <= pinned < end_date:
            query["end_date"] = pinned
            target = root / sha256(prefix + encode(name)).hexdigest()
            if not (target / "v3-retry").exists():
                pinned = ""
        else:
            pinned = ""
        if pinned:
            self._report_notices("", [{"code": "end_clipped", "level": "warning",
                                       "message": f"正在恢复上次下载，沿用原截止日 {pinned}。"}])
        query["end_date"] = pinned or self._effective_end(start_date, end_date, channel)
        if next(_trading_days(start_date, query["end_date"]), None) is None:
            self._metrics.timings["source"] = "closed"
            yield None
            return
        body = encode(name if self._delivery == "v3" else symbol)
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
                        _invalidate(entry)
                    marker.touch()
                pending.extend(p for p in entry.iterdir() if p.suffix == ".pending")

            direct_retry = (directory / "v3-retry").exists()
            if direct_retry and (pending or self._delivery != "v3"):
                raise Level2Error("有未完成的订单，请保留原缓存，使用原来的下载方式重试并核对扣量。")
            current = _generation(directory)
            joined = refresh and current is not None and before != current
            retry_export = as_csv and (directory / "converting").is_file()
            if not pending and not direct_retry and (not refresh or joined or retry_export):
                # Before 0.1.3 multiple spellings could each hold a result.
                # Once a new result is published, never revive an older alias.
                candidates = directories if current is None else [directory]
                files = []
                for entry in candidates:
                    for name in _RESULTS:  # Prefer original Parquet over a newer CSV export.
                        if (entry / name).is_file():
                            files.append(entry / name)
                            break
                if files:
                    hit = max(files, key=lambda p: p.stat().st_mtime_ns)
                    if joined and current.startswith(b"resume"):
                        _warn_recovered()
                    if retry_export:
                        locks.callback(_published, directory, recovered=True)
                        if refresh:
                            warnings.warn("上次 CSV 转换未完成，本次仅恢复本地转换，未重新查询。",
                                          RuntimeWarning, stacklevel=3)
                    self._metrics.timings["source"] = "cache"
                    self.cache_hits["empty" if hit.name == "empty" else "download"] += 1
                    self._report_missing(hit.parent)
                    yield None if hit.name == "empty" else hit
                    return

            if len(pending) > 1:
                # Different legacy spellings could have separate reservations.
                # Never confirm more than the one explicitly requested.
                original = root / sha256(prefix + encode(symbol)).hexdigest()
                pending = [p for p in pending if p.parent == original]
                if len(pending) != 1:
                    raise Level2Error("存在多笔待确认下载，请保留缓存，用原证券写法重试并核对历史扣量。")
            # Explicit legacy transport is only for private servers and saved receipts.
            if not pending and edge.hostname == "level2.dataflowserver.org" and self._delivery == "v2":
                raise Level2Error("旧下载方式已停用。请移除 delivery 参数。新下载在发送文件前扣量。")
            if self._delivery == "v3" and not pending and requested != directory:
                with _locked(requested):
                    _save_missing(requested, "v3-end", query["end_date"])
            path = self._fetch(edge, body, directory, pending[0] if pending else None)
            # Publish just before unlocking, so refreshes arriving during a
            # long CSV export or DataFrame read also join this delivery.
            locks.callback(_published, directory, recovered=bool(pending or direct_retry))
            self._report_missing(directory)
            if pending and refresh:
                _warn_recovered()
            yield path

    def _direct(self, connection, edge, body, directory, timings):
        marker = directory / "v3-retry"
        key, retry = _direct_key(directory, body)
        timings.update(source="resume" if retry else "network", protocol="v3")
        start = perf_counter()
        try:
            with self._post(connection, edge, _DIRECT, body, direct_key=key) as response:
                headers = perf_counter()
                timings["query_s"] = headers - start
                missing, partial = _coverage_headers(response)
                notices = self._notice_header(response)
                if response.status == 204:
                    response.read()
                    result = directory / "empty"
                    result.touch()
                else:
                    result = _receive_direct(response, directory)
                    timings.update(download_s=perf_counter() - headers,
                                   delivery_format=response.getheader("X-Result-Format"),
                                   delivered_bytes=int(response.getheader("X-Result-Bytes")))
                _invalidate(directory, keep=result)
                _save_missing(directory, "missing-days", missing)
                _save_missing(directory, "result-partial", partial)
                _save_missing(directory, "result-warnings", notices)
                marker.unlink()
                return None if result.name == "empty" else result
        except (OSError, HTTPException, Level2Error) as exc:
            status = getattr(exc, "status", None)
            if not retry and (status in (400, 401, 402, 403, 404, 422, 429)
                              or getattr(exc, "export_failed", False)):
                marker.unlink()
                raise
            hint = ("无法恢复这笔下载，请先核对历史扣量。未自动新建订单。" if status in (409, 410)
                    else "文件未收齐，可能已扣量。请保留缓存，在首次扣量后 30 分钟内用原条件重试。")
            error = Level2Error(hint, status, retry_after=getattr(exc, "retry_after", None))
            error.retry_file = marker
            raise error from None

    def _fetch(self, edge, body, directory, pending):
        direct = self._delivery == "v3" and not pending
        if not direct:
            from cryptography.hazmat.primitives import ciphers

        timings = self._metrics.timings
        timings["source"] = "resume" if pending else "network"
        connection = self._take_idle(edge) if not pending and self._keep_alive else None
        if not pending:
            timings["query_connection_reused"] = connection is not None
        if connection is None:
            connection = self._connection(edge, 45 if pending else 1800)
        try:
            if direct:
                result = self._direct(connection, edge, body, directory, timings)
            else:
                result = self._transfer(connection, edge, body, directory, pending, timings, ciphers)
            if self._keep_alive and connection.sock is not None:
                old = self._swap_idle((os.getpid(), edge, perf_counter(), connection))
                connection = None
                if old:
                    old[-1].close()
            return result
        finally:
            if connection is not None:
                connection.close()

    def _transfer(self, connection, edge, body, directory, pending, timings, ciphers):
        empty = directory / "empty"
        reused = False
        if pending is not None:
            with pending.open("rb") as wire:
                digest = sha256()
                for chunk in iter(lambda: wire.read(_CHUNK), b""):
                    digest.update(chunk)
            if digest.hexdigest() != pending.stem.split(".")[-1]:
                raise Level2Error("Corrupt pending result; cannot safely retry")
        else:
            start = perf_counter()
            with self._post(connection, edge, _QUERY, body) as response:
                headers = perf_counter()
                timings["query_s"] = headers - start
                missing, partial = _coverage_headers(response)
                notices = self._notice_header(response)
                if response.status == 204:
                    response.read()
                    empty.touch()
                    _invalidate(directory, keep=empty)
                    _save_missing(directory, "missing-days", missing)
                    _save_missing(directory, "result-partial", partial)
                    _save_missing(directory, "result-warnings", notices)
                    return None
                # Keep the previous paid result's coverage until a refresh commits.
                _save_missing(directory, "pending-days", missing)
                _save_missing(directory, "pending-partial", partial)
                _save_missing(directory, "pending-warnings", notices)
                pending = _receive(response, directory)
                timings["download_s"] = perf_counter() - headers
                if response.will_close:
                    connection.close()
                else:
                    reused = connection.sock is not None

        request_id, size, checksum = pending.stem.split(".")
        if not re.fullmatch(_REQUEST_ID, request_id) or pending.stat().st_size != int(size) + 28:
            raise Level2Error("Invalid pending result; cannot safely retry")
        confirmation = json.dumps({"request_id": request_id, "sha256": checksum}).encode()
        # Only a persisted confirmation may be replayed, never the query.
        start = perf_counter()
        connection.timeout = 45
        timings["reused_connection"] = reused
        try:
            try:
                if reused:
                    connection.sock.settimeout(45)
                with self._post(connection, edge, "/v1/confirm", confirmation) as response:
                    receipt = _read_receipt(response)
            except (RemoteDisconnected, BrokenPipeError):
                if not reused:
                    raise
                # A stale keep-alive may have closed after the response. Only
                # confirmation is idempotent for this already persisted receipt.
                connection.close()
                timings["confirm_reconnect"] = True
                with self._post(connection, edge, "/v1/confirm", confirmation) as response:
                    receipt = _read_receipt(response)
        except Level2Error as exc:
            if exc.status == 410:
                pending.unlink()
                (pending.parent / "pending-days").unlink(missing_ok=True)
                (pending.parent / "pending-partial").unlink(missing_ok=True)
                (pending.parent / "pending-warnings").unlink(missing_ok=True)
            raise
        finally:
            timings["confirm_s"] = perf_counter() - start
        if (not isinstance(receipt, dict) or type(receipt.get("bytes")) is not int
                or receipt["bytes"] != int(size) or not isinstance(receipt.get("key"), str)
                or not re.fullmatch(r"[0-9a-fA-F]{64}", receipt["key"])):
            raise Level2Error("Invalid confirmation receipt")
        start = perf_counter()
        result = _decrypt(pending, directory, int(size), bytes.fromhex(receipt["key"]), ciphers)
        timings["decrypt_s"] = perf_counter() - start
        # A recovered receipt describes the original delivery, not another charge.
        timings["confirmed_bytes"] = receipt["bytes"]
        timings["delivery_format"] = "parquet" if result.suffix == ".parquet" else "csv.gz"
        return result

    def query(self, symbol, start_date, end_date, channel="trades", *,
              fields=None, start_time=None, end_time=None, refresh=False):
        """Read a DataFrame. As with download(), refresh=True may consume traffic again."""
        started = perf_counter()
        # Fail before any billable request when the optional dependency is missing.
        import pandas as pd

        # Keep the query lock until pandas finishes opening and reading the file.
        with self._download(symbol, start_date, end_date, channel, fields, start_time, end_time, refresh) as path:
            reading = perf_counter()
            frame = self._frame(pd, path, fields)
            frame_s = perf_counter() - reading
        if self.last_timings.get("source") in ("network", "resume", "cache"):
            self._metrics.timings.update(frame_s=frame_s, total_s=perf_counter() - started)
        return frame

    @staticmethod
    def _frame(pd, path, fields):
        if path is None:
            return pd.DataFrame(columns=fields)
        if path.suffix == ".parquet":
            return _parquet_frame(pd, path)
        types = dict.fromkeys(_TEXT, "string")
        types.update(dict.fromkeys(_IDS, "UInt64"))
        frame = pd.read_csv(path, compression="gzip", dtype=types,
                            keep_default_na=False, na_values=[""])
        if "time" in frame:
            frame["time"] = frame["time"].str.zfill(9)
        return frame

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
