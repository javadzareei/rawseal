"""Generic JSON Lines record envelope for rawseal archives.

Each line is one compact UTF-8 JSON object terminated by ``\\n`` with ``seq`` and ``t``
first so scanners can extract ordering metadata without parsing the full payload::

    {"seq":1,"t":1768435200000,"stream":"telemetry","key":"sensor-a","payload":{"temp_c":21.4}}

Optional event metadata may be stored under ``"meta"`` (for example transport headers,
source identifiers, or ``{"encoding": "base64"}`` for binary payloads).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class RawEvent:
    """One archived event in global receive order."""

    seq: int
    t: int
    stream: str
    key: str
    payload: Any
    meta: dict[str, Any] | None = None

    def payload_dict(self) -> dict[str, Any]:
        """Return ``payload`` as a dict, parsing it as JSON if stored as a string."""
        if isinstance(self.payload, dict):
            return self.payload
        if isinstance(self.payload, str):
            parsed = json.loads(self.payload)
            if isinstance(parsed, dict):
                return parsed
        raise TypeError("event payload is not a JSON object")


DEFAULT_MAX_RECORD_BYTES = 16 * 1024 * 1024


class RecordTooLong(ValueError):
    """A JSON Lines record exceeded the configured byte limit."""


class DamagedFile(ValueError):
    """An archive or state file failed an integrity check, such as a missing final newline."""


class DamagedRecord(ValueError):
    """A stored record line could not be decoded.

    Carries the ``source`` (usually the archive file path) and the 1-based
    ``line_number`` within that file so callers can point the user at the
    damaged line instead of showing a bare decode traceback.
    """

    def __init__(self, source: object, line_number: int, reason: str) -> None:
        self.source = source
        self.line_number = line_number
        super().__init__(f"{source} line {line_number}: {reason}")


def validate_record_limit(limit: int) -> None:
    """Require a strictly positive record byte limit."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ValueError("max_record_bytes must be a positive integer")


def check_record_size(size: int, limit: int, source: object) -> None:
    """Reject a record larger than the byte limit, excluding the newline."""
    if size > limit:
        raise RecordTooLong(f"{source}: record exceeds the {limit}-byte limit")


def split_record_chunk(
    rest: bytes | bytearray, chunk: bytes, limit: int, source: object,
) -> tuple[list[bytes], bytearray]:
    """Split one bounded read and reject complete or pending oversized records.

    ``rest`` is the pending tail returned by the previous call (or ``b""`` at the
    start); by construction it contains no ``b"\\n"``, because every complete line
    was already split off. The pending tail is kept as a ``bytearray`` that only
    grows by ``len(chunk)`` per call, so reading one very long line costs time
    linear in its length instead of copying it again for every chunk.
    """
    pending = rest if isinstance(rest, bytearray) else bytearray(rest)
    lines: list[bytes] = []
    start = 0
    while True:
        nl = chunk.find(b"\n", start)
        if nl == -1:
            break
        if start == 0:
            lines.append(bytes(pending) + chunk[:nl])
            pending.clear()
        else:
            lines.append(chunk[start:nl])
        start = nl + 1
    if start:
        pending = bytearray(chunk[start:])
    else:
        pending += chunk
    check_record_size(len(pending), limit, source)
    for line in lines:
        check_record_size(len(line), limit, source)
    return lines, pending


def encode(ev: RawEvent) -> bytes:
    """Serialize ``ev`` into a single newline-terminated UTF-8 JSON line."""
    obj: dict[str, Any] = {
        "seq": ev.seq,
        "t": ev.t,
        "stream": ev.stream,
        "key": ev.key,
        "payload": ev.payload,
    }
    if ev.meta is not None:
        obj["meta"] = ev.meta
    text = json.dumps(obj, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return (text + "\n").encode("utf-8")


def _strict_int(val: Any, name: str) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"event field {name!r} must be an integer, got {val!r}")
    return val


def _is_json_int_bytes(raw: bytes) -> bool:
    if not raw:
        return False
    idx = 0
    if raw[0] == ord("-"):
        idx = 1
        if idx >= len(raw):
            return False
    if raw[idx] == ord("0"):
        return idx + 1 == len(raw)
    if not (49 <= raw[idx] <= 57):
        return False
    return all(48 <= b <= 57 for b in raw[idx + 1 :])


def _parse_order_fields(line: bytes | str) -> tuple[int, int, dict[str, Any]]:
    data = json.loads(line)
    if not isinstance(data, dict):
        raise ValueError("event line must be a JSON object")
    seq = _strict_int(data.get("seq"), "seq")
    t = _strict_int(data.get("t"), "t")
    return seq, t, data


def parse_record_line(
    line: bytes | str, *, stream: str = "", key: str = "",
) -> tuple[int, int, dict[str, Any]]:
    """Parse a JSONL envelope, using the supplied defaults for omitted stream and key."""
    seq, t, data = _parse_order_fields(line)
    raw_stream = data.get("stream", stream)
    raw_key = data.get("key", key)
    if not isinstance(raw_stream, str):
        raise ValueError(f"event field 'stream' must be a string, got {raw_stream!r}")
    if not isinstance(raw_key, str):
        raise ValueError(f"event field 'key' must be a string, got {raw_key!r}")
    meta = data.get("meta")
    if meta is not None and not isinstance(meta, dict):
        raise ValueError("event field 'meta' must be a JSON object or null")
    return seq, t, data


def decode(line: bytes | str, stream: str = "", key: str = "") -> RawEvent:
    """Decode one JSONL line into a ``RawEvent``."""
    seq, t, data = parse_record_line(line, stream=stream, key=key)
    return RawEvent(
        seq=seq,
        t=t,
        stream=data.get("stream", stream),
        key=data.get("key", key),
        payload=data.get("payload"),
        meta=data.get("meta"),
    )


_SEQ_PREFIX = b'{"seq":'
_T_PREFIX = b',"t":'


def seq_t(line: bytes) -> tuple[int, int]:
    """Extract ``(seq, t)`` from an encoded line without a full JSON parse when possible."""
    if line.startswith(_SEQ_PREFIX):
        try:
            comma = line.index(b",", len(_SEQ_PREFIX))
            seq_bytes = line[len(_SEQ_PREFIX) : comma]
            if (
                _is_json_int_bytes(seq_bytes)
                and line[comma : comma + len(_T_PREFIX)] == _T_PREFIX
            ):
                t_start = comma + len(_T_PREFIX)
                t_end = t_start
                n = len(line)
                if t_end < n and line[t_end] == ord("-"):
                    t_end += 1
                while t_end < n and 48 <= line[t_end] <= 57:
                    t_end += 1
                t_bytes = line[t_start:t_end]
                if (
                    _is_json_int_bytes(t_bytes)
                    and t_end < n
                    and line[t_end] in (ord(","), ord("}"))
                ):
                    return int(seq_bytes), int(t_bytes)
        except ValueError:
            pass
    seq, t, _obj = _parse_order_fields(line)
    return seq, t


def control_payload(event: str, **fields: Any) -> dict[str, Any]:
    """Build a structured control payload ``{"event": event, ...}`` with stable key order."""
    body: dict[str, Any] = {"event": event}
    body.update(fields)
    return body
