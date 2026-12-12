"""Bounded RESP2 framing, with no upstream or proxy mode."""

from __future__ import annotations

from .streams import BUSY, ID_ERROR, Unsupported

LIMIT = 8192


def encode(value, *, nested=False):
    if value is None:
        return b"*-1\r\n"
    if isinstance(value, list):
        return b"*%d\r\n" % len(value) + b"".join(encode(v, nested=True) for v in value)
    if type(value) is int:
        return b":%d\r\n" % value
    if value == ID_ERROR:
        return (
            b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"
        )
    if value == BUSY:
        return b"-BUSYGROUP Consumer Group name already exists\r\n"
    if not nested and value in ("OK", "PONG"):
        return b"+" + value.encode() + b"\r\n"
    buf = value.encode("utf8")
    return b"$%d\r\n" % len(buf) + buf + b"\r\n"


def error(message):
    if message.startswith("BUSYGROUP"):
        return BUSY.copy()
    if "ID specified in XADD is equal or smaller" in message:
        return ID_ERROR.copy()
    raise Unsupported("unrecognized service error")


def decode(reader, *, request=False, depth=0, budget=None):
    if budget is None:
        budget = [LIMIT if request else LIMIT * 16]
    if depth > (1 if request else 6):
        raise Unsupported("RESP depth")
    line = reader.readline(1024)
    if not line and depth == 0:
        raise EOFError
    budget[0] -= len(line)
    if budget[0] < 0 or not line.endswith(b"\r\n"):
        raise Unsupported("short or oversized frame")
    kind, payload = line[:1], line[1:-2]
    if request and kind != (b"*" if not depth else b"$"):
        raise Unsupported("RESP2 bulk string arrays only")
    if kind == b"+":
        return payload.decode()
    if kind == b"-":
        return error(payload.decode())
    size = int(payload)
    if kind == b":":
        return size
    if size == -1 and not request and kind in (b"*", b"$"):
        return None
    if size < 0 or size > budget[0]:
        raise Unsupported("invalid frame size")
    if kind == b"*":
        if size > (32 if request else 256):
            raise Unsupported("array too large")
        return [
            decode(reader, request=request, depth=depth + 1, budget=budget) for _ in range(size)
        ]
    if kind != b"$":
        raise Unsupported("unexpected frame")
    budget[0] -= size + 2
    data = reader.read(size + 2)
    if len(data) != size + 2 or not data.endswith(b"\r\n") or budget[0] < 0:
        raise Unsupported("short bulk string")
    return data[:-2].decode()
