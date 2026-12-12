"""Small finite family of stream semantics. No I/O or reference implementation here."""

from __future__ import annotations

import itertools
import re
from dataclasses import dataclass, fields


class Unsupported(ValueError):
    """No reliable prediction is possible for this request."""


@dataclass(frozen=True)
class Rules:
    noack_skips: bool
    noack_advances: bool
    private_history: bool
    redelivery_counts: bool
    delete_keeps_pending: bool
    null_history: bool
    missing_counts: bool
    ack_deleted: bool
    remember_id: bool
    reject_duplicate: bool


def hypotheses():
    for flags in itertools.product((False, True), repeat=len(fields(Rules))):
        yield Rules(*flags)


# Canonical surface used by the independent workflow client.
CREATE = ["XGROUP", "CREATE", "jobs", "team", "0-0", "MKSTREAM"]
RANGE = ["XRANGE", "jobs", "-", "+"]
PENDING = ["XPENDING", "jobs", "team", "-", "+", "64"]
GROUPS = ["XINFO", "GROUPS", "jobs"]
READBACK = [RANGE, PENDING, GROUPS]
ID_ERROR = {"error": "ID_ORDER"}
BUSY = {"error": "BUSYGROUP"}
IDENT = re.compile(r"(?:0|[1-9][0-9]{0,14})-(?:0|[1-9][0-9]{0,14})")
ATOM = re.compile(r"[A-Za-z0-9._:-]{1,64}")


def pair(key: str) -> tuple[int, int]:
    if not IDENT.fullmatch(key):
        raise Unsupported("invalid or out-of-range stream ID")
    ms, seq = key.split("-")
    return int(ms), int(seq)


def atom(token):
    return isinstance(token, str) and ATOM.fullmatch(token) is not None


def validate(cmd: list[str], *, internal=False):
    if not isinstance(cmd, list) or not cmd or not all(isinstance(x, str) for x in cmd):
        raise Unsupported("expected a nonempty string command array")
    if cmd == RANGE or (internal and cmd in (PENDING, GROUPS, CREATE)):
        return
    match cmd:
        case ["XADD", "jobs", ident, "job", value] if atom(value):
            if re.fullmatch(r"[1-9][0-9]{0,14}-\*", ident) or IDENT.fullmatch(ident):
                if ident != "0-0":
                    return
        case ["XACK", "jobs", "team", ident] | ["XDEL", "jobs", ident]:
            pair(ident)
            return
        case ["XREADGROUP", "GROUP", "team", user, "COUNT", n, *tail] if atom(user):
            if tail[:1] == ["NOACK"]:
                tail = tail[1:]
            if (
                n in {"1", "2", "4", "8", "16", "32", "64"}
                and tail[:2] == ["STREAMS", "jobs"]
                and len(tail) == 3
                and tail[2] in (">", "0", "0-0")
            ):
                return
    raise Unsupported("command or argument outside the verified Streams subset")


@dataclass
class Delivery:
    owner: str
    count: int
    time: int


class Stream:
    """One logical stream. The cursor, ID allocator and clock belong to this instance."""

    def __init__(self, rules: Rules, clock_ms: int = 1000):
        self.rules = rules
        self.now = clock_ms
        self.created = False
        self.high = self.cursor = "0-0"
        self.entries: dict[str, str] = {}
        self.pending: dict[str, Delivery] = {}

    def send(self, cmd: list[str]):
        validate(cmd, internal=True)
        if cmd == CREATE:
            if self.created:
                return BUSY.copy()
            self.created = True
            return "OK"
        if cmd == RANGE:
            return [
                [i, ["job", v]] for i, v in sorted(self.entries.items(), key=lambda r: pair(r[0]))
            ]
        if cmd[0] == "XADD":
            return self._add(cmd[2], cmd[4])
        if cmd[0] == "XDEL":
            i = cmd[2]
            if i not in self.entries:
                return 0
            del self.entries[i]
            if not self.rules.delete_keeps_pending:
                self.pending.pop(i, None)
            if not self.rules.remember_id:
                self.high = max(self.entries, key=pair, default="0-0")
            return 1
        if not self.created:
            raise Unsupported("create the consumer group first")
        if cmd == GROUPS:
            # Project XINFO to the single contracted field, never compare lag heuristics.
            return self.cursor
        if cmd == PENDING:
            return [
                [i, p.owner, self.now - p.time, p.count]
                for i, p in sorted(self.pending.items(), key=lambda r: pair(r[0]))
            ]
        if cmd[0] == "XACK":
            i = cmd[3]
            if i not in self.entries and not self.rules.ack_deleted:
                return 0
            return int(self.pending.pop(i, None) is not None)
        if cmd[0] == "XREADGROUP":
            return self._read(cmd[3], int(cmd[5]), cmd[-1] == ">", cmd[6] == "NOACK")
        raise Unsupported("unhandled command")

    def _add(self, ident, value):
        high_ms, high_seq = pair(self.high)
        if ident.endswith("-*"):
            ms = int(ident[:-2])
            seq = high_seq + 1 if ms == high_ms else 0
            ident = f"{ms}-{seq}"
        if pair(ident) <= (high_ms, high_seq):
            if not self.rules.reject_duplicate and self.entries.get(ident) == value:
                return ident
            return ID_ERROR.copy()
        self.entries[ident] = value
        self.high = ident
        return ident

    def _read(self, user, count, new, noack):
        rules = self.rules
        rows = []
        if new:
            for i in sorted(self.entries, key=pair):
                if pair(i) <= pair(self.cursor):
                    continue
                if not noack or rules.noack_advances:
                    self.cursor = i
                if not noack or not rules.noack_skips:
                    self.pending[i] = Delivery(user, 1, self.now)
                rows.append([i, ["job", self.entries[i]]])
                if len(rows) == count:
                    break
            if not rows:
                return None
        else:
            for i in sorted(self.pending, key=pair):
                delivery = self.pending[i]
                if rules.private_history and delivery.owner != user:
                    continue
                live = i in self.entries
                if not live and not rules.null_history:
                    continue
                if rules.redelivery_counts if live else rules.missing_counts:
                    delivery.count += 1
                    delivery.time = self.now
                rows.append([i, ["job", self.entries[i]] if live else None])
                if len(rows) == count:
                    break
        return [["jobs", rows]]
