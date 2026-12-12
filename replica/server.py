"""Resettable, loopback-only RESP2. One database owns one stream, group and clock."""

from __future__ import annotations

import socket
import socketserver
import threading
from collections import Counter
from contextlib import contextmanager
from copy import deepcopy

from .evidence import SERVICE, profile, validity
from .streams import CREATE, GROUPS, PENDING, Rules, Stream, Unsupported, pair
from .wire import decode, encode
from .workflow import require


def _decimal(s, high):
    require(s.isascii() and s.isdigit() and len(s) < 16 and int(s) <= high, "out of range")
    return int(s)


class Replica:
    """A local simulator with 16 mutually isolated databases and no upstream."""

    def __init__(self, *, target=SERVICE, control=None):
        self._control = deepcopy(control)
        self._proof = profile(target, self._control)
        self._rules = Rules(**self._proof["rules"])
        self._lock = threading.Lock()
        self._dbs = {}

    @staticmethod
    def _valid_db(db):
        require(type(db) is int and 0 <= db < 16, "database must be 0–15")

    def _stream(self, db):
        self._valid_db(db)
        if db not in self._dbs:
            self._dbs[db] = Stream(self._rules)
        return self._dbs[db]

    def reset(self, db=0):
        self._valid_db(db)
        with self._lock:
            self._dbs.pop(db, None)

    def advance(self, ms, db=0):
        require(type(ms) is int and 0 <= ms <= 86400000, "advance 0–86400000 milliseconds")
        with self._lock:
            validity(self._proof, SERVICE, self._control)
            return self._advance(self._stream(db), ms)

    @staticmethod
    def _advance(state, delta):
        require(state.now + delta <= 999999999999999, "clock limit")
        state.now += delta
        return state.now

    def command(self, *args, db=0):
        """Dispatch one ASCII RESP command atomically. Unknown behavior raises Unsupported."""
        cmd = [str(a) if type(a) is int else a for a in args]
        require(cmd and all(isinstance(a, str) for a in cmd), "expected command tokens")
        cmd[0] = cmd[0].upper()
        with self._lock:
            validity(self._proof, SERVICE, self._control)
            state = self._stream(db)
            match cmd:
                case ["PING"]:
                    return "PONG"
                case ["CLIENT", "SETINFO", field, _] if field in ("LIB-NAME", "LIB-VER"):
                    return "OK"
                case ["TIME"]:
                    return [str(state.now // 1000), str((state.now % 1000) * 1000)]
                case ["REPLICA", "RESET"]:
                    self._dbs.pop(db, None)
                    return "OK"
                case ["REPLICA", "ADVANCE", delta]:
                    return self._advance(state, _decimal(delta, 86400000))
                case ["XGROUP", "CREATE", "jobs", "team", "0", "MKSTREAM"]:
                    cmd = CREATE.copy()
                case ["XADD", "jobs", ident, "job", _]:
                    require(len(state.entries) < 32, "local entry limit")
                    if ident == "*":
                        cmd[2] = f"{max(state.now, pair(state.high)[0])}-*"
                case ["XREADGROUP", "GROUP", "team", _, *tail]:
                    if tail and tail[0] in ("NOACK", "STREAMS"):
                        cmd[4:4] = ["COUNT", "64"]
                    require(len(state.pending) + len(state.entries) <= 64, "local pending limit")
                    if cmd[-1] == ">" and "NOACK" not in cmd[4:7]:
                        n = _decimal(cmd[5], 64) if len(cmd) > 5 else 0
                        new = sum(pair(i) > pair(state.cursor) for i in state.entries)
                        require(len(state.pending) + min(n, new) <= 32, "local pending limit")
                case ["XPENDING", "jobs", "team"]:
                    rows = state.send(PENDING)
                    if not rows:
                        return [0, None, None, None]
                    counts = Counter(user for _, user, _, _ in rows)
                    return [
                        len(rows),
                        rows[0][0],
                        rows[-1][0],
                        [[user, str(n)] for user, n in sorted(counts.items())],
                    ]
                case ["XPENDING", "jobs", "team", "-", "+", limit]:
                    return state.send(PENDING)[: _decimal(limit, 64)]
                case ["XINFO", "GROUPS", "jobs"]:
                    cursor = state.send(GROUPS)
                    return [
                        ["name", "team", "pending", len(state.pending), "last-delivered-id", cursor]
                    ]
            return state.send(cmd)

    def handle(self, connection):
        """Serve one actual RESP2 byte stream. Works over socketpair or TCP."""
        db = 0
        with connection, connection.makefile("rb") as reader:
            try:
                while True:
                    try:
                        cmd = decode(reader, request=True)
                    except (ValueError, UnicodeError):
                        connection.sendall(b"-UNSUPPORTED invalid RESP2 frame\r\n")
                        return
                    try:
                        if len(cmd) == 2 and cmd[0].upper() == "SELECT":
                            db = _decimal(cmd[1], 15)
                            result = "OK"
                        else:
                            result = self.command(*cmd, db=db)
                        connection.sendall(encode(result))
                    except (Unsupported, TypeError, ValueError):
                        connection.sendall(b"-UNSUPPORTED outside Replica profile\r\n")
            except (EOFError, OSError):
                return

    def connect(self):
        """Return the client end of a local socket pair. Caller owns and must close it."""
        client, server = socket.socketpair()
        threading.Thread(target=self.handle, args=(server,), daemon=True).start()
        return client

    @contextmanager
    def listen(self, port=0):
        """Serve stock clients on a loopback TCP port until the context exits."""
        simulator = self

        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                self.request.settimeout(30)
                simulator.handle(self.request)

        with socketserver.ThreadingTCPServer(("127.0.0.1", port), Handler) as server:
            server.daemon_threads = True
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                yield server.server_address
            finally:
                server.shutdown()
                thread.join()
