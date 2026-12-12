"""Run a real Valkey binary with either module IPC or a private Unix socket."""

from __future__ import annotations

import hashlib
import os
import socket
import subprocess
import tempfile
import time
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from replica import wire
from replica.streams import GROUPS
from replica.workflow import require

VERSION = "8.1.13"
SOURCE = "24276984103ce0a72b004a71d921a53553adbc9d"
LIMITS = {
    "control": 16,
    "training": 256,
    "diagnosis": 32,
    "calibration": 1600,
    "test": 14000,
    "regression": 160,
}
TREE = Path("work/ref/valkey")
BINARY = TREE / "src/valkey-server"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class Ledger:
    def __init__(self, previous=None):
        self.counts = Counter(previous or {})

    def debit(self, phase):
        if self.counts[phase] >= LIMITS[phase]:
            raise RuntimeError(f"{phase} service budget exhausted")
        self.counts[phase] += 1


class Connection:
    def __init__(self, address, ledger: Ledger):
        self.address, self.ledger = address, ledger
        self.sock = None

    def command(self, cmd, phase):
        if self.sock is None:
            self.sock = socket.socket(socket.AF_UNIX)
            self.sock.settimeout(4)
            self.sock.connect(self.address)
            self.reader = self.sock.makefile("rb")
        self.ledger.debit(phase)
        self.sock.sendall(wire.encode(cmd))
        return wire.decode(self.reader)

    def close(self):
        if self.sock is not None:
            self.reader.close()
            self.sock.close()
            self.sock = None


class Session:
    """A unique stream on a newly created instance. Readback has its own connection."""

    def __init__(self, key, writer, observer, phase):
        self.key = key
        self.writer = writer
        self.observer = observer
        self.phase = phase

    def send(self, cmd):
        return self._call(self.writer, cmd)

    def read(self, cmd):
        return self._call(self.observer, cmd)

    def disconnect(self):
        self.writer.close()

    def _call(self, connection, cmd):
        # Map only the key. A job value or consumer may itself be called "jobs".
        key_index = {"XGROUP": 2, "XREADGROUP": -2, "XINFO": 2}.get(cmd[0], 1)
        translated = cmd.copy()
        require(cmd[key_index] == "jobs", "unknown key")
        translated[key_index] = self.key
        reply = connection.command(translated, self.phase)
        if cmd == GROUPS:
            require(isinstance(reply, list) and len(reply) == 1, "group disappeared")
            info = dict(zip(reply[0][::2], reply[0][1::2], strict=True))
            require(info["name"] == "team", "wrong group")
            return info["last-delivered-id"]
        if cmd[0] == "XREADGROUP" and reply is not None:
            require(len(reply) == 1 and reply[0][0] == self.key, "unexpected stream")
            reply[0][0] = "jobs"
        return reply


class Instance:
    def __init__(self, socket_path, ledger):
        self.ledger = ledger
        self.writer = Connection(socket_path, ledger)
        self.observer = Connection(socket_path, ledger)
        self.serial = 0

    def fresh(self, phase):
        self.serial += 1
        return Session(f"fixture-{self.serial}", self.writer, self.observer, phase)

    def close(self):
        self.writer.close()
        self.observer.close()


def provenance():
    revision = subprocess.check_output(["git", "-C", TREE, "rev-parse", "HEAD"], text=True).strip()
    if revision != SOURCE:
        raise RuntimeError("wrong Valkey revision")
    subprocess.run(["git", "-C", TREE, "diff", "--quiet", "HEAD", "--", "src", "deps"], check=True)
    version = subprocess.check_output([BINARY, "--version"], text=True).strip()
    if f"v={VERSION} " not in version or "Valkey" not in version:
        raise RuntimeError("wrong Valkey binary")
    return {
        "service": f"valkey/{VERSION}",
        "commit": revision,
        "binary_sha256": digest(BINARY),
        "date": datetime.now(UTC).date().isoformat(),
        "transport": "RESP2 Unix socket",
        "spec_sha256": {
            f.name: digest(f)
            for f in sorted((TREE / "src/commands").glob("x*.json"))
            if f.stem
            in (
                "xack",
                "xadd",
                "xdel",
                "xgroup-create",
                "xinfo-groups",
                "xpending",
                "xrange",
                "xreadgroup",
            )
        },
        "stream_source_sha256": digest(TREE / "src/t_stream.c"),
    }


@contextmanager
def socket_instance(ledger):
    evidence = provenance()
    with tempfile.TemporaryDirectory(prefix="vk-", dir="work", ignore_cleanup_errors=True) as tmp:
        address = os.path.relpath(Path(tmp) / "api.sock")
        with (Path(tmp) / "output").open("wb") as log:
            proc = subprocess.Popen(
                [
                    BINARY.resolve(),
                    "--port",
                    "0",
                    "--unixsocket",
                    "api.sock",
                    "--unixsocketperm",
                    "700",
                    "--appendonly",
                    "no",
                    "--save",
                    "",
                    "--daemonize",
                    "no",
                    "--loglevel",
                    "warning",
                ],
                cwd=tmp,
                stdout=log,
                stderr=log,
                env={"PATH": os.defpath},
            )
            instance = Instance(address, ledger)
            try:
                for _ in range(200):
                    if proc.poll() is not None:
                        raise RuntimeError((Path(tmp) / "output").read_text()[-800:])
                    if Path(address).is_socket():
                        break
                    time.sleep(0.025)
                else:
                    raise TimeoutError("disposable instance did not start")
                # Confirm the first reply and version before any writes.
                check = instance.writer.command(["INFO", "server"], "control")
                if f"valkey_version:{VERSION}\r\n" not in check:
                    raise RuntimeError("unexpected running service")
                if instance.observer.command(["DBSIZE"], "control") != 0:
                    raise RuntimeError("reference must start empty")
                yield instance, evidence
            finally:
                instance.close()
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()


class Pipe:
    def __init__(self, proc, ledger):
        self.proc = proc
        self.ledger = ledger

    def command(self, cmd, phase):
        if any(
            not token or not token.isascii() or not token.isprintable() or " " in token
            for token in cmd
        ):
            raise ValueError("only generated ASCII probes may reach the study adapter")
        self.ledger.debit(phase)
        self.proc.stdin.write((" ".join(cmd) + "\n").encode())
        self.proc.stdin.flush()
        return wire.decode(self.proc.stdout)

    def close(self):
        # Each module call already uses a distinct, short-lived command client.
        pass


@contextmanager
def pipe_instance(ledger):
    evidence = provenance()
    module = Path("work/ref/pipe.so").resolve()
    evidence.update(
        transport="ValkeyModule_Call RESP2 over pipes",
        adapter_sha256=digest(Path("studies/pipe.c")),
        module_sha256=digest(module),
    )
    with tempfile.TemporaryDirectory(
        prefix="study-", dir="work", ignore_cleanup_errors=True
    ) as tmp:
        log = Path(tmp) / "server.log"
        with subprocess.Popen(
            [
                BINARY.resolve(),
                "--port",
                "0",
                "--appendonly",
                "no",
                "--save",
                "",
                "--logfile",
                "server.log",
                "--loadmodule",
                module,
                "study-only",
            ],
            cwd=tmp,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            env={"PATH": os.defpath},
        ) as proc:
            ref = Instance("", ledger)
            ref.writer = Pipe(proc, ledger)
            ref.observer = Pipe(proc, ledger)
            try:
                info = ref.writer.command(["INFO", "server"], "control")
                require(f"valkey_version:{VERSION}\r\n" in info, "wrong live version")
                require(ref.observer.command(["DBSIZE"], "control") == 0, "database not empty")
                yield ref, evidence
            except (EOFError, BrokenPipeError) as exc:
                raise RuntimeError(
                    log.read_text()[-1200:] if log.exists() else "module did not start"
                ) from exc
            finally:
                proc.stdin.close()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def disposable(ledger):
    if os.environ.get("REPLICA_TRANSPORT", "pipe") == "unix":
        return socket_instance(ledger)
    return pipe_instance(ledger)
