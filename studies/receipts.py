"""Small, replayable receipts for generated public fixtures only."""

import json
from hashlib import sha256

from replica.streams import PENDING, Stream
from replica.workflow import canonical, execute, prepare, reduce_worlds, require


def fingerprint(value):
    return sha256(canonical(value).encode()).hexdigest()


class Record:
    def __init__(self, backend, tape):
        self.backend = backend
        self.tape = tape

    def send(self, cmd):
        return self._call(cmd, "client")

    def read(self, cmd):
        return self._call(cmd, "observer")

    def _call(self, cmd, role):
        call = (
            self.backend.send
            if role == "client"
            else getattr(self.backend, "read", self.backend.send)
        )
        reply = call(cmd)
        if cmd == PENDING:
            # No idle-time claims. Discard this machine-dependent measurement before writing.
            reply = [[i, user, 0, count] for i, user, _, count in reply]
        self.tape.append([role, cmd, reply])
        return reply

    def disconnect(self):
        if hasattr(self.backend, "disconnect"):
            self.backend.disconnect()


class Replay:
    """Reference-only replay. A branch mismatch never makes a live request."""

    def __init__(self, tape):
        self.tape = iter(tape)

    def send(self, cmd):
        return self._read("client", cmd)

    def read(self, cmd):
        return self._read("observer", cmd)

    def _read(self, role, cmd):
        row = next(self.tape, None)
        require(row and row[:2] == [role, cmd], "receipt missing or client diverged")
        return row[2]

    def finish(self):
        require(next(self.tape, None) is None, "unused receipt suffix")


def capture(case, factory):
    records = {}
    for loss in prepare(case)[1]:
        records[loss] = []
        execute(case, Record(factory(), records[loss]), loss)
    return {"case": case["name"], "program": fingerprint(case), "records": records}


def replay(case, row):
    require(
        row["program"] == fingerprint(case) and row["case"] == case["name"],
        "case changed after observation",
    )
    require(set(row["records"]) == set(prepare(case)[1]), "missing or extra loss world")
    worlds = []
    for loss in prepare(case)[1]:
        backend = Replay(row["records"][loss])
        worlds.append(execute(case, backend, loss))
        backend.finish()
    return reduce_worlds(worlds)


def cost(row):
    return sum(map(len, row["records"].values()))


def collect_rows(path, programs, factory):
    with path.open("x") as out:
        for case in programs.values():
            row = capture(case, factory)
            out.write(canonical(row) + "\n")


def read_rows(path, programs):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    by_name = {row["case"]: row for row in rows}
    require(
        len(by_name) == len(rows) and by_name.keys() == programs.keys(),
        "missing or duplicate receipt",
    )
    return by_name


def ensemble(program, models, ceiling=32):
    length, losses = prepare(program)
    if not models or length > ceiling:
        return {"verdict": "unsupported", "reason": "horizon"}
    verdicts = set()
    for model in models:
        for loss in losses:
            verdicts.add(execute(program, Stream(model), loss)["verdict"])
            if len(verdicts) > 1:
                return {"verdict": "unsupported", "reason": "disagreement"}
    return {"verdict": verdicts.pop()}
