"""Generate the compact historical replay set for the distributable CLI."""

from hashlib import sha256
from pathlib import Path

from replica.workflow import canonical

from .freeze import draw
from .receipts import fingerprint, read_rows, replay
from .report import RESULTS, load
from .workloads import frame


def compact():
    report = load("report")
    sample = load("draw")
    programs = draw(frame(), int(sample["seed"]))
    observed = read_rows(RESULTS / "test.jsonl", programs)
    rows = []
    for name, program in programs.items():
        actual = replay(program, observed[name])
        rows.append([program, actual["verdict"], fingerprint(observed[name])])
    return {
        "cases": rows,
        "risk": report["risk"],
        "primary": report["methods"][report["primary"]],
        "across_seeds": report["across_seeds"],
        "calls": report["calls"],
        "benchmarks": {m: report["methods"][m] for m in ("spec", "handwritten", "fakeredis")},
        "sample": sample["sample"],
        "profile": report["profile"],
    }


if __name__ == "__main__":
    data = (canonical(compact()) + "\n").encode()
    with Path("replica/data/bench.json").open("xb") as f:
        f.write(data)
    print(sha256(data).hexdigest(), len(data))
