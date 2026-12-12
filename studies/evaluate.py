"""Open the sealed sample only after the model, calibration and random draw are frozen."""

from __future__ import annotations

from replica.streams import RANGE, Rules, Stream
from replica.workflow import require, simulate

from .acquire import OUT, load, save
from .baselines import StrongTwin
from .design import add, delete, read
from .freeze import draw, prediction_digest
from .receipts import capture, collect_rows, cost, fingerprint, read_rows, replay
from .reference import Ledger, disposable
from .workloads import branch, frame, program, rows, send


def regression():
    """A new mixed live/deleted batch, a lost removal and an extra live redelivery."""
    original = [["4107-0", "amber"], ["4107-1", "jade"]]
    current = original[1:]
    history = read("worker", "0", count=2)
    remove = delete(original[0][0])
    steps = [send(add(job, "4107-*")) for _, job in original]
    steps += [send(read("worker", count=2)), send(history)]
    steps.append(
        send(
            remove,
            loss="either",
            on_timeout=[branch(RANGE, rows(original), [send(remove, expect=1)], [])],
        )
    )
    steps += [send(history, expect=[["jobs", [["4107-0", None], ["4107-1", ["job", "jade"]]]]])]
    result = program(
        steps,
        current,
        [["4107-0", "worker", 2], ["4107-1", "worker", 3]],
        "4107-1",
        absent=["amber"],
    )
    return {**result, "name": "mixed-redelivery"}


def evaluate():
    study = load("learning")
    frozen = load("frozen")
    sample = load("draw")
    profile = load("profile")
    require(fingerprint(frozen) == sample["freeze"], "freeze changed")
    require(frozen["frame"] == fingerprint(frame()), "frame changed")
    require(frozen["profile"] == fingerprint(profile), "model changed")
    require(frozen["predictions"] == prediction_digest(frame(), profile), "predictions changed")
    cases = draw(frame(), int(sample["seed"]))
    require(fingerprint(cases) == sample["sample"], "sample changed")
    ledger = Ledger(frozen["calls"])
    path = OUT / "test.jsonl"
    case = regression()
    require(case["steps"] not in [c["steps"] for c in frame().values()], "regression overlap")
    with disposable(ledger) as (ref, source):
        require(source == study["source"], "service changed after freeze")
        row = capture(case, lambda: ref.fresh("regression"))
        save("regression", {"program": case, "receipt": row})
        actual = replay(case, row)
        fixed = simulate(case, lambda: Stream(Rules(**profile["rules"])))
        print("fresh regression offline/reference", fixed["verdict"], actual["verdict"], flush=True)
        collect_rows(path, cases, lambda: ref.fresh("test"))
    receipts = read_rows(path, cases)
    require(sum(map(cost, receipts.values())) == ledger.counts["test"], "test ledger mismatch")
    save("ledger", {"calls": ledger.counts, "service": source, "receipts": fingerprint(receipts)})
    print("reference", len(receipts), "cases", dict(ledger.counts), flush=True)


def twin():
    cases = frame()
    # The twin has no training requirement. Capture all its offline decisions for replay.
    collect_rows(OUT / "twin.jsonl", cases, StrongTwin)
    case = load("diagnosis")["program"]
    row = capture(case, StrongTwin)
    save("twin-diagnosis", row)
    print("fakeredis", len(cases), "diagnosis", replay(case, row)["verdict"], flush=True)


if __name__ == "__main__":
    evaluate()
    twin()
