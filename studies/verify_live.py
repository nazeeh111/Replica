"""Recheck pinned synthetic evidence on a newly built reference. No external endpoint."""

from __future__ import annotations

import argparse
from pathlib import Path

from replica.evidence import SERVICE, load_data, validity
from replica.workflow import canonical, require, simulate

from .design import POOL, measure
from .freeze import draw
from .receipts import capture, read_rows
from .reference import Ledger, disposable
from .report import RESULTS, load
from .workloads import calibration, frame


def probe(ref, name):
    return {"commands": POOL[name], **measure(ref.fresh("training"), POOL[name])}


def verify(*, control_only=False):
    study = load("learning")
    proof = load_data("profile")
    ledger = Ledger()
    with disposable(ledger) as (ref, source):
        for key in ("service", "commit", "spec_sha256", "stream_source_sha256"):
            require(source[key] == study["source"][key], f"reference drift in {key}")
        names = proof["observations"] if control_only else study["probes"]
        measured = {name: probe(ref, name) for name in names}
        control = {k: source[k] for k in ("date", "service", "commit")}
        control["observations"] = {k: measured[k] for k in proof["observations"]}
        if control_only:
            return control
        require(canonical(measured) == canonical(study["probes"]), "training drift")
        witness = load("diagnosis")
        actual = simulate(witness["program"], lambda: ref.fresh("diagnosis"), snapshots=True)
        require(actual == witness["reference"], "diagnosis drift")
    for phase, programs in (
        ("calibration", calibration()),
        ("test", draw(frame(), int(load("draw")["seed"]))),
    ):
        rows = read_rows(RESULTS / f"{phase}.jsonl", programs)
        with disposable(ledger) as (ref, observed):
            require(observed == source, "reference identity changed during run")
            if phase == "test":
                reg = load("regression")
                require(
                    capture(reg["program"], lambda: ref.fresh("regression")) == reg["receipt"],
                    "fresh case drift",
                )
            for name, case in programs.items():
                row = capture(case, lambda: ref.fresh(phase))
                require(row == rows[name], f"receipt drift for {name}")
    require(dict(ledger.counts) == load("ledger")["calls"], "unexpected call count")
    return {"matched": True, "source": source, "calls": ledger.counts}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--control", type=Path, help="only recheck the 54 primary calls, write a receipt"
    )
    args = parser.parse_args()
    result = verify(control_only=bool(args.control))
    if args.control:
        with args.control.open("x") as f:
            f.write(canonical(result) + "\n")
        validity(load_data("profile"), SERVICE, result)
        print(canonical({"matched": True, "file": str(args.control)}))
    else:
        print(canonical(result))
