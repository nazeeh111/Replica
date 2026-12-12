"""Pair one bounded synthetic program with a new disposable reference instance."""

from __future__ import annotations

import argparse
import subprocess
from collections import Counter

from replica import profile
from replica.cli import read
from replica.streams import Rules, Stream, Unsupported
from replica.workflow import canonical, divergence, prepare, require, simulate

from .reference import disposable

# Two identity checks, then two worlds with setup, 16 calls, three reads after
# each dispatched step, and three terminal observations. Separate from training.
LIMIT = 2 + 2 * (1 + 16 * 4 + 3)


class ComparisonBudget:
    def __init__(self):
        self.counts = Counter()

    def debit(self, phase):
        require(
            phase in ("control", "comparison") and self.counts.total() < LIMIT,
            "comparison call budget exhausted",
        )
        self.counts[phase] += 1


def compare(program):
    """A reference never takes the simulator's realized command sequence as input."""
    ledger = ComparisonBudget()
    result = {
        "schema": "replica.comparison/1",
        "limit": LIMIT,
        "calls": ledger.counts,
        "verdict": "unsupported",
    }
    try:
        proof = profile()
        length, losses = prepare(program)
        ceiling = proof["calibration"]["ceiling"]
        require(
            length <= ceiling and 2 + len(losses) * (4 * length + 4) <= LIMIT,
            "outside calibrated horizon or call limit",
        )
        model = Rules(**proof["rules"])
        offline = simulate(program, lambda: Stream(model), ceiling=ceiling, snapshots=True)
        result["offline"] = offline
        with disposable(ledger) as (ref, identity):
            result["reference_source"] = identity
            for key in ("service", "commit", "spec_sha256", "stream_source_sha256"):
                require(identity[key] == proof["source"][key], "reference identity changed")
            actual = simulate(
                program, lambda: ref.fresh("comparison"), ceiling=ceiling, snapshots=True
            )
        result["reference"] = actual
        results = []
        for a, b in zip(offline["worlds"], actual["worlds"], strict=True):
            require(a["loss"] == b["loss"], "different fault schedules")
            results.append(
                {
                    "loss": a["loss"],
                    "offline": a["verdict"],
                    "reference": b["verdict"],
                    "first_divergence": divergence(a, b),
                }
            )
        result["pairs"] = results
        result["false_pass"] = offline["verdict"] == "pass" and any(
            p["reference"] == "fail" for p in results
        )
        if any(p["first_divergence"] for p in results):
            result["reason"] = "simulated and observed behavior diverge"
        elif offline["verdict"] == actual["verdict"] != "unsupported":
            result["verdict"] = actual["verdict"]
        else:
            result["reason"] = "unresolved behavior changes the verdict"
    except Unsupported as exc:
        result["reason"] = str(exc)
    except (
        OSError,
        RuntimeError,
        subprocess.SubprocessError,
        ValueError,
        TypeError,
        EOFError,
        KeyError,
        IndexError,
        OverflowError,
    ):
        result["reason"] = (
            "invalid program or reference unavailable, build the pinned disposable service"
        )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow", help="synthetic workflow JSON file or - for stdin")
    args = parser.parse_args()
    try:
        result = compare(read(args.workflow))
    except (ValueError, RecursionError, OSError):
        result = {
            "schema": "replica.comparison/1",
            "verdict": "unsupported",
            "reason": "invalid input",
            "calls": {},
        }
    print(canonical(result))
    return {"pass": 0, "fail": 1, "unsupported": 2}[result["verdict"]]


if __name__ == "__main__":
    raise SystemExit(main())
