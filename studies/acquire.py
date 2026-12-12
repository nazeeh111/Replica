"""Collect only synthetic, normalized observations. Do not accept arbitrary traces."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

from replica.streams import Rules, Stream
from replica.workflow import divergence, simulate

from .design import POOL, SEEDS, add, delete, learn, measure, read
from .reference import Ledger, disposable

OUT = Path("work/study")


def save(name, data):
    OUT.mkdir(exist_ok=True, parents=True)
    path = OUT / f"{name}.json"
    with path.open("x") as f:
        json.dump(data, f, indent=2, sort_keys=True, allow_nan=False)
        f.write("\n")


def load(name):
    return json.loads((OUT / f"{name}.json").read_text())


def diagnosis():
    return {
        "name": "missing-payload",
        "steps": [{"send": cmd} for cmd in [add("parcel"), read(), delete(), read(mode="0")]],
        "expect": {"entries": [], "pending": [["1000-0", "a", 2]], "cursor": "1000-0"},
        "forbid": {"jobs": ["parcel"]},
    }


def coarse_rules(models):
    options = {m.redelivery_counts for m in models}
    if len(options) != 1:
        raise ValueError("ordinary history count is unidentified")
    increments = options.pop()
    return Rules(True, True, True, increments, True, True, increments, True, True, True)


def collect():
    if (OUT / "learning.json").exists():
        raise FileExistsError("use a clean study directory")
    ledger = Ledger()
    cache = {}
    study = {"probes": cache, "runs": {}, "calls": ledger.counts}
    with disposable(ledger) as (ref, source):
        study["source"] = source

        def query(name):
            if name not in cache:
                start = ledger.counts["training"]
                obs = measure(ref.fresh("training"), POOL[name])
                assert ledger.counts["training"] - start == 9
                cache[name] = {"commands": POOL[name], **obs}
            return {k: cache[name][k] for k in ("state", "replies")}

        # The coarse, deliberately fallible spec model uses the live redelivery count
        # learned from the first trace for *all* history. It is never a trust profile.
        coarse, _ = learn("guided", SEEDS[0], query, stop_before_repair=True)
        v0 = coarse_rules(coarse)
        case = diagnosis()
        old = simulate(case, lambda: Stream(v0), snapshots=True)
        actual = simulate(case, lambda: ref.fresh("diagnosis"), snapshots=True)
        error = divergence(old["worlds"][0], actual["worlds"][0])
        witness = {
            "program": case,
            "before": asdict(v0),
            "old": old,
            "reference": actual,
            "divergence": error,
        }
        save("diagnosis", witness)
        print("diagnostic", old["verdict"], actual["verdict"], error, flush=True)
        for policy in ("guided", "random", "coverage"):
            for seed in SEEDS:
                models, records = learn(policy, seed, query)
                study["runs"][f"{policy}-{seed}"] = {
                    "history": records,
                    "survivors": [asdict(m) for m in models],
                }
        save("learning", study)
        print("calls", dict(ledger.counts), "unique probes", len(cache))
        for name in ("guided-17", "random-17", "coverage-17"):
            run = study["runs"][name]
            print(name, [r["probe"] for r in run["history"]], len(run["survivors"]))


if __name__ == "__main__":
    collect()
