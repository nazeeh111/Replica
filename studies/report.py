"""Offline audit: rebuild selection, calibration, branch receipts, pairs and bounds."""

from __future__ import annotations

import argparse
import csv
import io
import json
from collections import Counter
from dataclasses import asdict
from pathlib import Path
from statistics import mean

from replica.streams import Rules, Stream
from replica.workflow import canonical, divergence, require, simulate

from .baselines import BASELINES
from .design import BUDGET, COST, POOL, SEEDS, learn
from .freeze import PRIMARY, draw, models_for, profile, thresholds
from .receipts import cost, ensemble, fingerprint, read_rows, replay
from .reference import LIMITS, SOURCE, VERSION
from .risk import bound, break_even, paired
from .workloads import calibration, frame, validate_split

RESULTS = Path("studies/results")
# Derived after collection by running the committed, pre-evaluation implementation
# at 882d150f608f0581e66ff74fb8ed4edc2fab8c52. New studies seal this before the draw.
ORIGINAL_PREDICTIONS = "51930d37c0cc5f93a01f6bf47348976b68d522b1210d9fc417be227db0de5c76"


def load(name, base=RESULTS):
    return json.loads((base / f"{name}.json").read_text())


def check_learning(study):
    seen = set()

    def observation(name):
        row = study["probes"][name]
        require(row["commands"] == POOL[name], "training script changed")
        seen.add(name)
        return {k: row[k] for k in ("replies", "state")}

    expected = set()
    for policy in ("guided", "random", "coverage"):
        for seed in SEEDS:
            label = f"{policy}-{seed}"
            expected.add(label)
            models, history = learn(policy, seed, observation)
            require(sum(step["cost"] for step in history) == BUDGET, "budget mismatch")
            require(
                study["runs"][label]
                == {"history": history, "survivors": [asdict(m) for m in models]},
                "selection or hypothesis mismatch",
            )
    require(expected == study["runs"].keys(), "unexpected policy")
    require(seen == study["probes"].keys(), "unaccounted experiment")
    require(len(seen) * COST == study["calls"]["training"], "unaccounted training calls")


def audit(base=RESULTS, *, live_twin=False):
    validate_split()
    study, frozen, sample, ledger = [
        load(f, base) for f in ("learning", "frozen", "draw", "ledger")
    ]
    require(ledger["service"] == study["source"], "different service")
    require(
        study["source"]["commit"] == SOURCE and study["source"]["service"] == f"valkey/{VERSION}",
        "wrong service version",
    )
    check_learning(study)
    cal = calibration()
    cal_rows = read_rows(base / "calibration.jsonl", cal)
    require(fingerprint(cal) == frozen["calibration"], "calibration changed")
    calibrated = thresholds(study, cal, cal_rows)
    require(calibrated == frozen["thresholds"], "thresholds changed")
    model = profile(study, calibrated)
    require(fingerprint(model) == frozen["profile"], "different profile")
    if base == RESULTS:
        require(
            model == json.loads(Path("replica/data/profile.json").read_text()),
            "shipping profile mismatch",
        )
    require(fingerprint(frozen) == sample["freeze"], "freeze mismatch")
    cases = frame()
    test = draw(cases, int(sample["seed"]))
    require(
        fingerprint(cases) == frozen["frame"] and fingerprint(test) == sample["sample"],
        "sample changed",
    )
    rows = read_rows(base / "test.jsonl", test)
    require(fingerprint(rows) == ledger["receipts"], "reference observations changed")
    ref = {k: replay(case, rows[k])["verdict"] for k, case in test.items()}
    reg = load("regression", base)
    reg_actual = replay(reg["program"], reg["receipt"])
    diagnose = load("diagnosis", base)
    old = simulate(diagnose["program"], lambda: Stream(Rules(**diagnose["before"])), snapshots=True)
    fixed = lambda: Stream(Rules(**model["rules"]))
    patched = simulate(diagnose["program"], fixed, snapshots=True)
    fresh = simulate(reg["program"], fixed)
    delta = divergence(old["worlds"][0], diagnose["reference"]["worlds"][0])
    require(old == diagnose["old"] and old["verdict"] == "pass", "false pass no longer reproduced")
    require(
        delta == diagnose["divergence"]
        and patched == diagnose["reference"]
        and patched["verdict"] == "fail",
        "repair did not reproduce the reference",
    )
    require(fresh == reg_actual and fresh["verdict"] == "pass", "new regression failed")
    require(
        replay(diagnose["program"], load("twin-diagnosis", base))["verdict"] == "pass",
        "independent twin witness changed",
    )
    costs = ledger["calls"]
    require(
        costs["test"] == sum(map(cost, rows.values()))
        and costs["calibration"] == sum(map(cost, cal_rows.values()))
        and costs["regression"] == cost(reg["receipt"])
        and costs["diagnosis"] == 20
        and costs["training"] == study["calls"]["training"]
        and costs["control"] == 6
        and costs.keys() == LIMITS.keys()
        and all(costs[k] <= n for k, n in LIMITS.items()),
        "call ledger mismatch",
    )
    twin = read_rows(base / "twin.jsonl", cases)
    predictions, cache, summaries = {}, {}, {}
    for label, run in study["runs"].items():
        models = models_for(run)
        limit = calibrated[label]["ceiling"]
        if (models, limit) not in cache:
            cache[models, limit] = {
                k: ensemble(case, models, limit)["verdict"] for k, case in cases.items()
            }
        predictions[label] = cache[models, limit]
    for label, factory in BASELINES.items():
        if label == "fakeredis":
            predictions[label] = {k: replay(case, twin[k])["verdict"] for k, case in cases.items()}
            if live_twin:
                for key, case in cases.items():
                    require(
                        simulate(case, factory) == replay(case, twin[key]), f"twin drift in {key}"
                    )
        else:
            predictions[label] = {
                k: simulate(case, factory)["verdict"] for k, case in cases.items()
            }
    for name, pred in predictions.items():
        pairs = paired(pred, ref)
        summaries[name] = {**pairs, "learning_calls": BUDGET if name in study["runs"] else 0}
    primary = predictions[PRIMARY]
    expected = ORIGINAL_PREDICTIONS if base == RESULTS else frozen["predictions"]
    require(fingerprint(primary) == expected, "offline predictions changed after freeze")
    for key, case in cases.items():
        require(
            simulate(case, fixed, ceiling=model["calibration"]["ceiling"])["verdict"]
            == primary[key],
            "released model differs from evaluated candidate",
        )
    risk = bound(primary, ref)
    policy_rows = {}
    for policy in ("guided", "random", "coverage"):
        results = [summaries[f"{policy}-{seed}"] for seed in SEEDS]
        policy_rows[policy] = {
            field: {
                "mean": mean(r[field] for r in results),
                "min": min(r[field] for r in results),
                "max": max(r[field] for r in results),
            }
            for field in ("passes", "adverse", "abstentions", "coverage", "yield")
        }
    report = {
        "schema": "replica.study/1",
        "profile": frozen["profile"],
        "primary": PRIMARY,
        "calls": costs,
        "total_calls": sum(costs.values()),
        "reference": dict(Counter(ref.values())),
        "methods": summaries,
        "across_seeds": policy_rows,
        "risk": risk,
        "break_even": {
            str(level): break_even(risk, sum(costs.values()), level) for level in (0.01, 0.02, 0.05)
        },
        "regression": {
            "before": old["verdict"],
            "reference": patched["verdict"],
            "after": patched["verdict"],
            "fresh": fresh["verdict"],
            "divergence": delta,
        },
    }
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(["case", "root", "reference", *sorted(predictions)])
    for key in sorted(cases):
        writer.writerow(
            [
                key,
                key.rsplit("-", 1)[0],
                ref.get(key, "not-sampled"),
                *(predictions[n][key] for n in sorted(predictions)),
            ]
        )
    return report, out.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--write", action="store_true", help="create new report files, refuse overwrites"
    )
    parser.add_argument("--live-twin", action="store_true", help="also execute pinned fakeredis")
    parser.add_argument("--data", type=Path, default=RESULTS)
    args = parser.parse_args()
    report, csv_text = audit(args.data, live_twin=args.live_twin)
    data = json.dumps(report, sort_keys=True, indent=2, allow_nan=False) + "\n"
    for name, contents in (("report.json", data), ("pairs.csv", csv_text)):
        path = args.data / name
        if args.write:
            with path.open("x") as f:
                f.write(contents)
        else:
            require(path.read_text() == contents, f"replay mismatch in {name}")
    print(
        canonical(
            {
                "replayed": True,
                "primary": report["methods"][PRIMARY],
                "risk": report["risk"],
                "break_even": report["break_even"],
            }
        )
    )


if __name__ == "__main__":
    main()
