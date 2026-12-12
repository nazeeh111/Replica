"""Calibrate without access to test outcomes. Freeze the model, frame and draw."""

from __future__ import annotations

import random
import secrets
from dataclasses import asdict
from datetime import date, timedelta

from replica.streams import Rules, hypotheses
from replica.workflow import prepare, require

from .acquire import OUT, load, save
from .design import BUDGET, SEEDS, narrow
from .receipts import collect_rows, cost, ensemble, fingerprint, read_rows, replay
from .reference import Ledger, disposable
from .workloads import MIX, SIZES, calibration, frame, validate_split

PRIMARY = f"guided-{SEEDS[0]}"


def models_for(run):
    return tuple(Rules(**row) for row in run["survivors"])


def calibrate(cases, truth, models):
    rows = [
        (prepare(case)[0], ensemble(case, models)["verdict"], truth[name])
        for name, case in cases.items()
    ]
    curve = []
    for size in SIZES:
        included = [(p, t) for n, p, t in rows if n <= size and p != "unsupported"]
        passes = [t for p, t in included if p == "pass"]
        curve.append(
            {
                "ceiling": size,
                "decisive": len(included),
                "passes": len(passes),
                "adverse": sum(t != "pass" for t in passes),
            }
        )
    eligible = [x for x in curve if x["adverse"] == 0 and x["passes"] >= 8]
    pick = max(eligible, key=lambda x: (x["decisive"], -x["ceiling"])) if eligible else None
    return {"curve": curve, "ceiling": pick["ceiling"] if pick else 0, "cases": len(rows)}


def thresholds(study, cases, receipts):
    truth = {k: replay(v, receipts[k])["verdict"] for k, v in cases.items()}
    cached, selected = {}, {}
    for name, run in study["runs"].items():
        models = models_for(run)
        if models not in cached:
            cached[models] = calibrate(cases, truth, models)
        selected[name] = cached[models]
    return selected


def profile(study, calibrated):
    run = study["runs"][PRIMARY]
    budget = sum(x["cost"] for x in run["history"])
    require(budget == BUDGET and len(run["survivors"]) == 1, "no single deployable model")
    models = tuple(hypotheses())
    evidence, assigned = {}, {}
    for step in run["history"]:
        name = step["probe"]
        row = study["probes"][name]
        evidence[name] = row
        models = narrow(models, name, {k: row[k] for k in ("state", "replies")})
        for field in asdict(models[0]):
            if field not in assigned and len({getattr(m, field) for m in models}) == 1:
                assigned[field] = name
    assert [asdict(m) for m in models] == run["survivors"]
    observed = date.fromisoformat(study["source"]["date"])
    return {
        "schema": "replica.profile/1",
        "source": study["source"],
        "expires": (observed + timedelta(days=90)).isoformat(),
        "rule_evidence": assigned,
        "observations": evidence,
        "rules": asdict(models[0]),
        "calls": budget,
        "calibration": calibrated[PRIMARY],
        "method": PRIMARY,
        "history": run["history"],
    }


def draw(cases, seed):
    rng = random.Random(seed)
    chosen = set()
    for group in MIX:
        roots = sorted({k.rsplit("-", 1)[0] for k in cases if k.startswith(group + "-")})
        require(len(roots) == 64, "unexpected frame size")
        chosen.update(rng.sample(roots, 56))
    return {name: case for name, case in cases.items() if name.rsplit("-", 1)[0] in chosen}


def prediction_digest(cases, learned):
    from replica.streams import Stream
    from replica.workflow import simulate

    fixed = Rules(**learned["rules"])
    ceiling = learned["calibration"]["ceiling"]
    return fingerprint(
        {
            name: simulate(case, lambda: Stream(fixed), ceiling=ceiling)["verdict"]
            for name, case in cases.items()
        }
    )


def freeze():
    validate_split()
    study = load("learning")
    ledger = Ledger(study["calls"])
    cases = calibration()
    path = OUT / "calibration.jsonl"
    with disposable(ledger) as (ref, source):
        require(source == study["source"], "service evidence changed during calibration")
        collect_rows(path, cases, lambda: ref.fresh("calibration"))
    receipts = read_rows(path, cases)
    require(sum(map(cost, receipts.values())) == ledger.counts["calibration"], "ledger mismatch")
    calibrated = thresholds(study, cases, receipts)
    learned = profile(study, calibrated)
    require(learned["calibration"]["ceiling"] > 0, "no eligible primary candidate")
    save("profile", learned)
    cases = frame()
    manifest = {
        "predictions": prediction_digest(cases, learned),
        "frame": fingerprint(cases),
        "calibration": fingerprint(calibration()),
        "profile": fingerprint(learned),
        "thresholds": calibrated,
        "calls": ledger.counts,
    }
    save("frozen", manifest)
    seed = secrets.randbits(128)
    sample = draw(cases, seed)
    save(
        "draw", {"seed": str(seed), "sample": fingerprint(sample), "freeze": fingerprint(manifest)}
    )
    print("Frozen", manifest["profile"], learned["calibration"])
    print("Draw", len(sample), "programs", seed, "calls", dict(ledger.counts))


if __name__ == "__main__":
    freeze()
