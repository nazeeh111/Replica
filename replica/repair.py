"""A historical regression lab. Never used as the checker's decision path."""

from __future__ import annotations

from dataclasses import asdict, replace

from .evidence import PINS, load_data
from .streams import CREATE, Rules, Stream
from .workflow import canonical, divergence, observe, require, simulate


def _matches(rules, row):
    backend = Stream(rules)
    require(backend.send(CREATE) == "OK", "fixture failure")
    replies = [backend.send(command) for command in row["commands"]]
    return replies == row["replies"] and observe(backend.send) == row["state"]


def repair():
    """Fit only the missing-payload counter from a separate training observation."""
    profile = load_data("profile")
    initial = Rules(**load_data("witness")["diagnosis"]["before"])
    row = profile["observations"]["retention"]
    options = [replace(initial, missing_counts=b) for b in (False, True)]
    survivors = [rules for rules in options if _matches(rules, row)]
    require(
        len(survivors) == 1 and asdict(survivors[0]) == profile["rules"],
        "repair evidence insufficient or conflicting",
    )
    return {
        "schema": "replica.patch/1",
        "witness": PINS["witness"],
        "profile": PINS["profile"],
        "training_probe": "retention",
        "change": {"missing_counts": survivors[0].missing_counts},
    }


def run_lab(*, patch=None, fresh=False):
    """Compare the pre-fix or patched client with a retained independent reference run."""
    data = load_data("witness")
    rules = Rules(**data["diagnosis"]["before"])
    if patch is not None:
        require(canonical(patch) == canonical(repair()), "unknown or outdated repair")
        rules = replace(rules, **patch["change"])
    case = data["regression" if fresh else "diagnosis"]
    predicted = simulate(case["program"], lambda: Stream(rules), snapshots=not fresh)
    actual = case["reference"]
    delta = next(
        (
            d
            for a, b in zip(predicted["worlds"], actual["worlds"], strict=True)
            if (d := divergence(a, b))
        ),
        None,
    )
    return {
        "schema": "replica.lab/1",
        "historical": True,
        "patched": patch is not None,
        "workflow": case["program"]["name"],
        "offline": predicted,
        "reference": actual,
        "first_divergence": delta,
        "false_pass": predicted["verdict"] == "pass" and actual["verdict"] != "pass",
    }


def demonstration():
    patch = repair()
    before = run_lab()
    after = run_lab(patch=patch)
    fresh = run_lab(patch=patch, fresh=True)
    require(
        before["false_pass"] and before["first_divergence"]["step"] == 4,
        "could not reproduce false pass",
    )
    require(
        after["offline"] == after["reference"] and after["offline"]["verdict"] == "fail",
        "repair failed",
    )
    require(
        fresh["offline"] == fresh["reference"] and fresh["offline"]["verdict"] == "pass",
        "fresh regression failed",
    )
    return {
        "historical": True,
        "false_pass": True,
        "first_divergence": before["first_divergence"],
        "before": "pass",
        "reference": "fail",
        "repair": patch["change"],
        "after": "fail",
        "fresh": "pass",
        "fresh_reference": "pass",
        "fresh_loss_points": [w["loss"] for w in fresh["offline"]["worlds"]],
    }
