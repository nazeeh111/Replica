"""Small dependency-free replay of the primary decision on every sampled program."""

from hashlib import sha256

from .evidence import load_data
from .streams import Rules, Stream
from .workflow import canonical, require, simulate

EXAMPLES = ("safe-retry", "blind-retry", "uncertain", "missing-payload", "redelivery")


def example(name):
    """Return a detached synthetic program, without handing its outcome to the checker."""
    require(name in EXAMPLES, "unknown example")
    if name in ("missing-payload", "redelivery"):
        key = "diagnosis" if name == "missing-payload" else "regression"
        return load_data("witness")[key]["program"]
    data = load_data("bench")
    if name == "blind-retry":
        return data[name]
    return data["retries"][name]["program"]


def benchmark():
    proof, data = load_data("profile"), load_data("bench")
    require(sha256(canonical(proof).encode()).hexdigest() == data["profile"], "profile mismatch")
    programs = {case["name"]: case for case, _, _ in data["cases"]}
    require(sha256(canonical(programs).encode()).hexdigest() == data["sample"], "sample mismatch")
    matrix = {
        label: dict.fromkeys(("pass", "fail", "unsupported"), 0)
        for label in ("pass", "fail", "unsupported")
    }
    predictions = {}
    for case, actual, _ in data["cases"]:
        forecast = simulate(
            case, lambda: Stream(Rules(**proof["rules"])), ceiling=proof["calibration"]["ceiling"]
        )
        matrix[forecast["verdict"]][actual] += 1
        predictions[case["name"]] = forecast["verdict"]
    require(
        sha256(canonical(predictions).encode()).hexdigest() == data["predictions"],
        "per-workflow prediction mismatch",
    )
    require(matrix == data["primary"]["paired"], "historical replay disagrees")
    return {
        "schema": "replica.benchmark/1",
        "historical": True,
        "scope": "frozen synthetic frame only",
        "primary": data["primary"],
        "paired_replay": matrix,
        "risk": data["risk"],
        "break_even": data["break_even"],
        "selectors": data["across_seeds"],
        "baselines": data["benchmarks"],
        "profile": data["profile"],
    }
