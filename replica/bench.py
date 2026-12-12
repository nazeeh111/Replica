"""Small dependency-free replay of the primary decision on every sampled program."""

from hashlib import sha256

from .evidence import load_data
from .streams import Rules, Stream
from .workflow import canonical, require, simulate


def benchmark():
    proof, data = load_data("profile"), load_data("bench")
    require(sha256(canonical(proof).encode()).hexdigest() == data["profile"], "profile mismatch")
    programs = {case["name"]: case for case, _, _ in data["cases"]}
    require(sha256(canonical(programs).encode()).hexdigest() == data["sample"], "sample mismatch")
    matrix = {
        label: dict.fromkeys(("pass", "fail", "unsupported"), 0)
        for label in ("pass", "fail", "unsupported")
    }
    for case, actual, _ in data["cases"]:
        forecast = simulate(
            case, lambda: Stream(Rules(**proof["rules"])), ceiling=proof["calibration"]["ceiling"]
        )
        matrix[forecast["verdict"]][actual] += 1
    require(matrix == data["primary"]["paired"], "historical replay disagrees")
    return {
        "schema": "replica.benchmark/1",
        "historical": True,
        "scope": "frozen synthetic frame only",
        "primary": data["primary"],
        "paired_replay": matrix,
        "risk": data["risk"],
        "profile": data["profile"],
    }
