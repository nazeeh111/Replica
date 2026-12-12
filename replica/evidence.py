"""Pinned, expiring service observations. Historical demonstrations are explicitly separate."""

from __future__ import annotations

import json
from copy import deepcopy
from datetime import UTC, date, datetime
from hashlib import sha256
from importlib.resources import files

from .streams import Rules, Stream, Unsupported
from .workflow import SCHEMA, canonical, require, simulate

SERVICE = "valkey/8.1.13"
SOURCE = "24276984103ce0a72b004a71d921a53553adbc9d"
PINS = {
    "bench": "99e903dd1a533d9cab81fe943ed1ad6871ec214c12302982c53c2e6b131d3ffe",
    "profile": "2b84739d9f3c0aa59fa08902b4f9c5a2d9d1e24f95998884b1fd2460d826c225",
    "witness": "2045c88d9a463c30e2deb59e753b67ba200a631a762ee70acdf0fd1b421d3ff0",
}


def load_data(name):
    raw = files("replica").joinpath("data").joinpath(name + ".json").read_bytes()
    require(sha256(raw).hexdigest() == PINS[name], f"{name} evidence digest mismatch")
    return json.loads(raw)


def today():
    return datetime.now(UTC).date()


def validity(profile, target, control=None):
    src = profile["source"]
    require(
        target == src["service"] == SERVICE and src["commit"] == SOURCE,
        "no matching service version",
    )
    observed, expiry = date.fromisoformat(src["date"]), date.fromisoformat(profile["expires"])
    now = today()
    require(observed <= now < expiry, "service evidence expired or clock predates evidence")
    require(
        profile["schema"] == "replica.profile/1" and profile["calibration"]["ceiling"] > 0,
        "invalid profile or calibration",
    )
    if control is not None:
        require(
            isinstance(control, dict)
            and control.keys() == {"service", "commit", "date", "observations"},
            "invalid control receipt",
        )
        require(
            control["service"] == target and control["commit"] == SOURCE, "service identity drift"
        )
        require(observed <= date.fromisoformat(control["date"]) <= now, "stale control date")
        require(
            canonical(control["observations"]) == canonical(profile["observations"]),
            "control replies or effects changed",
        )
    return profile


def profile(target=SERVICE, control=None):
    return validity(load_data("profile"), target, control)


def unsupported(message):
    return {"schema": SCHEMA, "verdict": "unsupported", "reason": message, "worlds": []}


def check(program, *, target=SERVICE, control=None):
    """Run all reachable loss worlds in fresh state. Uncertainty always takes precedence."""
    try:
        proof = profile(target, control)
        # Returned trace commands and assertions must never alias the caller's input.
        program = deepcopy(program)
        ceiling = proof["calibration"]["ceiling"]
        result = simulate(program, lambda: Stream(Rules(**proof["rules"])), ceiling=ceiling)
        result["workflow"] = program.get("name", "workflow")
        result["workflow_sha256"] = sha256(canonical(program).encode()).hexdigest()
        result["evidence"] = {
            "target": target,
            "revision": SOURCE,
            "sha256": PINS["profile"],
            "observed": proof["source"]["date"],
            "expires": proof["expires"],
            "ceiling": ceiling,
            "rules": proof["rule_evidence"],
            "control_checked": control is not None,
        }
        return result
    except Unsupported as exc:
        return unsupported(str(exc))
    except (ValueError, TypeError, KeyError, OSError, RecursionError, OverflowError):
        return unsupported("malformed workflow or unavailable evidence")
