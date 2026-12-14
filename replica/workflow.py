"""A bounded branching client, independent terminal observations and a verdict oracle."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable

from .streams import CREATE, GROUPS, PENDING, RANGE, Unsupported, atom, pair, validate

SCHEMA = "replica.verdict/1"
MAX_BYTES = 65536


def canonical(value) -> str:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def parse(text: str | bytes):
    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise Unsupported("duplicate JSON field")
        return result

    def invalid(_):
        raise Unsupported("non-finite number")

    if len(text) > MAX_BYTES:
        raise Unsupported("input exceeds 64 KiB")
    return json.loads(text, object_pairs_hook=unique, parse_constant=invalid)


def require(condition, message):
    if not condition:
        raise Unsupported(message)


def _fields(obj, required, optional=()):
    require(
        isinstance(obj, dict)
        and set(required) <= obj.keys()
        and obj.keys() <= set(required) | set(optional),
        "invalid or unknown workflow fields",
    )


def _state(value):
    _fields(value, ("entries", "pending", "cursor"))
    pair(value["cursor"])
    for kind, n in (("entries", 2), ("pending", 3)):
        rows = value[kind]
        require(isinstance(rows, list) and len(rows) <= 32, "invalid effects")
        previous = (0, 0)
        for row in rows:
            require(isinstance(row, list) and len(row) == n and atom(row[1]), "invalid effect")
            current = pair(row[0])
            require(current > previous, "effect IDs must be unique and increasing")
            previous = current
            if kind == "pending":
                require(type(row[2]) is int and row[2] >= 1, "invalid delivery count")


def prepare(program: dict) -> tuple[int, tuple[str, ...]]:
    """Validate even unchosen arms. Size is the worst reachable path, without executing it."""
    require(len(canonical(program)) <= MAX_BYTES, "input exceeds 64 KiB")
    _fields(program, ("steps", "expect"), ("name", "forbid"))
    require(atom(program.get("name", "workflow")), "invalid workflow name")
    _state(program["expect"])
    forbidden = program.get("forbid", {})
    _fields(forbidden, (), ("jobs", "pending"))
    for key, vals in forbidden.items():
        require(isinstance(vals, list) and all(map(atom, vals)), "invalid forbidden effects")
        if key == "pending":
            for i in vals:
                pair(i)
    losses = []

    def visit(steps, depth):
        require(isinstance(steps, list) and depth <= 6, "invalid branch or depth")
        length = 0
        for step in steps:
            if isinstance(step, dict) and "advance_ms" in step:
                _fields(step, ("advance_ms",))
                ms = step["advance_ms"]
                require(type(ms) is int and 0 < ms <= 86400000, "invalid clock advance")
                length += 1
                continue
            _fields(step, ("send",), ("expect", "if_reply", "then", "else", "loss", "on_timeout"))
            cmd = step["send"]
            validate(resolve(cmd, 1000))
            if "loss" in step:
                _fields(step, ("send", "loss", "on_timeout"))
                require(step["loss"] in ("before", "after", "either"), "invalid loss")
                losses.append(step["loss"])
                length += visit(step["on_timeout"], depth + 1)
            elif any(k in step for k in ("then", "else", "if_reply")):
                _fields(step, ("send", "if_reply", "then", "else"))
                length += max(visit(step["then"], depth + 1), visit(step["else"], depth + 1))
            length += 1
        return length

    length = visit(program["steps"], 0)
    require(1 <= length <= 32 and len(losses) <= 1, "need 1–32 steps and at most one loss")
    choices = ("before", "after") if losses == ["either"] else tuple(losses or ["none"])
    return length, choices


def resolve(cmd, now):
    if isinstance(cmd, list) and cmd[:2] == ["XADD", "jobs"] and cmd[2:3] == ["$clock-*"]:
        return cmd[:2] + [f"{now}-*"] + cmd[3:]
    return cmd


def observe(read: Callable) -> dict:
    """Only read API-visible effects. Do not infer effects from the write responses."""
    entries = read(RANGE)
    pending = read(PENDING)
    cursor = read(GROUPS)
    require(isinstance(entries, list) and isinstance(pending, list), "unavailable effect read")
    require(len(entries) <= 32 and len(pending) <= 32, "incomplete effect read")
    require(
        all(
            isinstance(row, list)
            and len(row) == 2
            and isinstance(row[1], list)
            and len(row[1]) == 2
            and row[1][0] == "job"
            for row in entries
        ),
        "unrecognized entry fields",
    )
    require(
        all(
            isinstance(row, list) and len(row) == 4 and type(row[2]) is int and row[2] >= 0
            for row in pending
        ),
        "invalid pending data",
    )
    state = {
        "entries": [[i, fields[1]] for i, fields in entries],
        "pending": [[i, user, count] for i, user, _, count in pending],
        "cursor": cursor,
    }
    _state(state)
    return state


def effects(program, state):
    checks = []
    for key in ("entries", "pending", "cursor"):
        expected = program["expect"][key]
        checks.append(
            {
                "check": key,
                "expected": expected,
                "observed": state[key],
                "ok": state[key] == expected,
            }
        )
    for kind, values in sorted(program.get("forbid", {}).items()):
        seen = (
            [v for _, v in state["entries"]]
            if kind == "jobs"
            else [i for i, _, _ in state["pending"]]
        )
        found = sorted(set(values) & set(seen))
        checks.append(
            {"check": "forbidden_" + kind, "expected": [], "observed": found, "ok": not found}
        )
    return checks


def execute(program: dict, backend, loss: str, *, snapshots=False) -> dict:
    """Execute one client from an empty fixture. Only the transport knows the loss point."""
    require(backend.send(CREATE) == "OK", "fixture was not empty")
    events = []
    now = 1000

    def walk(steps):
        nonlocal now
        for step in steps:
            if "advance_ms" in step:
                now += step["advance_ms"]
                backend.now = now
                events.append({"clock_ms": now})
                continue
            cmd = resolve(step["send"], now)
            event = {"send": cmd}
            branch = []
            if "loss" in step:
                require(loss in ("before", "after"), "unresolved transport fault")
                if loss == "after":
                    # Hide the response at the transport boundary, after the service has processed it.
                    backend.send(cmd)
                if hasattr(backend, "disconnect"):
                    backend.disconnect()
                event.update(reply={"timeout": True}, route="on_timeout")
                branch = step["on_timeout"]
            else:
                reply = backend.send(cmd)
                event["reply"] = reply
                if "if_reply" in step:
                    route = "then" if canonical(reply) == canonical(step["if_reply"]) else "else"
                    event["route"] = route
                    branch = step[route]
                elif "expect" in step:
                    event["ok"] = canonical(reply) == canonical(step["expect"])
                    event["expected"] = step["expect"]
                elif isinstance(reply, dict) and "error" in reply:
                    event["ok"] = False
            if snapshots:
                event["state"] = observe(getattr(backend, "read", backend.send))
            events.append(event)
            walk(branch)

    walk(program["steps"])
    state = observe(getattr(backend, "read", backend.send))
    checks = effects(program, state)
    passed = all(e.get("ok", True) for e in events + checks)
    return {
        "loss": loss if any(e.get("route") == "on_timeout" for e in events) else "none",
        "verdict": "pass" if passed else "fail",
        "events": events,
        "state": state,
        "checks": checks,
    }


def reduce_worlds(worlds, *, reason="unresolved behavior changes the verdict"):
    outcomes = Counter(w["verdict"] for w in worlds)
    verdict = next(iter(outcomes)) if len(outcomes) == 1 else "unsupported"
    if not worlds or verdict not in ("pass", "fail"):
        verdict = "unsupported"
    result = {"schema": SCHEMA, "verdict": verdict, "outcomes": dict(outcomes), "worlds": worlds}
    if verdict == "unsupported":
        result["reason"] = reason
    return result


def simulate(program, factory, *, ceiling=32, snapshots=False):
    length, choices = prepare(program)
    require(length <= ceiling, "workflow exceeds calibrated horizon")
    worlds = []
    for loss in choices:
        world = execute(program, factory(), loss, snapshots=snapshots)
        if loss != "none" and world["loss"] == "none":
            # There is at most one fault. Until its request is reached, the
            # two schedules share the same deterministic execution prefix.
            require(not worlds, "execution changed before the scheduled timeout")
            return {**reduce_worlds([world]), "unreached_loss": list(choices)}
        worlds.append(world)
    return reduce_worlds(worlds)


def divergence(left, right):
    """Locate the first observable difference used by a decision or terminal check."""
    shared = list(zip(left["events"], right["events"]))
    first = None
    for index, (a, b) in enumerate(shared, start=1):
        for key in ("send", "route", "ok"):
            if a.get(key) != b.get(key):
                first = {"step": index, "kind": key, "offline": a, "reference": b}
                break
        if first:
            break
    if first is None and len(left["events"]) != len(right["events"]):
        first = {"step": len(shared) + 1, "kind": "length"}
    # Once the client takes a different branch, later prefixes cannot be aligned.
    if first and first["kind"] in ("route", "send", "length"):
        return first
    terminal = None
    for field in ("entries", "pending", "cursor"):
        if left["state"][field] == right["state"][field]:
            continue
        diff = {
            "kind": "effect",
            "field": field,
            "offline": left["state"][field],
            "reference": right["state"][field],
        }
        # When prefix observations exist, trace back through the final uninterrupted mismatch.
        for index in range(len(shared) - 1, -1, -1):
            a, b = shared[index]
            # A logical clock tick cannot modify the three observed effects.
            if "clock_ms" in a and "clock_ms" in b:
                continue
            if "state" not in a or "state" not in b or a["state"][field] == b["state"][field]:
                break
            diff.update(step=index + 1, send=a["send"])
        if terminal is None or diff.get("step", len(shared) + 1) < terminal.get(
            "step", len(shared) + 1
        ):
            terminal = diff
    if first and (not terminal or first["step"] <= terminal.get("step", len(shared) + 1)):
        return first
    return terminal
