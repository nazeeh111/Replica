"""Generate intent-based programs, never derive their contracts from simulator output."""

from __future__ import annotations

from collections import Counter
from itertools import product

from replica.streams import RANGE
from replica.workflow import canonical, prepare

from .design import ack, add, delete, read

MIX = {"publish": 0.35, "recover": 0.40, "cleanup": 0.25}
SIZES = (6, 9, 12, 16)


def send(cmd, **kwargs):
    return {"send": cmd, **kwargs}


def branch(cmd, value, yes, no):
    return send(cmd, if_reply=value, then=yes, **{"else": no})


def rows(entries):
    return [[i, ["job", v]] for i, v in entries]


def received(entries):
    return [["jobs", rows(entries)]]


def program(steps, entries, pending, cursor, *, absent=(), closed=()):
    return {
        "steps": steps,
        "expect": {"entries": entries, "pending": pending, "cursor": cursor},
        "forbid": {"jobs": ["alarm", *absent], "pending": list(closed)},
    }


def publish(bits, risky):
    """One submission. A lost receipt can conceal an allocated ID."""
    explicit, either, prior, trimmed, fast, tail = bits
    ops, entries = [], []
    if prior:
        ops += [send(add("prior", "900-0")), send(read("first", noack=True))]
        entries.append(["900-0", "prior"])
    if trimmed:
        ops += [send(add("discard")), send(delete())]
    ident = "1000-1" if trimmed else "1000-0"
    request = add("order", ident if explicit else "$clock-*")
    retry = send(request, expect=ident)
    recovery = [retry] if risky else [branch(RANGE, rows(entries), [retry], [])]
    ops += [send(request, loss="either" if either else "after", on_timeout=recovery)]
    target = [[ident, "order"]]
    ops += [send(read("worker", noack=fast), expect=received(target))]
    if not fast:
        ops += [send(ack(ident), expect=1)]
    entries += target
    if tail:
        ops += [{"advance_ms": 5}, send(add("receipt", "$clock-*"), expect="1005-0")]
        entries.append(["1005-0", "receipt"])
    return program(ops, entries, [], ident, absent=["discard"], closed=[ident])


def recover(bits, risky):
    """A worker loses a delivery response and tries history before asking for new work."""
    batch, either, verify, prior, fast, purge = bits
    ops, entries, pending = [], [], []
    if prior:
        ops += [send(add("prior", "900-0")), send(read("other"))]
        entries.append(["900-0", "prior"])
        pending.append(["900-0", "other", 1])
    target = [["1000-0", "task"]]
    if batch:
        target.append(["1000-1", "second"])
    for _, value in target:
        ops.append(send(add(value)))
    take = read("worker", count=2)
    history = read("worker", "0", count=2)
    peek = read("backup", "0", count=2) if risky else history
    retry = branch(peek, received(target), [], [send(take, expect=received(target))])
    ops += [send(take, loss="either" if either else "after", on_timeout=[retry])]
    if verify:
        ops.append(send(history, expect=received(target)))
    if purge:
        ops.append(send(delete()))
    for ident, value in target:
        ops.append(send(ack(ident), expect=1))
        if ident != "1000-0" or not purge:
            entries.append([ident, value])
    ops.extend([send(add("status", "2000-*")), send(read("log", noack=fast))])
    if not fast:
        ops.append(send(ack("2000-0"), expect=1))
    entries.append(["2000-0", "status"])
    return program(
        ops,
        entries,
        pending,
        "2000-0",
        absent=["task"] if purge else [],
        closed=[i for i, _ in target] + ["2000-0"],
    )


def cleanup(bits, risky):
    """A retention task must either leave the delivery for audit or close it explicitly."""
    repeat, either, peer, audit, suffix, second = bits
    ops = [send(add("archive")), send(read("owner"))]
    entries, pending = [], []
    cursor = "1000-0"
    if repeat:
        ops.append(send(read("owner", "0")))
    if second:
        ops += [send(add("next")), send(read("other"))]
        entries.append(["1000-1", "next"])
        pending.append(["1000-1", "other", 1])
        cursor = "1000-1"
    ops.append(send(delete(), loss="either" if either else "after", on_timeout=[send(delete())]))
    if peer:
        ops.append(send(read("backup", "0"), expect=[["jobs", []]]))
    history = read("owner", "0")
    removed = [["jobs", [["1000-0", None]]]]
    yes = []
    if audit:
        # One sibling counts empty reads as successful deliveries.
        if risky:
            yes = [send(history)]
        count = 1 + int(repeat) + (2 if risky else 0)
        pending.insert(0, ["1000-0", "owner", count])
    elif not risky:
        yes = [send(ack(), expect=1)]
    else:
        # This client checks that the payload is gone but omits XACK.
        yes = [send(delete(), expect=0)]
    ops.append(branch(history, removed, yes, [send(add("alarm"))]))
    if suffix:
        ident = "1000-2" if second else "1000-1"
        ops.append(send(add("audit"), expect=ident))
        entries.append([ident, "audit"])
    return program(
        ops, entries, pending, cursor, absent=["archive"], closed=[] if audit else ["1000-0"]
    )


def frame():
    result = {}
    for make in (publish, recover, cleanup):
        for bits in product((False, True), repeat=6):
            root = make.__name__ + "-" + "".join(str(int(b)) for b in bits)
            for sibling in (0, 1):
                case = make(bits, bool(sibling))
                case["name"] = f"{root}-{sibling}"
                result[case["name"]] = case
    return result


def calibration():
    """Batch acknowledgment workflows. No test root, retry policy or outcome is consulted."""
    result = {}
    for n, history, lost, miss in product(
        (1, 2, 3, 4, 5), (False, True), ("before", "either"), (False, True)
    ):
        items = [[f"6000-{i}", f"work{i}"] for i in range(n)]
        ops = [send(add(v, i)) for i, v in items]
        ops += [send(read("batch", count=8), expect=received(items))]
        if history:
            ops += [send(read("batch", "0", count=8), expect=received(items))]
        for i, _ in items[1:]:
            ops += [send(ack(i), expect=1)]
        first = ack(items[0][0])
        retry = [send(first, expect=1)] if miss else [send(first)]
        ops += [send(first, loss=lost, on_timeout=retry)]
        ops += [
            send(RANGE, expect=rows(items)),
            send(ack(items[0][0]), expect=0 if not miss else 1),
        ]
        case = program(ops, items, [], items[-1][0], closed=[i for i, _ in items])
        case["name"] = f"batch-{n}-{int(history)}-{lost}-{int(miss)}"
        result[case["name"]] = case
    return result


def validate_split():
    test, cal = frame(), calibration()
    scripts = [canonical(p["steps"]) for p in [*test.values(), *cal.values()]]
    assert len(scripts) == len(set(scripts)), "workflow overlap"
    assert len(test) == 3 * 64 * 2 and len(cal) == 40
    assert set(name.split("-")[0] for name in test) == set(MIX)
    assert max(prepare(p)[0] for p in test.values()) <= max(SIZES)
    return {
        name: dict(Counter(prepare(p)[0] for p in split.values()))
        for name, split in [("test", test), ("calibration", cal)]
    }


if __name__ == "__main__":
    print(validate_split())
