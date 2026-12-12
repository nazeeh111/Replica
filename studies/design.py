"""Discrete specialization of CausalOS query EIG and matched-budget controls.

Adapted from nazeeh111/CausalOS 16ca7d5d6436e40cda8f108d3bd69b627cfb2598,
causalos/design.py:153-189 (recommend). See CAUSALOS-LICENSE. A query is the
observable result of a five-step experiment. Exact partition masses replace
Gaussian quadrature. Under deterministic predictions EIG is the reply entropy.
"""

import math
import random
from collections import Counter
from functools import cache

from replica.streams import CREATE, RANGE, Stream, hypotheses
from replica.workflow import canonical, observe, require

COST = 9
BUDGET = 54
SEEDS = (17, 43, 109, 211, 307, 401, 503, 601, 701, 809)


def add(value="red", ident="1000-*"):
    return ["XADD", "jobs", ident, "job", value]


def read(user="a", mode=">", noack=False, count=1):
    return [
        "XREADGROUP",
        "GROUP",
        "team",
        user,
        "COUNT",
        str(count),
        *(["NOACK"] if noack else []),
        "STREAMS",
        "jobs",
        mode,
    ]


def ack(i="1000-0"):
    return ["XACK", "jobs", "team", i]


def delete(i="1000-0"):
    return ["XDEL", "jobs", i]


def pool():
    a, b, e = add(), add("blue"), add("red", "1000-0")
    r, s, h, j = read(), read("b"), read(mode="0"), read("b", "0")
    n, d, k, x = read(noack=True), delete(), ack(), RANGE
    return {
        "delivery": [a, r, h, h, x],
        "retention": [a, r, d, h, h],
        "cleanup": [a, r, d, k, k],
        "restart": [a, r, d, a, k],
        "owner": [a, r, j, h, k],
        "sequence": [a, b, delete("1000-1"), a, x],
        "partial": [a, r, b, j, s],
        "latest": [a, d, a, d, b],
        "receipt": [a, n, s, j, k],
        "skip": [a, n, x, h, x],
        "reserve": [e, e, n, h, x],
        "reroute": [e, r, e, j, h],
        "double": [e, e, r, k, x],
        "cursor": [a, b, n, s, j],
        "drain": [a, b, r, s, k],
        "ordinary": [a, r, h, k, x],
        "resend": [a, b, r, h, k],
        "snapshot": [a, x, b, x, r],
        "replace": [a, d, b, r, x],
        "empty": [r, h, k, d, x],
        "orphan": [a, r, k, d, h],
        "miss": [a, k, h, d, x],
        "handoff": [a, r, s, j, h],
        "pending": [a, r, r, h, k],
        "expire": [a, r, h, d, k],
        "later": [a, b, n, r, h],
        "twice": [a, r, k, k, x],
        "repeat": [a, r, d, d, x],
    }


POOL = pool()
SEED_TRACES = ("delivery", "retention")


def measure(backend, actions):
    require(len(actions) == 5, "wrong probe size")
    require(backend.send(CREATE) == "OK", "probe fixture failed")
    replies = [backend.send(cmd) for cmd in actions]
    return {"replies": replies, "state": observe(getattr(backend, "read", backend.send))}


@cache
def prediction(model, name):
    return canonical(measure(Stream(model), POOL[name]))


def narrow(models, name, observation):
    observed = canonical(observation)
    result = tuple(m for m in models if prediction(m, name) == observed)
    require(bool(result), "observation outside candidate family")
    return result


def coverage(name):
    def token(cmd):
        if cmd[0] == "XREADGROUP":
            return ("NOACK" if "NOACK" in cmd else "READ") + cmd[-1]
        if cmd[0] == "XADD":
            return "AUTO" if cmd[2].endswith("*") else "EXPLICIT"
        return cmd[0]

    ops = [token(cmd) for cmd in POOL[name]]
    return set(ops) | {f"{a}/{b}" for a, b in zip(ops, ops[1:])}


def recommend(actions, available):
    # CausalOS recommend(policy="query_eig"), with equal-score randomized tie order.
    ranked = []
    for a in actions:
        if a["cost"] > available + 1e-9:
            continue
        qi = a["expected_query_information_gain"]
        score = qi / a["cost"]
        ranked.append({**a, "score": float(score)})
    ranked.sort(key=lambda a: (-a["score"], a["cost"], a["id"]))
    return ranked[0]["name"] if ranked else None


def information(models, probe):
    counts = Counter(prediction(m, probe) for m in models)
    return -math.fsum((n / len(models)) * math.log(n / len(models)) for n in counts.values())


def learn(policy, seed, observe_probe, *, stop_before_repair=False):
    rng = random.Random(seed)
    models = tuple(hypotheses())
    records = []
    seen = set()
    while len(records) * COST < BUDGET:
        options = sorted(set(POOL) - {r["probe"] for r in records})
        rng.shuffle(options)
        if len(records) < len(SEED_TRACES):
            name = SEED_TRACES[len(records)]
        elif policy == "guided":
            choices = [
                {
                    "id": i,
                    "name": name,
                    "cost": COST,
                    "expected_query_information_gain": information(models, name),
                }
                for i, name in enumerate(options)
            ]
            name = recommend(choices, BUDGET - len(records) * COST)
        elif policy == "coverage":
            name = max(options, key=lambda candidate: len(coverage(candidate) - seen))
        elif policy == "random":
            name = options[0]
        else:
            raise ValueError(policy)
        if name == "retention" and stop_before_repair:
            break
        before = len(models)
        gain = information(models, name)
        models = narrow(models, name, observe_probe(name))
        records.append(
            {
                "probe": name,
                "cost": COST,
                "before": before,
                "after": len(models),
                "gain_nats": round(gain, 8),
                "new_features": len(coverage(name) - seen),
            }
        )
        seen.update(coverage(name))
    return models, records
