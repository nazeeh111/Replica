"""Design-based risk accounting for a frozen, finite workload frame."""

from __future__ import annotations

from fractions import Fraction
from math import ceil, comb, isclose

from .workloads import MIX

LABELS = ("pass", "fail", "unsupported")


def upper_bad_roots(population, sample, observed, alpha=Fraction(1, 60)):
    """Invert P_K[X <= observed] for SRS without replacement. No iid-case assumption."""
    if not 0 <= observed <= sample <= population or not 0 < alpha < 1:
        raise ValueError("invalid population, sample, failure count or alpha")
    denominator = comb(population, sample)
    for total in range(population - sample + observed, observed - 1, -1):
        tail = sum(
            comb(total, j) * comb(population - total, sample - j) for j in range(observed + 1)
        )
        if Fraction(tail, denominator) >= alpha:
            return total
    raise AssertionError("empty confidence set")


def paired(predictions, references):
    matrix = {a: {b: 0 for b in LABELS} for a in LABELS}
    for key, ref in references.items():
        matrix[predictions[key]][ref] += 1
    count = len(references)
    passes = sum(matrix["pass"].values())
    abstentions = sum(matrix["unsupported"].values())
    return {
        "n": count,
        "paired": matrix,
        "passes": passes,
        "yield": passes / count,
        "abstentions": abstentions,
        "coverage": 1 - abstentions / count,
        "adverse": passes - matrix["pass"]["pass"],
        "ambiguous_passes": matrix["pass"]["unsupported"],
        "false_passes": matrix["pass"]["fail"],
        "false_fails": matrix["fail"]["pass"],
    }


def stratum(predictions, references, group, alpha):
    keys = {k for k in predictions if k.startswith(group + "-")}
    sampled = keys & references.keys()
    roots = {k.rsplit("-", 1)[0] for k in keys}
    observed_roots = {k.rsplit("-", 1)[0] for k in sampled}
    for members, clusters in ((keys, roots), (sampled, observed_roots)):
        if not clusters or members != {f"{r}-{sib}" for r in clusters for sib in (0, 1)}:
            raise ValueError("partial or empty cluster sample")
    passes = {k for k in keys if predictions[k] == "pass"}
    bad = {k for k in passes & sampled if references[k] != "pass"}
    bad_roots = {k.rsplit("-", 1)[0] for k in bad}
    upper = upper_bad_roots(len(roots), len(observed_roots), len(bad_roots), alpha)
    # Observed sibling counts are exact. In each unseen bad cluster charge both
    # siblings, up to the number of actually unobserved offline passes.
    adverse = len(bad) + min(len(passes - sampled), 2 * (upper - len(bad_roots)))
    return {
        "roots": len(roots),
        "sampled_roots": len(observed_roots),
        "cases": len(keys),
        "bad_roots": len(bad_roots),
        "bad_roots_upper": upper,
        "passes": len(passes),
        "adverse": len(bad),
        "adverse_upper": adverse,
        "ambiguous": sum(references[k] == "unsupported" for k in bad),
        "unobserved_passes": len(passes - sampled),
        "yield": len(passes) / len(keys),
        "coverage": sum(predictions[k] != "unsupported" for k in keys) / len(keys),
        "risk_upper": adverse / len(passes) if passes else None,
    }


def bound(predictions, references, mix=MIX):
    if not references.keys() <= predictions.keys() or not predictions:
        raise ValueError("wrong frame")
    if not all(v in LABELS for v in [*references.values(), *predictions.values()]):
        raise ValueError("unknown outcome")
    if (
        set(mix) != {k.split("-")[0] for k in predictions}
        or any(not 0 <= w <= 1 for w in mix.values())
        or not isclose(sum(mix.values()), 1, abs_tol=1e-12)
    ):
        raise ValueError("supply the full incoming mix")
    alpha = Fraction(1, 20 * len(mix))
    rows = {g: stratum(predictions, references, g, alpha) for g in mix}
    y = sum(w * rows[g]["yield"] for g, w in mix.items())
    numerator = sum(w * rows[g]["adverse_upper"] / rows[g]["cases"] for g, w in mix.items())
    worst = max((v["risk_upper"] for v in rows.values() if v["passes"]), default=None)
    ok = all(v["coverage"] >= 0.60 and v["yield"] >= 0.25 for v in rows.values())
    return {
        "strata": rows,
        "incoming_mix": mix,
        "confidence": 0.95,
        "alpha_each": str(alpha),
        "weighted_yield": y,
        "weighted_coverage": sum(w * rows[g]["coverage"] for g, w in mix.items()),
        "upper": numerator / y if y else None,
        "worst_mix_upper": worst,
        "useful": ok,
    }


def break_even(risk, acquisition_calls, tolerated):
    if not 0 <= tolerated <= 1 or acquisition_calls <= 0:
        raise ValueError("invalid risk level or acquisition cost")
    if (
        not risk["useful"]
        or risk["upper"] is None
        or risk["worst_mix_upper"] is None
        or max(risk["upper"], risk["worst_mix_upper"]) > min(0.05, tolerated)
    ):
        return None
    # Charge every study call. Every passed reference run would use at least
    # setup and three reads. Ignore any further savings on the client path.
    return ceil(acquisition_calls / (4 * risk["weighted_yield"]))
