import csv
import json
import unittest
from dataclasses import replace
from fractions import Fraction
from math import comb
from pathlib import Path

from replica import Unsupported
from replica.streams import Stream
from studies.acquire import coarse_rules
from studies.baselines import SPEC
from studies.design import POOL, SEEDS, learn, measure
from studies.freeze import calibrate, prediction_digest
from studies.receipts import replay
from studies.report import ORIGINAL_PREDICTIONS, RESULTS, load
from studies.risk import bound, break_even, upper_bad_roots
from studies.workloads import calibration, frame, validate_split


class Risk(unittest.TestCase):
    def setUp(self):
        with (RESULTS / "pairs.csv").open() as f:
            rows = list(csv.DictReader(f))
        self.forecast = {r["case"]: r["guided-17"] for r in rows}
        self.actual = {r["case"]: r["reference"] for r in rows if r["reference"] != "not-sampled"}

    def test_exact_limits(self):
        self.assertEqual(upper_bad_roots(64, 56, 0), 1)
        self.assertEqual(upper_bad_roots(64, 56, 1), 3)
        self.assertEqual(upper_bad_roots(64, 0, 0), 64)
        self.assertEqual(upper_bad_roots(64, 64, 6), 6)
        for total in range(1, 15):
            for n in range(total + 1):
                for k in range(total + 1):
                    mistake = sum(
                        comb(k, b) * comb(total - k, n - b)
                        for b in range(n + 1)
                        if upper_bad_roots(total, n, b) < k
                    )
                    self.assertLessEqual(Fraction(mistake, comb(total, n)), Fraction(1, 60))

    def test_primary_risk_and_threshold(self):
        r = bound(self.forecast, self.actual)
        self.assertEqual(r["upper"], 0.03125)
        self.assertEqual(break_even(r, 7060, 0.05), 3530)
        self.assertIsNone(break_even(r, 7060, 0.02))
        self.assertIsNone(break_even(r, 7060, 0.01))
        self.assertIsNone(break_even({**r, "useful": False}, 7060, 0.05))

    def test_one_adverse_or_ambiguous_cluster_closes_gate(self):
        key = next(
            k for k in self.actual if k.startswith("cleanup-") and self.forecast[k] == "pass"
        )
        for label in ("fail", "unsupported"):
            risk = bound(self.forecast, {**self.actual, key: label})
            self.assertLess(risk["upper"], 0.05)
            self.assertEqual(risk["worst_mix_upper"], 5 / 64)
            self.assertIsNone(break_even(risk, 7060, 0.05))

    def test_no_pass_or_partial_cluster(self):
        r = bound(dict.fromkeys(self.forecast, "unsupported"), self.actual)
        self.assertIsNone(r["upper"])
        self.assertIsNone(break_even(r, 7060, 0.05))
        self.actual.pop(next(iter(self.actual)))
        with self.assertRaises(ValueError):
            bound(self.forecast, self.actual)


class Study(unittest.TestCase):
    def test_frozen(self):
        validate_split()
        proof = json.loads(Path("replica/data/profile.json").read_text())
        self.assertEqual(prediction_digest(frame(), proof), ORIGINAL_PREDICTIONS)
        self.assertEqual(len(load("learning")["runs"]), 30)

    def test_no_feasible_coverage(self):
        cal = calibration()
        result = calibrate(cal, dict.fromkeys(cal, "unsupported"), [SPEC])
        self.assertEqual(result["ceiling"], 0)

    def test_unseen_parameter_transfer(self):
        alternate = replace(SPEC, redelivery_counts=False)
        shapes, _ = learn(
            "guided",
            SEEDS[0],
            lambda name: measure(Stream(alternate), POOL[name]),
            stop_before_repair=True,
        )
        self.assertFalse(coarse_rules(shapes).missing_counts)

    def test_receipt_tampering(self):
        row = load("regression")
        row["receipt"]["records"]["before"].pop()
        with self.assertRaises(Unsupported):
            replay(row["program"], row["receipt"])
