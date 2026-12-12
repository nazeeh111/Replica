import unittest
from contextlib import contextmanager
from unittest.mock import patch

from replica import example, profile
from replica.streams import Stream, Unsupported
from studies.baselines import SPEC
from studies.compare import LIMIT, ComparisonBudget, compare


class Comparison(unittest.TestCase):
    def test_earliest_persistent_effect_wins_over_field_order(self):
        from replica.workflow import divergence

        def trace(pending, entries):
            a = {"entries": [], "pending": pending, "cursor": "0-0"}
            b = {**a, "entries": entries}
            return {
                "events": [{"send": ["first"], "state": a}, {"send": ["second"], "state": b}],
                "state": b,
            }

        result = divergence(trace([], []), trace([["1-0", "worker", 1]], [["2-0", "later"]]))
        self.assertEqual(result["field"], "pending")
        self.assertEqual(result["step"], 1)

    def test_no_dispatch_outside_scope(self):
        with patch("studies.compare.disposable") as start:
            result = compare(
                {
                    "steps": [{"send": ["FLUSHALL"]}],
                    "expect": {"entries": [], "pending": [], "cursor": "0-0"},
                }
            )
            self.assertEqual(result["verdict"], "unsupported")
            self.assertFalse(result["calls"])
            start.assert_not_called()

    def test_identity_checked_before_any_workflow_command(self):
        class Other:
            def fresh(self, phase):
                raise AssertionError("must not dispatch on service drift")

        @contextmanager
        def changed(ledger):
            yield Other(), {"service": "unknown"}

        with patch("studies.compare.disposable", changed):
            result = compare(example("uncertain"))
            self.assertEqual(result["verdict"], "unsupported")
            self.assertEqual(result["reason"], "reference identity changed")

    def test_divergent_reference_is_not_promoted(self):
        class Coarse:
            def fresh(self, phase):
                return Stream(SPEC)

        @contextmanager
        def test_service(ledger):
            yield Coarse(), profile()["source"]

        with patch("studies.compare.disposable", test_service):
            result = compare(example("redelivery"))
            self.assertEqual(result["verdict"], "unsupported")
            self.assertTrue(result["false_pass"])
            self.assertEqual({p["loss"] for p in result["pairs"]}, {"before", "after"})
            self.assertTrue(
                all(p["first_divergence"]["field"] == "pending" for p in result["pairs"])
            )

    def test_budget_is_hard(self):
        ledger = ComparisonBudget()
        for _ in range(LIMIT):
            ledger.debit("comparison")
        with self.assertRaises(Unsupported):
            ledger.debit("comparison")
        self.assertEqual(ledger.counts.total(), LIMIT)
