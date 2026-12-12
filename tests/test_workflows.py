import copy
import json
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from replica import Unsupported, check, profile
from replica.repair import demonstration, repair, run_lab
from replica.streams import RANGE
from replica.workflow import divergence, observe, parse
from studies.design import ack
from studies.workloads import branch, program, send


def example(name):
    return json.loads(Path(f"examples/{name}.json").read_text())


class Workflows(unittest.TestCase):
    def test_examples(self):
        for name, verdict in [
            ("safe-retry", "pass"),
            ("blind-retry", "fail"),
            ("uncertain", "unsupported"),
            ("missing-payload", "fail"),
            ("redelivery", "pass"),
        ]:
            with self.subTest(name=name):
                self.assertEqual(check(example(name))["verdict"], verdict)

    def test_independent_branches(self):
        result = check(example("safe-retry"))
        before, after = result["worlds"]
        self.assertEqual(
            [before["events"][1]["route"], after["events"][1]["route"]], ["then", "else"]
        )
        self.assertEqual(before["events"][0]["reply"], {"timeout": True})
        self.assertEqual(before["state"], after["state"])
        self.assertEqual(len(after["state"]["entries"]), 1)
        self.assertEqual(len(before["events"]), len(after["events"]) + 1)
        self.assertEqual(divergence(before, after)["step"], 2)

    def test_forbidden_duplicate_and_bad_operator(self):
        case = example("blind-retry")
        result = check(case)
        self.assertEqual(result["verdict"], "fail")
        self.assertEqual(len(result["worlds"][0]["state"]["entries"]), 2)
        case = example("safe-retry")
        case["forbid"]["jobs"] = ["order"]
        result = check(case)
        self.assertEqual(result["verdict"], "fail")
        self.assertTrue(
            all(
                any(c["check"] == "forbidden_jobs" and not c["ok"] for c in w["checks"])
                for w in result["worlds"]
            )
        )
        case["steps"].append({"send": ["XCLAIM", "jobs"]})
        self.assertEqual(check(case)["verdict"], "unsupported")

    def test_strict_input(self):
        for bad in [None, {}, [], {"steps": [], "expect": None}, {"expect": {}, "steps": [None]}]:
            self.assertEqual(check(bad)["verdict"], "unsupported")
        with self.assertRaises(Unsupported):
            parse('{"steps":[],"steps":[]}')
        with self.assertRaises(Unsupported):
            parse('{"x":NaN}')
        for steps in [
            [send(["XADD", "jobs", "*", "job", "v"])],
            [send(["XADD", "jobs", "0-0", "job", "v"])],
            [send(["XREADGROUP", "GROUP", "team", "x", "BLOCK", "2", "STREAMS", "jobs", ">"])],
            [send(RANGE)] * 17,
            [send(RANGE, loss="either", on_timeout=[])] * 2,
            [{"advance_ms": True}],
            [send(RANGE, unknown=True)],
            [branch(RANGE, [], [], [send(["unknown"])])],
        ]:
            result = check(program(steps, [], [], "0-0"))
            self.assertEqual(result["verdict"], "unsupported", steps)

    def test_missing_evidence_abstains(self):
        case = example("safe-retry")
        self.assertEqual(check(case, target="valkey/9")["verdict"], "unsupported")
        with patch("replica.evidence.today", return_value=date(2027, 3, 12)):
            self.assertEqual(check(case)["verdict"], "unsupported")
            self.assertTrue(demonstration()["historical"])
        with patch("replica.evidence.today", return_value=date(2026, 12, 11)):
            self.assertEqual(check(case)["verdict"], "unsupported")
        with patch.dict("replica.evidence.PINS", profile="broken"):
            self.assertEqual(check(case)["verdict"], "unsupported")
        data = profile()
        control = {k: data["source"][k] for k in ("service", "commit", "date")}
        control["observations"] = data["observations"]
        self.assertEqual(check(case, control=control)["verdict"], "pass")
        control["observations"]["retention"]["state"]["pending"][0][-1] += 1
        self.assertEqual(check(case, control=control)["verdict"], "unsupported")

    def test_incomplete_observer_abstains(self):
        for invalid in (None, [], "unavailable", [["bad"]]):
            with self.assertRaises((Unsupported, TypeError)):
                observe(lambda cmd: invalid)

    def test_offline_repair(self):
        witness = run_lab()
        self.assertTrue(witness["false_pass"])
        self.assertEqual(witness["first_divergence"]["step"], 4)
        self.assertEqual(witness["first_divergence"]["field"], "pending")
        self.assertEqual(demonstration()["fresh_loss_points"], ["before", "after"])
        self.assertEqual(run_lab(patch=repair())["offline"]["verdict"], "fail")
        tampered = repair()
        tampered["change"]["missing_counts"] = True
        with self.assertRaises(Unsupported):
            run_lab(patch=tampered)

    def test_ambiguous_loss_can_be_definitely_bad(self):
        case = example("uncertain")
        self.assertEqual(check(case)["outcomes"], {"pass": 1, "fail": 1})
        case["expect"]["cursor"] = "777-0"
        self.assertEqual(check(case)["verdict"], "fail")

    def test_divergence_skips_unused_reply_differences(self):
        a = check(example("redelivery"))["worlds"][0]
        b = copy.deepcopy(a)
        b["events"][0]["reply"] = "different-but-unused"
        self.assertIsNone(divergence(a, b))
        b["events"][1]["ok"] = False
        self.assertEqual(divergence(a, b)["step"], 2)

    def test_command_response_type_is_part_of_contract(self):
        p = program([send(ack(), expect=False)], [], [], "0-0")
        self.assertEqual(check(p)["verdict"], "fail")
        p["steps"][0]["expect"] = 0
        self.assertEqual(check(p)["verdict"], "pass")
