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
from studies.design import ack, add
from studies.workloads import branch, program, send


def example(name):
    return json.loads(Path(f"examples/{name}.json").read_text())


class Workflows(unittest.TestCase):
    def test_tick_cannot_hide_divergence(self):
        from replica.evidence import load_data
        from replica.streams import Rules, Stream
        from replica.workflow import simulate

        data = load_data("witness")["diagnosis"]
        case = data["program"]
        case["steps"].append({"advance_ms": 1})

        def run(rules):
            return simulate(case, lambda: Stream(Rules(**rules)), snapshots=True)["worlds"][0]

        diff = divergence(run(data["before"]), run(profile()["rules"]))
        self.assertEqual(diff["step"], 4)
        self.assertEqual(diff["send"][0], "XREADGROUP")

    def test_mutating_an_error_cannot_create_a_false_pass(self):
        case = program([send(add("a", "1-0")), send(add("a", "1-0"))], [["1-0", "a"]], [], "0-0")
        first = check(case)
        self.assertEqual(first["verdict"], "fail")
        first["worlds"][0]["events"][1]["reply"].clear()
        first["worlds"][0]["events"][0]["send"].clear()
        first["worlds"][0]["checks"][0]["expected"].clear()
        self.assertEqual(case["steps"][0]["send"], add("a", "1-0"))
        self.assertEqual(case["expect"]["entries"], [["1-0", "a"]])
        second = check(case)
        self.assertEqual(second["verdict"], "fail")
        self.assertEqual(second["worlds"][0]["events"][1]["reply"], {"error": "ID_ORDER"})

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

    def test_unreached_timeout_is_one_ordinary_path(self):
        from replica.evidence import load_data
        from replica.streams import Rules, Stream
        from replica.workflow import simulate

        built = []
        rules = Rules(**load_data("profile")["rules"])

        def fresh():
            built.append(Stream(rules))
            return built[-1]

        for loss in ("before", "after", "either"):
            for reached in (False, True):
                for passes in (True, False):
                    with self.subTest(loss=loss, reached=reached, passes=passes):
                        built.clear()
                        delayed = {"send": RANGE, "loss": loss, "on_timeout": [{"advance_ms": 5}]}
                        branch = {"send": RANGE, "if_reply": [], "then": [], "else": []}
                        branch["then" if reached else "else"].append(delayed)
                        request = {
                            "steps": [branch],
                            "expect": {
                                "entries": [],
                                "pending": [],
                                "cursor": "0-0" if passes else "2-0",
                            },
                        }
                        scheduled = ["before", "after"] if loss == "either" else [loss]
                        exercised = scheduled if reached else ["none"]
                        result = simulate(request, fresh, snapshots=True)
                        paths = result["worlds"]
                        expected = "pass" if passes else "fail"
                        self.assertEqual(result["verdict"], expected)
                        self.assertEqual(result["outcomes"], {expected: len(exercised)})
                        self.assertEqual([w["loss"] for w in paths], exercised)
                        self.assertEqual(len(built), len(paths))
                        self.assertEqual(
                            result.get("unreached_loss"), None if reached else scheduled
                        )
                        for world in paths:
                            timeouts = [
                                e for e in world["events"] if e.get("route") == "on_timeout"
                            ]
                            self.assertEqual(len(timeouts), int(reached))
                        # Caller-facing SDK must retain the same exercised worlds.
                        sdk = check(request)
                        self.assertEqual(sdk.get("unreached_loss"), result.get("unreached_loss"))
                        self.assertEqual(sdk["outcomes"], result["outcomes"])

    def test_no_loss_does_not_create_a_coverage_warning(self):
        result = check(
            {
                "steps": [{"send": RANGE}],
                "expect": {"entries": [], "pending": [], "cursor": "0-0"},
            }
        )
        self.assertEqual(result["outcomes"], {"pass": 1})
        self.assertEqual(result["worlds"][0]["loss"], "none")
        self.assertNotIn("unreached_loss", result)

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
                observe(lambda cmd, invalid=invalid: invalid)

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
