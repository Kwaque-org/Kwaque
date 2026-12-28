from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from tools import run_tlc

REPOSITORY = Path(__file__).resolve().parents[1]
MODULE = r"""---- MODULE Count ----
EXTENDS Integers, TLC
CONSTANTS Limit, Stops, Asserts, Omitted
VARIABLE x
Rules == {"stop",   \* a comment "with quotes"
          "bound"}
Init == x = 0
Step == /\ x < Limit /\ x' = x + 1
        /\ Assert(~Asserts \/ x < 1, "asserted")
Rest == ~Stops /\ x = Limit /\ UNCHANGED x
Spec == Init /\ [][Step \/ Rest]_x
FairSpec == Spec /\ WF_x(Step)
Low == x < 3
Lower == x < 2
Reached == <>(x = 3)
====
"""
RUN = r"""---- MODULE CountTrace ----
EXTENDS Count, CountRun
VARIABLE next
ASSUME TLCSet(1, 0)
Take == /\ next <= Len(Lines) /\ Lines[next].is = "step" /\ Step
        /\ ("x" \in DOMAIN Lines[next] => Lines[next].x = x') /\ next' = next + 1
        /\ IF next > TLCGet(1) THEN TLCSet(1, next) /\ PrintT(<<"taken", next>>) ELSE TRUE
TraceSpec == Init /\ next = 1 /\ [][Take]_<<x, next>>
NotTaken == next <= Len(Lines)
====
"""
STEPS = """---- MODULE CountRun ----
EXTENDS Sequences
Lines == <<
  [is |-> "step", x |-> 1],
  [is |-> "step", x |-> 2],
  [is |-> "step", x |-> 3]
>>
====
"""
TRACES = {
    "module": "CountTrace",
    "holder": "CountRun",
    "specification": "TraceSpec",
    "taken": "NotTaken",
    "constants": {"Limit": 5, "Stops": False, "Asserts": False, "Omitted": []},
    "altered": [
        {"name": "dropped", "why": "-", "trace": "run", "after": "x .-> 1",
         "at": "step", "change": "drop", "refused": "x .-> 3"},
        {"name": "repeated", "why": "-", "trace": "run", "at": "x .-> 2",
         "change": "repeat", "refused": "x .-> 2"},
        {"name": "swapped", "why": "-", "trace": "run", "at": "x .-> 1",
         "change": "swap", "refused": "x .-> 2"},
        {"name": "replaced", "why": "-", "trace": "run", "at": "x .-> 3",
         "change": ["3", "4"], "refused": "x .-> 4"},
        {"name": "untold", "why": "-", "trace": "run", "at": "x .-> 3",
         "change": [", x |-> 3", ""]},
    ],
}  # fmt: skip
DOCUMENT = {
    "module": "Count",
    "rules_in": "Count",
    "safety": "Spec",
    "liveness": "FairSpec",
    "invariants": ["Low", "Lower"],
    "properties": ["Reached"],
    "constants": {"Limit": 1, "Stops": False, "Asserts": False, "Omitted": []},
    "cases": [
        {"name": "holds", "why": "-"},
        {"name": "arrives", "why": "-", "temporal": True, "constants": {"Limit": 3}},
        {
            "name": "low",
            "why": "-",
            "violates": "Low",
            "constants": {"Limit": 5, "Omitted": ["stop"]},
        },
        {
            "name": "lower",
            "why": "-",
            "violates": "Lower",
            "constants": {"Limit": 5, "Omitted": ["bound"]},
        },
        {"name": "short", "why": "-", "violates": "Reached"},
        {
            "name": "seen",
            "why": "-",
            "tier": "nightly",
            "unreachable": "Lower",
            "constants": {"Limit": 5},
            "simulate": {"traces": 5, "depth": 10},
        },
    ],
}


def edited(**changes: object) -> dict:
    return {**json.loads(json.dumps(DOCUMENT)), **changes}


class ModelTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.model = self.root / "specs/count"
        self.model.mkdir(parents=True)
        (self.model / "Count.tla").write_text(MODULE)
        self.write(DOCUMENT)
        patch = mock.patch.dict(
            os.environ, {"BUILD_WORKSPACE_DIRECTORY": str(self.root)}
        )
        patch.start()
        self.addCleanup(patch.stop)

    def write_traces(self, **changes: object) -> None:
        (self.model / "CountTrace.tla").write_text(RUN)
        (self.model / "traces").mkdir(exist_ok=True)
        (self.model / "traces/run.tla").write_text(STEPS)
        self.write(edited(traces={**json.loads(json.dumps(TRACES)), **changes}))

    def write(self, document: dict) -> None:
        (self.model / "cases.json").write_text(json.dumps(document))

    def case(self, name: str) -> run_tlc.Case:
        cases = {case.name: case for case in run_tlc.load_model(self.model).cases}
        return cases[name]

    def run_main(self, *arguments: str) -> tuple[int, str]:
        output = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            code = run_tlc.main(list(arguments))
        return code, output.getvalue()


class CasesTest(ModelTest):
    def test_the_repository_models_are_complete(self) -> None:
        models = sorted((REPOSITORY / "specs").glob("*/cases.json"))
        self.assertTrue(models)
        for path in models:
            with self.subTest(model=path.parent.name):
                model = run_tlc.load_model(path.parent)
                self.assertEqual({case.tier for case in model.cases}, {*run_tlc.TIERS})

    def test_a_case_is_written_as_its_configuration(self) -> None:
        model = run_tlc.load_model(self.model)
        self.assertEqual(
            run_tlc.configuration(
                model, dataclasses.replace(self.case("low"), specification="Other")
            ).splitlines()[0],
            "SPECIFICATION Other",
        )
        self.assertEqual(
            run_tlc.configuration(model, self.case("low")),
            "SPECIFICATION Spec\n"
            "CONSTANTS\n"
            "    Limit = 5\n"
            "    Stops = FALSE\n"
            "    Asserts = FALSE\n"
            '    Omitted = {"stop"}\n'
            "INVARIANT Low\n",
        )
        fair = run_tlc.configuration(model, self.case("arrives"))
        self.assertIn("SPECIFICATION FairSpec\n", fair)
        self.assertIn("PROPERTY Reached\n", fair)
        self.assertNotIn("INVARIANT", fair)
        every = run_tlc.configuration(model, self.case("holds"))
        self.assertIn("INVARIANT Low\nINVARIANT Lower\n", every)

    def test_a_walk_has_its_own_specification(self) -> None:
        self.write(edited(walk="WalkSpec"))
        model = run_tlc.load_model(self.model)
        self.assertIn(
            "SPECIFICATION WalkSpec\n", run_tlc.configuration(model, self.case("seen"))
        )
        self.assertIn(
            "SPECIFICATION Spec\n", run_tlc.configuration(model, self.case("low"))
        )

    def test_what_no_case_breaks_is_refused(self) -> None:
        cases = DOCUMENT["cases"]
        without = lambda name: [c for c in cases if c["name"] != name]  # noqa: E731
        for document, message in (
            (edited(cases=without("short")), "no case breaks"),
            (edited(cases=without("low")), "no case breaks"),
            (edited(invariants=["Low", "Lower", "New"]), "no case breaks"),
            (edited(cases=[*cases, {**cases[0], "constants": {"Limits": 1}}]), "Limit"),
            (edited(cases=[*cases, cases[0]]), "named twice"),
            (edited(cases=[*cases, {**cases[0], "tiers": "x"}]), "unknown keys"),
            (edited(cases=[*cases, {**cases[0], "tier": "x"}]), "unknown tier"),
            (
                edited(cases=[*cases, {"name": "n", "why": "-", "violates": "Lo"}]),
                "not checked",
            ),
        ):
            with self.subTest(message=message):
                self.write(document)
                with self.assertRaisesRegex(run_tlc.ModelError, message):
                    run_tlc.load_model(self.model)

    def test_what_a_rule_breaks_is_checked_with_the_rule_kept(self) -> None:
        cases = {case.name: case for case in run_tlc.load_model(self.model).cases}
        kept = cases["twin-of-low"]
        # The two cases differ in the rule alone, so one run answers for both.
        self.assertNotIn("twin-of-lower", cases)
        self.assertEqual(kept.tier, "nightly")
        self.assertIsNone(kept.violates)
        self.assertEqual(kept.checks, ("Low", "Lower"))
        self.assertEqual(kept.constants["Omitted"], [])
        self.assertEqual(kept.constants["Limit"], 5)
        # A case that holds at the same constants already answers.
        document = edited()
        document["cases"][0]["constants"] = {"Limit": 5}
        self.write(document)
        names = [case.name for case in run_tlc.load_model(self.model).cases]
        self.assertFalse([name for name in names if name.startswith("twin-")])

    def test_every_declared_rule_is_left_out_by_a_breaking_case(self) -> None:
        document = edited()
        document["cases"][3]["constants"]["Omitted"] = ["stop"]
        self.write(document)
        with self.assertRaisesRegex(run_tlc.ModelError, r"leaves out: \['bound'\]"):
            run_tlc.load_model(self.model)
        # Left out only where nothing breaks, a rule is as good as unchecked.
        document["cases"][0]["constants"] = {"Omitted": ["bound"]}
        self.write(document)
        with self.assertRaisesRegex(run_tlc.ModelError, r"leaves out: \['bound'\]"):
            run_tlc.load_model(self.model)
        document["cases"][3]["constants"]["Omitted"] = ["bound", "unknown"]
        self.write(document)
        with self.assertRaisesRegex(run_tlc.ModelError, r"declared: \['unknown'\]"):
            run_tlc.load_model(self.model)


class JudgeTest(ModelTest):
    HELD = (
        "Model checking completed. No error has been found.\n"
        "9 states generated, 7 distinct states found, 0 states left on queue.\n"
    )

    def test_a_pass_is_proved_not_assumed(self) -> None:
        held = self.HELD
        for output, passes in (
            (held, True),
            ("", False),
            (held.replace("7 distinct", "0 distinct"), False),
            (held.replace(" 0 states left", " 4 states left"), False),
            (held.replace("No error", "Some error"), False),
            ("Warning: The EXCEPT was applied to non-existing fields\n" + held, False),
            ("Error: something\n" + held, False),
            ("Progress: 91 states checked.\n", False),
        ):
            with self.subTest(output=output):
                problem = run_tlc.judge(self.case("holds"), 0, output)
                self.assertEqual(problem is None, passes, problem)
        walk = dataclasses.replace(self.case("holds"), simulate={"traces": 1})
        for output, passes in (
            ("Progress: 91 states checked.\n", True),
            ("Progress: 0 states checked.\n", False),
            (held, False),
        ):
            with self.subTest(walk=output):
                problem = run_tlc.judge(walk, 0, output)
                self.assertEqual(problem is None, passes, problem)

    def test_only_the_named_answer_passes(self) -> None:
        low = "Error: Invariant Low is violated.\n"
        initial = "Error: Invariant Low is violated by the initial state:\n"
        temporal = "Error: Temporal properties were violated.\n"
        for name, code, output, passes in (
            ("holds", 0, self.HELD, True),
            ("holds", 12, low, False),
            ("low", 12, low, True),
            ("low", 12, initial, True),
            ("low", 12, low.replace("Low", "Lower"), False),
            ("low", 12, "", False),
            ("low", 0, low, False),
            ("low", 13, low, False),
            ("short", 13, temporal, True),
            ("short", 13, "Error: Action property Low is violated.", False),
            ("short", 12, temporal, False),
        ):
            with self.subTest(case=name, code=code, output=output):
                problem = run_tlc.judge(self.case(name), code, output)
                self.assertEqual(problem is None, passes, problem)

    def test_other_exit_codes_fail_every_case(self) -> None:
        everything = (
            "Error: Invariant Low is violated.\n"
            "Error: Temporal properties were violated.\n"
        )
        for code in (*run_tlc.FAILURES, 1, 137):
            for name in ("holds", "low", "short"):
                with self.subTest(code=code, case=name):
                    problem = run_tlc.judge(self.case(name), code, everything)
                    self.assertIn(str(code), problem)

    def test_a_failure_shows_its_seed_and_both_ends(self) -> None:
        output = "Running Random Simulation with seed 7\nParsing\nError: one\n"
        output += "".join(f"state {i}\n" for i in range(9))
        self.assertEqual(
            run_tlc.explanation(output, 2).splitlines(),
            [
                "Running Random Simulation with seed 7",
                "Error: one",
                "state 0",
                "... 6 lines, whole with --logs ...",
                "state 7",
                "state 8",
            ],
        )


class TraceTest(ModelTest):
    def setUp(self) -> None:
        super().setUp()
        self.write_traces()

    def test_a_copy_is_changed_at_the_step_it_names(self) -> None:
        for name, steps, refused in (
            ("trace-run", [1, 2, 3], None),
            ("dropped", [1, 3], 2),
            ("repeated", [1, 2, 2, 3], 3),
            ("swapped", [2, 1, 3], 1),
            ("replaced", [1, 2, 4], 3),
        ):
            with self.subTest(trace=name):
                trace = self.case(name).trace
                body = ",\n".join(f'  [is |-> "step", x |-> {x}]' for x in steps)
                head, foot = STEPS.split("<<\n")[0], "\n>>\n====\n"
                self.assertEqual(trace.text, f"{head}<<\n{body}{foot}")
                self.assertEqual(trace.refused, refused)
        self.assertEqual(self.case("untold").trace.steps[2], '  [is |-> "step"]')

    def test_a_copy_that_does_not_change_or_match_is_refused(self) -> None:
        good = TRACES["altered"][0]
        for change in (
            {"at": "x .-> 7"},
            {"after": "x .-> 3"},
            {"refused": "x .-> 1"},
            {"change": "burn"},
            {"change": ["9", "8"]},
            {"change": ["2", "2"]},
            {"trace": "walk"},
            {"tier": "change"},
        ):
            with self.subTest(change=change):
                self.write_traces(altered=[{**good, **change}])
                with self.assertRaises(run_tlc.ModelError):
                    run_tlc.load_model(self.model)
        self.write_traces()
        (self.model / "traces/run.tla").write_text(STEPS.replace("  [", "["))
        with self.assertRaises(run_tlc.ModelError):
            run_tlc.load_model(self.model)

    def test_only_given_traces_are_checked(self) -> None:
        given = self.root / "given"
        given.mkdir()
        with self.assertRaises(run_tlc.ModelError):
            run_tlc.load_model(self.model, given)
        (given / "night.tla").write_text(STEPS)
        cases = run_tlc.load_model(self.model, given).cases
        self.assertEqual([case.name for case in cases], ["trace-night"])

    def test_a_model_without_traces_has_none_to_check(self) -> None:
        self.write(DOCUMENT)
        given = self.root / "given"
        given.mkdir()
        (given / "night.tla").write_text(STEPS)
        self.assertEqual(run_tlc.load_model(self.model, given).cases, ())

    def test_every_state_of_a_run_keeps_the_invariants(self) -> None:
        self.write_traces(invariants=["Lower"])
        case = self.case("trace-run")
        self.assertEqual(case.checks, ("NotTaken", "Lower"))
        broken = '<<"taken", 1>>\nError: Invariant Lower is violated.\n'
        problem = run_tlc.judge(case, 12, broken)
        self.assertEqual(problem, "after step 1 of 3 the model breaks Lower")

    def test_the_step_refused_is_the_answer(self) -> None:
        stuck = "Error: Deadlock reached.\n"
        over = "Error: Invariant NotTaken is violated.\n"

        def taken(count: int) -> str:
            return "".join(f'<<"taken", {n + 1}>>\n' for n in range(count))

        for name, code, output, passes in (
            ("trace-run", 12, taken(3) + over, True),
            ("trace-run", 12, taken(2) + over, False),
            ("trace-run", 11, taken(2) + stuck, False),
            ("trace-run", 0, taken(3), False),
            ("trace-run", 75, taken(3), False),
            ("dropped", 11, taken(1) + stuck, True),
            ("dropped", 11, stuck, False),
            ("dropped", 11, taken(1), False),
            ("dropped", 12, taken(2) + over, False),
            ("dropped", 75, taken(1) + stuck, False),
        ):
            with self.subTest(trace=name, code=code, output=output):
                problem = run_tlc.judge(self.case(name), code, output)
                self.assertEqual(problem is None, passes, problem)
        problem = run_tlc.judge(self.case("trace-run"), 11, taken(1) + stuck)
        self.assertIn('refuses step 2 of 3: [is |-> "step", x |-> 2]', problem)


class CheckerTest(ModelTest):
    def test_only_the_pinned_checker_is_used(self) -> None:
        jar = self.root / "other.jar"
        jar.write_bytes(b"another checker")
        with self.assertRaisesRegex(run_tlc.ModelError, "not the pinned"):
            run_tlc.pinned_jar(jar, self.root)
        code, output = self.run_main("--jar", str(jar))
        self.assertEqual(code, 2)
        self.assertIn("not the pinned", output)

    def test_a_download_is_kept_only_when_it_is_the_pinned_one(self) -> None:
        cache = self.root / "cache"
        good = b"the checker"
        digest = hashlib.sha256(good).hexdigest()
        with (
            mock.patch.object(run_tlc, "JAR_SHA256", digest),
            mock.patch.object(run_tlc, "JAR_BYTES", len(good)),
            mock.patch.object(run_tlc.urllib.request, "urlopen") as fetch,
            mock.patch.object(run_tlc.time, "sleep"),
        ):
            for content, message in (
                (b"", "0 bytes"),
                (good[:-1], "10 bytes"),
                (good + b"more", "12 bytes"),
                (b"x" * len(good), "not the pinned"),
            ):
                fetch.side_effect = lambda *_, **__: io.BytesIO(content)  # noqa: B023
                with self.assertRaisesRegex(run_tlc.ModelError, message):
                    run_tlc.pinned_jar(None, cache)
                self.assertEqual(list(cache.iterdir()), [])
            fetch.reset_mock()
            fetch.side_effect = OSError("no answer")
            with self.assertRaises(OSError):
                run_tlc.pinned_jar(None, cache)
            self.assertEqual(fetch.call_count, 3)
            for first in (OSError("no answer"), io.BytesIO(good[:4])):
                fetch.side_effect = [first, io.BytesIO(good)]
                self.assertEqual(run_tlc.download("url", len(good)), good)
            fetch.side_effect = None
            fetch.return_value = io.BytesIO(good)
            kept = run_tlc.pinned_jar(None, cache)
            self.assertEqual(list(cache.iterdir()), [kept])
            fetch.reset_mock()
            self.assertEqual(run_tlc.pinned_jar(None, cache), kept)
            fetch.assert_not_called()
            kept.write_bytes(b"changed since")
            with self.assertRaisesRegex(run_tlc.ModelError, "not the pinned"):
                run_tlc.pinned_jar(None, cache)

    def test_an_unexpected_answer_fails_the_run(self) -> None:
        def answers(model, case, jar, options):
            code = {"holds": 0, "arrives": 0, "low": 12, "lower": 12, "short": 13}
            said = f"Error: Invariant {case.violates} is violated.\n"
            if case.temporal:
                said = "Error: Temporal properties were violated.\n"
            if case.violates is None:
                said = JudgeTest.HELD
            return code[case.name], said, 0.1

        with (
            mock.patch.object(run_tlc, "pinned_jar"),
            mock.patch.object(run_tlc, "run_case", side_effect=answers) as run,
        ):
            code, output = self.run_main("--logs", str(self.root / "logs"))
            self.assertEqual(code, 0, output)
            self.assertIn("5 of 5 cases as expected", output)
            self.assertEqual(run.call_count, 5)
            self.assertEqual(len(list((self.root / "logs").iterdir())), 5)
            run.side_effect = lambda *_: (11, "Error: Deadlock reached.\n", 0.1)
            code, output = self.run_main("--case", "holds")
            self.assertEqual(code, 1)
            self.assertIn("a deadlock", output)
            run.side_effect = run_tlc.subprocess.TimeoutExpired(
                "java", 5, output=b"Error: so far\n"
            )
            code, output = self.run_main("--case", "holds", "--timeout", "5")
            self.assertEqual(code, 1)
            self.assertIn("no answer in 5 s", output)
            self.assertIn("Error: so far", output)
            code, output = self.run_main("--case", "hold")
            self.assertEqual(code, 2)
            self.assertIn("no case named ['hold']", output)


@unittest.skipUnless(
    os.environ.get("KWAQUE_TEST_TLC"), "needs Java and the pinned checker"
)
class RealCheckerTest(ModelTest):
    def check(self, *names: str) -> tuple[int, str]:
        jar = run_tlc.pinned_jar(None, REPOSITORY / ".cache/tlc")
        cases = [argument for name in names for argument in ("--case", name)]
        return self.run_main("--jar", str(jar), "--workers", "1", *cases)

    def test_each_kind_of_case_passes(self) -> None:
        code, output = self.check(*(case["name"] for case in DOCUMENT["cases"]))
        self.assertEqual(code, 0, output)

    def test_a_run_is_allowed_and_its_altered_copies_refused(self) -> None:
        self.write_traces()
        names = ["trace-run", *(entry["name"] for entry in TRACES["altered"])]
        code, output = self.check(*names)
        self.assertEqual(code, 0, output)
        (entry,) = [e for e in TRACES["altered"] if e["name"] == "replaced"]
        entry = {k: v for k, v in entry.items() if k != "refused"}
        self.write_traces(altered=[entry])
        code, output = self.check("replaced")
        self.assertEqual(code, 1, output)
        self.assertIn("refuses step 3 of 3", output)

    def test_a_driver_that_is_stopped_ends_its_checkers(self) -> None:
        self.write_traces()
        # A checker that would never end.
        (self.model / "CountTrace.tla").write_text(
            RUN.replace("[][Take]", "[][x' = x + 1 /\\ UNCHANGED next]")
        )
        jar = run_tlc.pinned_jar(None, REPOSITORY / ".cache/tlc")
        driver = subprocess.Popen(
            [sys.executable, REPOSITORY / "tools/run_tlc.py", "--jar", jar]
            + ["--case", "trace-run"],
            env={**os.environ, "TMPDIR": str(self.root)},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.addCleanup(driver.kill)
        while not list(self.root.glob("kwaque-tlc-*/states")):
            self.assertIsNone(driver.poll())
            time.sleep(0.05)
        time.sleep(1)
        driver.terminate()
        self.assertEqual(driver.wait(timeout=20), 128 + signal.SIGTERM)
        self.assertEqual(list(self.root.glob("kwaque-tlc-*")), [])

    def test_each_kind_of_wrong_answer_fails(self) -> None:
        for name, constants, message in (
            ("low", {"Limit": 1}, "expected exit 12, TLC ended with 0"),
            ("holds", {"Limit": 5}, "expected exit 0, TLC ended with 12"),
            ("holds", {"Stops": True}, "ended with 11: a deadlock"),
            ("holds", {"Limit": 2, "Asserts": True}, "14: an Assert failed"),
            ("short", {"Limit": 3}, "expected exit 13, TLC ended with 0"),
        ):
            with self.subTest(case=name, constants=constants):
                document = edited()
                (entry,) = [c for c in document["cases"] if c["name"] == name]
                entry["constants"] = {**entry.get("constants", {}), **constants}
                self.write(document)
                code, output = self.check(name)
                self.assertEqual(code, 1, output)
                self.assertIn(message, output)

    def test_only_standard_modules_are_there(self) -> None:
        (self.model / "Count.tla").write_text(
            MODULE.replace("Integers, TLC", "Integers, TLC, SequencesExt")
        )
        code, output = self.check("holds")
        self.assertEqual(code, 1)
        self.assertIn("150: the specification does not parse", output)


if __name__ == "__main__":
    unittest.main()
