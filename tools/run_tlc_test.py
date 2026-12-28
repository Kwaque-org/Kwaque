from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import io
import json
import os
import tempfile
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
