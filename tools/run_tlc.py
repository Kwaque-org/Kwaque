"""Check the TLA+ models under specs/ with the pinned TLC.

Each model directory holds a cases.json: the constants of every case, and what
TLC must answer. A case that names a violation passes only when TLC reports that
one, and every invariant, property and rule of a model has a case that breaks
it, so a check that could not fail is itself an error. Each night the cases that
leave a rule out are run with the rule kept, where the same property must hold: so
the rule is what broke it.

A model may have traces: runs of the code written down as steps of the model. The
model must allow each one whole, and must refuse altered copies of them at the step
that the case names.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

JAR_URL = "https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar"
JAR_SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
JAR_BYTES = 2_274_532

SUCCESS = 0
SAFETY = 12
LIVENESS = 13
DEADLOCK = 11
# What TLC's other exit codes mean; none is ever an answer.
FAILURES = {
    1: "the command line was refused",
    10: "an ASSUME does not hold",
    11: "a deadlock: a state without a next step",
    14: "an Assert failed",
    75: "the specification could not be evaluated",
    76: "an invariant could not be evaluated",
    77: "a property could not be evaluated",
    150: "the specification does not parse",
    151: "the configuration does not parse",
    255: "the checker threw an exception",
}
TIERS = ("change", "nightly")
# The checkers at work, which end with the driver.
RUNNING: set[subprocess.Popen] = set()
# A trace has a step a line.
STEP = re.compile(r"^  \[.*$", re.MULTILINE)


class ModelError(Exception):
    """A model directory, a case or the checker is not what it must be."""


@dataclass(frozen=True)
class Trace:
    """A run of the code: a behaviour of the model takes all of its steps, or is
    stopped before the step numbered `refused`."""

    module: str  # what is checked,
    holder: str  # and the module it reads the steps from
    taken: str  # What the whole run violates, and nothing else.
    text: str
    refused: int | None = None

    @property
    def steps(self) -> list[str]:
        return STEP.findall(self.text)


@dataclass(frozen=True)
class Case:
    name: str
    why: str
    tier: str
    constants: dict
    checks: tuple[str, ...]
    violates: str | None
    temporal: bool
    simulate: dict = field(default_factory=dict)
    specification: str | None = None
    trace: Trace | None = None

    @property
    def expected(self) -> int:
        if self.trace and self.trace.refused is not None:
            return DEADLOCK
        if self.violates is None:
            return SUCCESS
        return LIVENESS if self.temporal else SAFETY


@dataclass(frozen=True)
class Model:
    directory: Path
    module: str
    safety: str
    liveness: str
    walk: str | None
    cases: tuple[Case, ...]


def workspace_root() -> Path:
    configured = os.environ.get("BUILD_WORKSPACE_DIRECTORY")
    return Path(configured).resolve() if configured else Path.cwd().resolve()


def tla_value(value: object) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, list):
        return "{" + ", ".join(tla_value(item) for item in value) + "}"
    raise ModelError(f"no TLA+ value for {value!r}")


def declared_rules(directory: Path, module: str) -> set[str]:
    """The rule names a module declares in its `Rules` set."""
    text = (directory / f"{module}.tla").read_text(encoding="utf-8")
    declared = re.search(r"^Rules == \{(.*?)\}", text, re.MULTILINE | re.DOTALL)
    if declared is None:
        raise ModelError(f"{module}: no set named Rules")
    lines = (line.split(r"\*")[0] for line in declared.group(1).splitlines())
    return set(re.findall(r'"([^"]+)"', "\n".join(lines)))


def kept_rules(cases: list[Case]) -> list[Case]:
    """For each case that leaves a rule out, the same one with every rule kept."""
    checks: dict[str, list[Case]] = {}
    for case in cases:
        if case.violates and case.constants.get("Omitted") and not case.simulate:
            key = json.dumps(
                [{**case.constants, "Omitted": []}, case.temporal, case.specification]
            )
            checks.setdefault(key, []).append(case)
    held = {
        json.dumps([case.constants, case.temporal, case.specification])
        for case in cases
        if case.violates is None and not case.simulate
    }
    return [
        Case(
            name=f"twin-of-{group[0].name}",
            why=f"Holds with the rule kept: {', '.join(c.name for c in group)}.",
            tier="nightly",
            constants={**group[0].constants, "Omitted": []},
            checks=tuple(dict.fromkeys(case.checks[0] for case in group)),
            violates=None,
            temporal=group[0].temporal,
            specification=group[0].specification,
        )
        for key, group in checks.items()
        if key not in held
    ]


def altered(name: str, text: str, entry: dict) -> tuple[str, int | None]:
    """The trace changed at the first step that `at` finds after `after`, and the
    number of the first later step that `refused` finds, or None."""
    lines = STEP.findall(text)

    def find(pattern: str, start: int) -> int:
        for index in range(start, len(lines)):
            if re.search(pattern, lines[index]):
                return index
        raise ModelError(f"{name}: no step has {pattern!r} from step {start + 1} on")

    begin = find(entry["after"], 0) + 1 if "after" in entry else 0
    at = find(entry["at"], begin)
    change, value = entry["change"], None
    if isinstance(change, list):
        change, value = "replace", change
    if change == "drop":
        del lines[at]
    elif change == "repeat":
        lines.insert(at, lines[at])
        at += 1
    elif change == "swap":
        lines[at], lines[at + 1] = lines[at + 1], lines[at]
    elif change == "replace":
        old, new = value
        if old not in lines[at] or old == new:
            raise ModelError(f"{name}: {lines[at]!r} does not change")
        lines[at] = lines[at].replace(old, new, 1)
    else:
        raise ModelError(f"{name}: unknown change {change!r}")
    first, last = STEP.search(text), text.rindex(STEP.findall(text)[-1])
    body = ",\n".join(line.removesuffix(",") for line in lines)
    whole = text[: first.start()] + body + text[text.index("\n", last) :]
    refused = entry.get("refused")
    return whole, None if refused is None else find(refused, at) + 1


def trace_cases(directory: Path, document: dict, given: Path | None) -> list[Case]:
    """The traces in the model's directory and their altered copies, or only
    those in the directory `given`."""

    def case(name: str, why: str, text: str, refused: int | None = None) -> Case:
        return Case(
            name=name,
            why=why,
            tier="change",
            constants=document["constants"],
            checks=(document["taken"], *document.get("invariants", ())),
            violates=document["taken"],
            temporal=False,
            specification=document["specification"],
            trace=Trace(
                document["module"], document["holder"], document["taken"], text, refused
            ),
        )

    texts = {
        path.stem: path.read_text(encoding="utf-8")
        for path in sorted((given or directory / "traces").glob("*.tla"))
    }
    if not texts or not all(STEP.search(text) for text in texts.values()):
        raise ModelError(
            f"no trace in {given or directory / 'traces'}, or an empty one"
        )
    cases = [
        case(f"trace-{name}", "A run of the code.", text)
        for name, text in texts.items()
    ]
    if given:
        return cases
    for entry in document["altered"]:
        name = entry["name"]
        if unknown := set(entry) - {
            "name", "why", "trace", "after", "at", "change", "refused",
        }:  # fmt: skip
            raise ModelError(f"{name}: unknown keys {sorted(unknown)}")
        if entry["trace"] not in texts:
            raise ModelError(f"{name}: no trace named {entry['trace']}")
        cases.append(
            case(name, entry["why"], *altered(name, texts[entry["trace"]], entry))
        )
    return cases


def load_model(directory: Path, traces: Path | None = None) -> Model:
    document = json.loads((directory / "cases.json").read_text(encoding="utf-8"))
    invariants = tuple(document["invariants"])
    properties = tuple(document["properties"])
    defaults = document["constants"]
    cases = []
    for entry in document["cases"]:
        name = entry["name"]
        unknown = set(entry) - {
            "name", "why", "tier", "constants", "violates", "unreachable",
            "temporal", "simulate", "specification",
        }  # fmt: skip
        if unknown:
            raise ModelError(f"{name}: unknown keys {sorted(unknown)}")
        constants = {**defaults, **entry.get("constants", {})}
        if set(constants) != set(defaults):
            raise ModelError(
                f"{name}: unknown constants {sorted(set(constants) - set(defaults))}"
            )
        tier = entry.get("tier", "change")
        if tier not in TIERS:
            raise ModelError(f"{name}: unknown tier {tier}")
        # A state claimed unreachable that must be reached is a violation too.
        violates = entry.get("violates") or entry.get("unreachable")
        temporal = entry.get("temporal", False) or violates in properties
        if violates is None:
            checks = properties if temporal else invariants
        elif violates in invariants or violates in properties or "unreachable" in entry:
            # Alone, so that TLC names it and nothing else can stand in for it.
            checks = (violates,)
        else:
            raise ModelError(f"{name}: {violates} is not checked anywhere")
        cases.append(
            Case(
                name,
                entry["why"],
                tier,
                constants,
                checks,
                violates,
                temporal,
                entry.get("simulate", {}),
                entry.get("specification"),
            )
        )
    cases += kept_rules(cases)
    runs = (
        trace_cases(directory, document["traces"], traces)
        if "traces" in document
        else []
    )
    cases = runs if traces else cases + runs
    names = [case.name for case in cases]
    if traces:
        return Model(directory, "", "", "", None, tuple(cases))
    if duplicates := {name for name in names if names.count(name) > 1}:
        raise ModelError(f"cases named twice: {sorted(duplicates)}")
    broken = {case.violates for case in cases if not case.trace}
    if unbroken := (set(invariants) | set(properties)) - broken:
        raise ModelError(f"no case breaks {sorted(unbroken)}")
    omitted = {
        rule
        for case in cases
        if case.violates
        for rule in case.constants.get("Omitted", [])
    }
    if "rules_in" in document:
        rules = declared_rules(directory, document["rules_in"])
        if rules != omitted:
            raise ModelError(
                f"rules no case leaves out: {sorted(rules - omitted)};"
                f" left out but not declared: {sorted(omitted - rules)}"
            )
    return Model(
        directory,
        document["module"],
        document["safety"],
        document["liveness"],
        document.get("walk"),
        tuple(cases),
    )


def configuration(model: Model, case: Case) -> str:
    kind = "PROPERTY" if case.temporal else "INVARIANT"
    specification = model.liveness if case.temporal else model.safety
    if case.simulate and model.walk:
        specification = model.walk
    specification = case.specification or specification
    return "\n".join(
        [
            f"SPECIFICATION {specification}",
            "CONSTANTS",
            *(f"    {name} = {tla_value(v)}" for name, v in case.constants.items()),
            *(f"{kind} {check}" for check in case.checks),
            "",
        ]
    )


def judge_trace(trace: Trace, code: int, output: str) -> str | None:
    """None when the model allowed the run, or refused the step it must."""
    # The model says each step it takes for the first time.
    taken = max(
        map(int, re.findall(r'^<<"taken", (\d+)>>', output, re.MULTILINE)), default=0
    )
    steps = trace.steps
    if code == DEADLOCK and "Error: Deadlock reached." in output and taken < len(steps):
        if trace.refused == taken + 1:
            return None
        where = f"the model refuses step {taken + 1} of {len(steps)}: {steps[taken].strip()}"
        return where if trace.refused is None else f"{where}, not step {trace.refused}"
    broken = re.findall(r"^Error: Invariant (\w+) is violated", output, re.MULTILINE)
    if code == SAFETY and broken and broken != [trace.taken]:
        return f"after step {taken} of {len(steps)} the model breaks {broken[0]}"
    if code == SAFETY and broken and taken == len(steps):
        return None if trace.refused is None else "the model allows every step"
    return f"TLC ended with {code}: {FAILURES.get(code, 'an unexpected answer')}"


def judge(case: Case, code: int, output: str) -> str | None:
    """None when TLC answered what the case must get, or what is wrong."""
    if case.trace:
        return judge_trace(case.trace, code, output)
    if code != case.expected:
        answer = {
            SUCCESS: "no violation",
            SAFETY: "an invariant violated",
            LIVENESS: "a property violated",
        }.get(code, FAILURES.get(code, "an unknown failure"))
        return f"expected exit {case.expected}, TLC ended with {code}: {answer}"
    # It warns, and goes on, where a part of the specification has no effect.
    if warning := re.search(r"^Warning: .*", output, re.MULTILINE):
        return f"TLC warned: {warning.group()}"
    if case.violates is None:
        # An exit code of 0 also ends a run that had nothing to check.
        proofs = (
            [r"^Progress: [1-9][\d,]* states checked\."]
            if case.simulate
            else [
                r"^Model checking completed\. No error has been found\.",
                r"^[\d,]+ states generated, [1-9][\d,]* distinct states found,"
                r" 0 states left on queue\.",
            ]
        )
        if re.search(r"^Error: ", output, re.MULTILINE):
            return "TLC reported an error and ended with 0"
        if not all(re.search(proof, output, re.MULTILINE) for proof in proofs):
            return "TLC did not say that it checked every state"
        return None
    if case.temporal:
        # TLC does not name a temporal property; the case checks only one.
        reported = "Error: Temporal properties were violated." in output
    else:
        reported = re.search(
            rf"^Error: Invariant {re.escape(case.violates)} is violated"
            r"(?: by the initial state)?[.:]",
            output,
            re.MULTILINE,
        )
    return None if reported else f"TLC did not report {case.violates}"


def states(output: str) -> str:
    found = re.findall(r"([\d,]+) distinct states found", output)
    if found:
        return found[-1].replace(",", "")
    walked = re.findall(r"([\d,]+) states checked", output)
    return walked[-1].replace(",", "") if walked else "-"


def explanation(output: str, lines: int = 200) -> str:
    """What TLC says of a failure: how to run it again, and both ends of the trace."""
    said = output.splitlines()
    seed = [line for line in said if line.startswith("Running ")]
    first = next((i for i, line in enumerate(said) if line.startswith("Error:")), 0)
    told = said[first:]
    if len(told) > 2 * lines:
        left = len(told) - 2 * lines
        told = [
            *told[:lines],
            f"... {left} lines, whole with --logs ...",
            *told[-lines:],
        ]
    return "\n".join(seed + told)


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def download(url: str, size: int, attempts: int = 3) -> bytes:
    """At most one byte more than `size`, tried again when less comes or none."""
    content = b""
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(url, timeout=60) as response:
                content = response.read(size + 1)
            if len(content) >= size:
                break
        except OSError:
            if attempt == attempts:
                raise
        time.sleep(attempt)
    return content


def pinned_jar(given: Path | None, cache: Path) -> Path:
    """The checker, or an error: no other jar is ever run."""
    if given is None:
        given = cache / f"tla2tools-{JAR_SHA256[:16]}.jar"
        if not given.exists():
            cache.mkdir(parents=True, exist_ok=True)
            content = download(JAR_URL, JAR_BYTES)
            if len(content) != JAR_BYTES:
                raise ModelError(
                    f"{JAR_URL}: {len(content)} bytes or more came, not {JAR_BYTES}"
                )
            if hashlib.sha256(content).hexdigest() != JAR_SHA256:
                raise ModelError(f"{JAR_URL} is not the pinned checker")
            partial = given.with_suffix(f".{os.getpid()}")
            partial.write_bytes(content)
            partial.replace(given)
    if digest(given) != JAR_SHA256:
        raise ModelError(f"{given} is not the pinned checker")
    return given


def run_case(
    model: Model, case: Case, jar: Path, options: argparse.Namespace
) -> tuple[int, str, float]:
    # A directory of its own for each run. The jar's manifest names a library
    # beside it, so the jar is alone in its own; and the checker unpacks its
    # standard modules into the temporary directory, where two runs would meet.
    with tempfile.TemporaryDirectory(prefix="kwaque-tlc-") as scratch:
        root = Path(scratch)
        for name in ("jar", "tmp", "states", "model"):
            (root / name).mkdir()
        shutil.copyfile(jar, root / "jar/tla2tools.jar")
        for module in model.directory.glob("*.tla"):
            shutil.copyfile(module, root / "model" / module.name)
        if case.trace:
            (root / f"model/{case.trace.holder}.tla").write_text(
                case.trace.text, encoding="utf-8"
            )
        (root / "model/case.cfg").write_text(
            configuration(model, case), encoding="utf-8"
        )
        heap = "1g" if case.trace else options.heap
        command = [
            "java",
            "-XX:+UseParallelGC",
            f"-Djava.io.tmpdir={root / 'tmp'}",
            *([f"-Xmx{heap}"] if heap else []),
            # A run is long, and the model folds over all of it.
            *(["-Xss64m"] if case.trace else []),
            "-cp",
            str(root / "jar/tla2tools.jar"),
            "tlc2.TLC",
            "-workers",
            # One takes a trace's steps in their order.
            "1" if case.trace else str(options.workers),
            "-metadir",
            str(root / "states"),
            "-lncheck",
            "final",
            "-difftrace",
        ]
        if case.simulate:
            command += [
                "-simulate",
                f"num={case.simulate['traces']}",
                "-depth",
                str(case.simulate["depth"]),
                *(["-seed", str(options.seed)] if options.seed is not None else []),
            ]
        command += [
            "-config",
            "case.cfg",
            f"{case.trace.module if case.trace else model.module}.tla",
        ]
        began = time.monotonic()
        # The class path comes from the command alone.
        environment = {k: v for k, v in os.environ.items() if k != "CLASSPATH"}
        with subprocess.Popen(
            command,
            cwd=root / "model",
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        ) as checker:
            RUNNING.add(checker)
            try:
                output, _ = checker.communicate(timeout=options.timeout)
            finally:
                checker.kill()
                RUNNING.discard(checker)
        return checker.returncode, output, time.monotonic() - began


def arguments(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--specs", type=Path, default=Path("specs"))
    parser.add_argument("--tier", choices=TIERS, default="change")
    parser.add_argument("--case", action="append", default=[], metavar="NAME")
    parser.add_argument(
        "--traces", type=Path, help="check only the traces in this directory"
    )
    parser.add_argument("--jar", type=Path, help="a copy of the pinned checker")
    parser.add_argument("--workers", default="auto")
    parser.add_argument("--heap", help="the checker's largest heap, such as 4g")
    parser.add_argument(
        "--seed", type=int, help="walk as a failed run did, with its --workers"
    )
    parser.add_argument("--timeout", type=float, default=3600, help="seconds a case")
    parser.add_argument("--logs", type=Path, help="keep every case's output here")
    parser.add_argument(
        "--print-configuration",
        action="store_true",
        help="print the selected cases' configurations and run nothing",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    options = arguments(argv)
    root = workspace_root()
    specs = root / options.specs
    try:
        models = [
            load_model(path.parent, options.traces)
            for path in sorted(specs.glob("*/cases.json"))
        ]
        if not models:
            raise ModelError(f"no model under {specs}")
        selected = [
            (model, case)
            for model in models
            for case in model.cases
            if (
                case.name in options.case if options.case else case.tier == options.tier
            )
        ]
        known = {case.name for model in models for case in model.cases}
        if missing := set(options.case) - known:
            raise ModelError(f"no case named {sorted(missing)}")
        if not selected:
            raise ModelError(f"no case in the {options.tier} tier")
        if options.print_configuration:
            for model, case in selected:
                print(f"\\* {model.module}, {case.name}: {case.why}")
                print(configuration(model, case))
            return 0
        jar = pinned_jar(options.jar, root / ".cache/tlc")
    except (ModelError, OSError, KeyError, json.JSONDecodeError) as error:
        print(f"run_tlc: {error}", file=sys.stderr)
        return 2
    if options.logs:
        options.logs.mkdir(parents=True, exist_ok=True)

    # Stopped, it ends its checkers and removes the states they wrote, which are
    # large.
    def stop(number: int, _: object) -> None:
        for checker in list(RUNNING):
            checker.kill()
        sys.exit(128 + number)

    signal.signal(signal.SIGTERM, stop)

    def answer_of(selection: tuple[Model, Case]) -> tuple[str, float, str | None]:
        model, case = selection
        try:
            code, output, seconds = run_case(model, case, jar, options)
            return output, seconds, judge(case, code, output)
        except subprocess.TimeoutExpired as expired:
            said = expired.stdout or b""
            output = said if isinstance(said, str) else said.decode(errors="replace")
            problem = f"no answer in {options.timeout:.0f} s"
            return output, options.timeout, problem

    failed = []

    def tell(case: Case, output: str, seconds: float, problem: str | None) -> None:
        if options.logs:
            (options.logs / f"{case.name}.log").write_text(output, encoding="utf-8")
        answer = f"breaks {case.violates}" if case.violates else "holds"
        if case.trace:
            refused = case.trace.refused
            answer = "allowed" if refused is None else f"refused at step {refused}"
        print(
            f"{'FAIL' if problem else 'ok':4} {case.name:32} {answer:32}"
            f" {states(output):>10} states {seconds:7.1f} s",
            flush=True,
        )
        if problem:
            failed.append(case.name)
            # The run says more than the states the model went through.
            told = (
                "" if case.trace and "refuses step" in problem else explanation(output)
            )
            print(f"{case.name}: {problem}\n{told}", flush=True)

    for selection in selected:
        if not selection[1].trace:
            tell(selection[1], *answer_of(selection))
    # A trace has one state at a time, so its checker uses one processor.
    runs = [selection for selection in selected if selection[1].trace]
    with ThreadPoolExecutor(min(4, os.cpu_count() or 1)) as pool:
        answers = [pool.submit(answer_of, run) for run in runs]
        try:
            for (_, case), answer in zip(runs, answers, strict=True):
                tell(case, *answer.result())
        except BaseException:
            pool.shutdown(wait=False, cancel_futures=True)
            raise
    print(f"{len(selected) - len(failed)} of {len(selected)} cases as expected")
    if failed:
        print(f"failed: {', '.join(failed)}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
