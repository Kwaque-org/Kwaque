"""Check the TLA+ models under specs/ with the pinned TLC.

Each model directory holds a cases.json: the constants of every case, and what
TLC must answer. A case that names a violation passes only when TLC reports that
one, and every invariant, property and rule of a model has a case that breaks
it, so a check that could not fail is itself an error. Each night the cases that
leave a rule out are run with the rule kept, where the same property must hold: so
the rule is what broke it.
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
from dataclasses import dataclass, field
from pathlib import Path

JAR_URL = "https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar"
JAR_SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
JAR_BYTES = 2_274_532

SUCCESS = 0
SAFETY = 12
LIVENESS = 13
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


class ModelError(Exception):
    """A model directory, a case or the checker is not what it must be."""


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

    @property
    def expected(self) -> int:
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


def load_model(directory: Path) -> Model:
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
    names = [case.name for case in cases]
    if duplicates := {name for name in names if names.count(name) > 1}:
        raise ModelError(f"cases named twice: {sorted(duplicates)}")
    broken = {case.violates for case in cases}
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


def judge(case: Case, code: int, output: str) -> str | None:
    """None when TLC answered what the case must get, or what is wrong."""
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
        (root / "model/case.cfg").write_text(
            configuration(model, case), encoding="utf-8"
        )
        command = [
            "java",
            "-XX:+UseParallelGC",
            f"-Djava.io.tmpdir={root / 'tmp'}",
            *([f"-Xmx{options.heap}"] if options.heap else []),
            "-cp",
            str(root / "jar/tla2tools.jar"),
            "tlc2.TLC",
            "-workers",
            str(options.workers),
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
        command += ["-config", "case.cfg", f"{model.module}.tla"]
        began = time.monotonic()
        # The class path comes from the command alone.
        environment = {k: v for k, v in os.environ.items() if k != "CLASSPATH"}
        ended = subprocess.run(
            command,
            cwd=root / "model",
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=options.timeout,
            check=False,
        )
        return ended.returncode, ended.stdout, time.monotonic() - began


def arguments(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--specs", type=Path, default=Path("specs"))
    parser.add_argument("--tier", choices=TIERS, default="change")
    parser.add_argument("--case", action="append", default=[], metavar="NAME")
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
            load_model(path.parent) for path in sorted(specs.glob("*/cases.json"))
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
    # Stopped, it ends its checker and removes the states it wrote, which are large.
    signal.signal(signal.SIGTERM, lambda number, _: sys.exit(128 + number))
    failed = []
    for model, case in selected:
        try:
            code, output, seconds = run_case(model, case, jar, options)
            problem = judge(case, code, output)
        except subprocess.TimeoutExpired as expired:
            said = expired.stdout or b""
            output = said if isinstance(said, str) else said.decode(errors="replace")
            seconds = options.timeout
            problem = f"no answer in {options.timeout:.0f} s"
        if options.logs:
            (options.logs / f"{case.name}.log").write_text(output, encoding="utf-8")
        answer = f"breaks {case.violates}" if case.violates else "holds"
        print(
            f"{'FAIL' if problem else 'ok':4} {case.name:32} {answer:32}"
            f" {states(output):>10} states {seconds:7.1f} s",
            flush=True,
        )
        if problem:
            failed.append(case.name)
            print(f"{case.name}: {problem}\n{explanation(output)}", flush=True)
    print(f"{len(selected) - len(failed)} of {len(selected)} cases as expected")
    if failed:
        print(f"failed: {', '.join(failed)}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
