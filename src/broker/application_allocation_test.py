"""A broker's start with one allocation failing in each of its steps, on either
of its two shards, one a round (application_allocation_probe). The steps before
the storage step run in one process. From the storage step on each round is a
process of its own: the product answers some failures there with the process's
end, which is an outcome too, checked by its line (cause and reason), no damage
marker and no crash report of its own, and the next start must serve from the
same store.
A failure that ends a start or its stop otherwise is told, every owner closes,
and nothing is left that the next start cannot serve from."""

from __future__ import annotations

import os
import re
import resource
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from bazel.native_test_environment import resolve_runfile
from tests.smoke.broker_test_support import (
    DAMAGE_MARKER,
    REACTOR_BACKEND,
    crash_reports,
    storage_failure_lines,
)

# The ends an allocation that failed may make (the storage stage's failure
# actions, storage_actions.cc): the WAL's or a control record's report, whose
# state is not known, ends the process as no device's.
ACCEPTED_ENDS = re.compile(r" cause=process status=1 reason=(?:wal|control) ")


class ApplicationAllocationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        cls.binary = resolve_runfile("src/broker/application_allocation_probe")

    def probe(self, directory: Path, *arguments: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [
                self.binary,
                f"--directory={directory}",
                *arguments,
                f"--reactor-backend={REACTOR_BACKEND}",
                "--max-networking-io-control-blocks=1000",
                "--smp=2",
                "--memory=768M",
                "--overprovisioned",
            ],
            env={**os.environ, "HOME": str(directory)},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=240,
            check=False,
        )

    def survived(self, result: subprocess.CompletedProcess) -> str:
        self.assertNotIn("unexpected:", result.stdout)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(storage_failure_lines(result.stdout), [], result.stdout)
        return result.stdout

    def serves(self, directory: Path) -> None:
        self.assertIn("served", self.survived(self.probe(directory, "--mode=serve")))

    def test_a_start_closes_after_a_failed_allocation_in_any_step(self) -> None:
        directory = Path(tempfile.mkdtemp(prefix="kwaque-allocation-"))
        self.addCleanup(shutil.rmtree, directory, True)
        self.assertIn(
            "prepared", self.survived(self.probe(directory, "--mode=prepare"))
        )
        before = self.survived(self.probe(directory, "--mode=before"))
        if "this build cannot fail an allocation" in before:
            self.skipTest("this build cannot fail an allocation")
        print(before, flush=True)
        steps = re.search(r"(?m)^steps storage=(\d+) all=(\d+) offset=(\d+)$", before)
        self.assertIsNotNone(steps, before)
        storage, every, offset = (int(value) for value in steps.groups())
        self.assertEqual(
            len(re.findall(r"(?m)^start step \d+: ", before)), storage, before
        )
        for step in range(storage, every):
            with self.subTest(step=step):
                counted = self.survived(
                    self.probe(directory, "--mode=round", f"--step={step}")
                )
                points = re.search(r"(?m)^points (\d+) (\d+)$", counted)
                chosen = re.search(r"(?m)^chosen((?: \d+:\d+)*)$", counted)
                self.assertIsNotNone(points, counted)
                self.assertIsNotNone(chosen, counted)
                rounds = [
                    tuple(int(part) for part in each.split(":"))
                    for each in chosen.group(1).split()
                ]
                self.assertNotEqual(rounds, [], counted)
                failed = ended = 0
                data = directory / "data"
                for shard, at in rounds:
                    # A start the product refuses with status 1 leaves a crash
                    # report; an end through the fatal action leaves none.
                    reports = len(crash_reports(data))
                    result = self.probe(
                        directory,
                        "--mode=round",
                        f"--step={step}",
                        f"--shard={shard}",
                        f"--at={at}",
                    )
                    said = f"step {step} shard {shard} point {at}:\n{result.stdout}"
                    lines = storage_failure_lines(result.stdout)
                    if result.returncode == 0:
                        self.survived(result)
                        outcome = re.search(
                            r"(?m)^round failed=([01]) ended=([01])$", result.stdout
                        )
                        self.assertIsNotNone(outcome, said)
                        failed += int(outcome.group(1))
                        continue
                    # The product ended the process for the failed allocation.
                    self.assertIn("met\n", result.stdout, said)
                    self.assertEqual(result.returncode, 1, said)
                    self.assertEqual(len(lines), 1, said)
                    self.assertRegex(lines[0], ACCEPTED_ENDS, said)
                    self.assertFalse((data / DAMAGE_MARKER).exists(), said)
                    self.assertEqual(len(crash_reports(data)), reports, said)
                    self.serves(directory)
                    failed += 1
                    ended += 1
                print(
                    f"start step {step}: points {points.group(1)} "
                    f"{points.group(2)}, {len(rounds)} chosen, {failed} failed, "
                    f"{ended} of those ended the process (offset {offset})",
                    flush=True,
                )
                self.assertGreaterEqual(failed * 2, len(rounds), counted)
        self.serves(directory)


if __name__ == "__main__":
    unittest.main()
