"""The storage stage's failure actions, one failure at a time met through a
shard's engine or its idle probe, in a probe that composes the stage over a
native store on three shards with the process's fatal action. A report the
engine's owners make reaches the stage through the engine's own entry for
them, in the engine's order."""

from __future__ import annotations

import os
import resource
import shutil
import signal
import stat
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


# The segment every segment report of the probe names, as its directory is
# named.
SEGMENT = "segment=abababababababababababababababab-0000000000000007"


class StorageStageTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        cls.binary = resolve_runfile("src/broker/storage_stage_probe")

    def run_probe(self, scenario: str, directory: Path) -> subprocess.CompletedProcess:
        return subprocess.run(
            [
                self.binary,
                f"--scenario={scenario}",
                f"--directory={directory}",
                f"--reactor-backend={REACTOR_BACKEND}",
                "--max-networking-io-control-blocks=1000",
                "--smp=3",
                "--memory=768MiB",
                "--overprovisioned",
            ],
            env={**os.environ, "HOME": str(directory)},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=120,
            check=False,
        )

    def store(self, scenario: str) -> Path:
        directory = Path(tempfile.mkdtemp(prefix=f"kwaque-stage-{scenario}-"))
        self.addCleanup(self.remove, directory)
        return directory

    @staticmethod
    def remove(directory: Path) -> None:
        # A scenario may leave a directory it refused writes to.
        for parent, names, _ in os.walk(directory):
            for name in names:
                os.chmod(Path(parent) / name, stat.S_IRWXU)
        shutil.rmtree(directory, ignore_errors=True)

    def ended(
        self, scenario: str, status: int, reason: str, shard: int = 1
    ) -> tuple[Path, str]:
        directory = self.store(scenario)
        result = self.run_probe(scenario, directory)
        output = result.stdout
        self.assertIn("started", output)
        self.assertEqual(result.returncode, status, output)
        self.assertNotIn("survived", output)
        lines = storage_failure_lines(output)
        self.assertEqual(len(lines), 1, output)
        self.assertIn(f"reason={reason}", lines[0])
        self.assertIn(f"shard={shard}", lines[0])
        return directory, lines[0]

    def survived(self, scenario: str) -> str:
        directory = self.store(scenario)
        result = self.run_probe(scenario, directory)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("survived", result.stdout)
        self.assertEqual(storage_failure_lines(result.stdout), [], result.stdout)
        return result.stdout

    def test_a_wal_failure_ends_with_status_one_and_no_report(self) -> None:
        directory, line = self.ended("wal", 1, "wal")
        self.assertIn("cause=device status=1", line)
        # The WAL's report names no device: the end names the control device.
        self.assertIn(f"device=0 path={directory / 'store'}", line)
        self.assertEqual(crash_reports(directory), [])

    def test_a_wal_failure_while_stopping_ends_the_process(self) -> None:
        # A fatal verdict met after the stop's early notice ends the process
        # by its action, as at any other time, not as a failure the stop
        # keeps: nothing after it runs.
        directory, line = self.ended("wal-during-stop", 1, "wal")
        self.assertIn("cause=device status=1", line)
        self.assertIn(f"device=0 path={directory / 'store'}", line)
        self.assertEqual(crash_reports(directory), [])

    def test_a_control_record_failure_ends_with_status_one(self) -> None:
        directory, line = self.ended("control", 1, "control")
        self.assertIn("cause=device status=1", line)
        self.assertIn(f"device=0 path={directory / 'store'}", line)
        self.assertEqual(crash_reports(directory), [])

    def test_memory_refused_to_a_control_record_blames_no_device(self) -> None:
        # The record's state is not known, so the process ends all the same.
        directory, line = self.ended("control-memory", 1, "control")
        self.assertIn("cause=process status=1", line)
        self.assertNotIn("device=", line)
        self.assertNotIn("path=", line)
        self.assertEqual(crash_reports(directory), [])

    def test_a_metadata_journal_failure_ends_with_status_one(self) -> None:
        for scenario in ("journal", "journal-during-stop"):
            with self.subTest(scenario=scenario):
                directory, line = self.ended(scenario, 1, "journal")
                self.assertIn("cause=device status=1", line)
                self.assertIn(f"device=0 path={directory / 'store'}", line)
                self.assertEqual(crash_reports(directory), [])

    def test_memory_refused_to_the_metadata_journal_blames_no_device(self) -> None:
        directory, line = self.ended("journal-memory", 1, "journal")
        self.assertIn("cause=process status=1", line)
        self.assertNotIn("device=", line)
        self.assertEqual(crash_reports(directory), [])

    def test_a_metadata_journal_ending_by_no_known_failure_is_a_defect(self) -> None:
        directory, line = self.ended("journal-unknown", -signal.SIGABRT, "journal")
        self.assertIn("cause=defect status=SIGABRT", line)
        self.assertEqual(len(crash_reports(directory)), 1)

    def test_the_stop_of_the_metadata_journal_ends_nothing(self) -> None:
        self.survived("journal-stop")

    def test_an_internal_failure_takes_the_invariant_path(self) -> None:
        directory, line = self.ended("internal", -signal.SIGABRT, "internal")
        self.assertIn("cause=defect status=SIGABRT", line)
        self.assertEqual(len(crash_reports(directory)), 1)

    def test_damage_leaves_the_marker_and_ends_with_status_thirteen(self) -> None:
        directory, line = self.ended("damage", 13, "damage")
        self.assertIn("cause=damage status=13", line)
        self.assertTrue((directory / DAMAGE_MARKER).exists())
        self.assertEqual(crash_reports(directory), [])

    def test_a_segment_failing_the_combined_device_names_the_segment(self) -> None:
        # The segment's report is told before its device's verdict: the end
        # is the report's, naming the segment it was met in.
        directory, line = self.ended("combined-segment", 1, "control device")
        self.assertIn("cause=device status=1", line)
        self.assertIn(f"device=0 path={directory / 'store'} {SEGMENT}", line)

    def test_a_segment_failing_the_last_data_device_names_the_segment(self) -> None:
        directory, line = self.ended("last-data-segment", 1, "last data device")
        self.assertIn("cause=device status=1", line)
        self.assertIn(f"device=2 path={directory / 'spare'} {SEGMENT}", line)

    @unittest.skipIf(os.geteuid() == 0, "root bypasses file permissions")
    def test_a_probe_the_control_device_refuses_ends_with_status_one(self) -> None:
        # Shard 0's idle probe of the store device is refused: a write failure
        # on the device that holds the control records.
        directory, line = self.ended("control-probe", 1, "control device", 0)
        self.assertIn("cause=device status=1", line)
        self.assertIn(f"device=0 path={directory / 'store'}", line)
        self.assertEqual(crash_reports(directory), [])

    def test_three_thrown_sampler_passes_take_the_invariant_path(self) -> None:
        directory = self.store("sampler")
        result = self.run_probe("sampler-thrown", directory)
        output = result.stdout
        self.assertIn("started", output)
        self.assertEqual(result.returncode, -signal.SIGABRT, output)
        self.assertEqual(output.count("pass threw"), 2, output)
        self.assertNotIn("survived", output)
        lines = storage_failure_lines(output)
        self.assertEqual(len(lines), 1, output)
        self.assertIn("reason=sampler", lines[0])
        self.assertIn("cause=defect status=SIGABRT", lines[0])
        self.assertEqual(len(crash_reports(directory)), 1)

    def test_a_device_fault_on_the_combined_device_ends_with_status_one(self) -> None:
        directory, line = self.ended("combined-device", 1, "control device")
        self.assertIn("device=0", line)

    def test_a_data_device_fault_sets_it_aside_on_every_shard(self) -> None:
        output = self.survived("data-device")
        self.assertIn("set aside on every shard", output)
        self.assertIn("storage device set aside device=1 path=", output)
        self.assertRegex(output, r"cause=io_error shard=[12]\b")
        # The stall judge ends nothing for what is still held there.
        self.assertIn("left to the judge 0 2\n", output)

    def test_permission_on_a_data_device_sets_it_aside(self) -> None:
        output = self.survived("permission")
        self.assertIn("set aside on every shard", output)
        self.assertIn("cause=permission", output)

    def test_the_last_data_device_set_aside_ends_with_status_one(self) -> None:
        directory, line = self.ended("last-data", 1, "last data device")
        self.assertIn("device=2", line)

    def test_a_descriptor_shortage_that_persists_ends_with_status_one(self) -> None:
        directory, line = self.ended("descriptors", 1, "descriptors")
        self.assertIn("cause=process status=1", line)
        self.assertIn("nofile_soft=", line)
        self.assertIn("nofile_hard=", line)
        self.assertEqual(crash_reports(directory), [])

    def test_an_open_inside_the_window_resets_the_shortage(self) -> None:
        output = self.survived("descriptors-reset")
        self.assertIn("descriptors restored", output)

    def test_a_shard_that_opens_nothing_is_judged_by_its_own_open(self) -> None:
        # One refusal, then descriptors free and nothing opened: the shard's
        # own open each period clears the clock.
        output = self.survived("descriptors-idle")
        self.assertIn("descriptors restored idle", output)

    def test_a_device_is_logged_and_carried_once(self) -> None:
        # Shards 1 and 2 both fail it: one line, and each shard told once.
        output = self.survived("data-device")
        self.assertEqual(output.count("storage device set aside"), 1, output)


if __name__ == "__main__":
    unittest.main()
