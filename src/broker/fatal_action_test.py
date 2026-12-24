"""End a probe process through the storage fatal action, one cause at a time."""

from __future__ import annotations

import fcntl
import os
import resource
import signal
import socket
import stat
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path

from bazel.native_test_environment import resolve_runfile
from tests.smoke.broker_test_support import (
    DAMAGE_MARKER,
    REACTOR_BACKEND,
    crash_reports,
    storage_failure_lines,
)

SEGMENT = "a0a1a2a3a4a5a6a7a8a9aaabacadaeaf-0000000000000007"


def arguments(binary: Path, scenario: str, directory: Path, shards: int, *extra: str):
    return [
        binary,
        f"--scenario={scenario}",
        f"--directory={directory}",
        f"--reactor-backend={REACTOR_BACKEND}",
        "--max-networking-io-control-blocks=1000",
        f"--smp={shards}",
        f"--memory={96 * shards}MiB",
        "--overprovisioned",
        *extra,
    ]


def crash_count(directory: Path) -> int:
    return int((directory / ".kwaque-crash-loop").read_text().splitlines()[1])


class FatalActionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        cls.binary = resolve_runfile("src/broker/fatal_action_probe")

    def run_probe(self, scenario: str, directory: Path, *extra: str, shards: int = 1):
        return subprocess.run(
            arguments(self.binary, scenario, directory, shards, *extra),
            env={**os.environ, "HOME": str(directory)},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=60,
            check=False,
        )

    def assert_no_stop_ran(self, result) -> None:
        self.assertNotIn("shutdown step ran", result.stdout)
        self.assertNotIn("exit handler ran", result.stdout)

    def skip_without_injection(self, result) -> None:
        if result.returncode == 77:
            self.assertIn("injection=false", result.stdout)
            self.assertNotEqual(os.environ.get("KWAQUE_EXPECT_TEST_INJECTION"), "true")
            self.skipTest("allocation injection is disabled in this build")

    def test_a_device_ends_with_status_one_and_no_report(self) -> None:
        with tempfile.TemporaryDirectory() as name:
            directory = Path(name)
            for run in (1, 2):
                result = self.run_probe("device", directory)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertEqual(
                    storage_failure_lines(result.stderr),
                    [
                        "kwaque storage failure cause=device status=1 reason=wal "
                        f"shard=0 device=0 path={directory / 'device-0'} "
                        "operation=file error=kwaque:11"
                    ],
                )
                self.assert_no_stop_ran(result)
                self.assertEqual(crash_reports(directory), [])
                self.assertFalse((directory / DAMAGE_MARKER).exists())
                # The service manager restarts it, and every start is counted.
                self.assertEqual(crash_count(directory), run)

    def test_damage_leaves_the_marker_and_ends_with_status_thirteen(self) -> None:
        with tempfile.TemporaryDirectory() as name:
            directory = Path(name)
            result = self.run_probe("damage", directory)
            self.assertEqual(result.returncode, 13, result.stdout + result.stderr)
            where = f"shard=0 device=0 path={directory / 'device-0'} segment={SEGMENT}"
            self.assertEqual(
                storage_failure_lines(result.stderr),
                [
                    "kwaque storage failure cause=damage status=13 reason=corrupt "
                    f"data in a sealed segment {where} operation=file "
                    f"error=kwaque:24 marker={directory / DAMAGE_MARKER}"
                ],
            )
            self.assert_no_stop_ran(result)
            self.assertEqual(crash_reports(directory), [])
            marker = (directory / DAMAGE_MARKER).read_text()
            self.assertIn("What: corrupt data in a sealed segment\n", marker)
            self.assertIn(f"Where: {where}\n", marker)
            self.assertIn("Error: operation=file error=kwaque:24\n", marker)
            self.assertIn("Found at: ", marker)
            self.assertIn(f"3. Remove this file: {directory / DAMAGE_MARKER}\n", marker)
            self.assertEqual(
                stat.S_IMODE((directory / DAMAGE_MARKER).stat().st_mode) & 0o600, 0o600
            )

            # A later finding keeps the first one's marker.
            again = self.run_probe("damage", directory)
            self.assertEqual(again.returncode, 13, again.stdout + again.stderr)
            self.assertTrue(
                storage_failure_lines(again.stderr)[0].endswith(" marker_kept=true")
            )
            self.assertEqual((directory / DAMAGE_MARKER).read_text(), marker)

    def test_a_marker_that_cannot_be_written_keeps_the_status(self) -> None:
        if os.geteuid() == 0:
            self.skipTest("root writes in a read-only directory")
        with tempfile.TemporaryDirectory() as name:
            directory = Path(name)
            try:
                result = self.run_probe("damage", directory, "--read-only-directory")
            finally:
                directory.chmod(0o755)
            self.assertEqual(result.returncode, 13, result.stdout + result.stderr)
            (line,) = storage_failure_lines(result.stderr)
            self.assertIn(" status=13 ", line)
            self.assertTrue(line.endswith(" marker_failed=create errno=13"), line)
            self.assertFalse((directory / DAMAGE_MARKER).exists())

    def test_a_defect_takes_the_invariant_path_with_a_crash_report(self) -> None:
        with tempfile.TemporaryDirectory() as name:
            directory = Path(name)
            for run in (1, 2):
                result = self.run_probe("defect", directory)
                self.assertEqual(
                    result.returncode, -signal.SIGABRT, result.stdout + result.stderr
                )
                # The line names everything, the error last and whole; the
                # invariant path's own line follows it.
                self.assertEqual(
                    storage_failure_lines(result.stderr),
                    [
                        "kwaque storage failure cause=defect status=SIGABRT "
                        f"reason=internal shard=0 device=0 "
                        f"path={directory / 'device-0'} "
                        f"segment={SEGMENT} operation=file error=kwaque:16"
                    ],
                )
                self.assertIn(
                    "kwaque invariant violation id=KQ-STORAGE-DEFECT expression=a "
                    "storage failure no operation expects context=reason=internal "
                    "shard=0 source=",
                    result.stderr,
                )
                self.assertEqual(len(crash_reports(directory)), run)
                self.assertEqual(crash_count(directory), run)

    def test_every_end_by_status_shuts_every_socket_first(self) -> None:
        # With input or output in flight the process keeps its descriptors
        # after it has ended, whatever ended it. No descriptor is left to list
        # them with.
        lines = {
            "stall": (
                1,
                "cause=stall status=1 reason=a write-side file operation "
                "in flight too long shard=0 device=0 path={device} "
                "age_ms=21000",
            ),
            "device": (
                1,
                "cause=device status=1 reason=wal shard=0 device=0 "
                "path={device} operation=file error=kwaque:11",
            ),
            "process": (
                1,
                "cause=process status=1 reason=control shard=0 "
                "operation=file error=kwaque:8",
            ),
            "damage": (
                13,
                "cause=damage status=13 reason=corrupt data in a "
                "sealed segment shard=0 device=0 path={device} "
                f"segment={SEGMENT} operation=file error=kwaque:24 "
                "marker={marker}",
            ),
        }
        for scenario, (status, line) in lines.items():
            with self.subTest(end=scenario), tempfile.TemporaryDirectory() as name:
                directory = Path(name)
                release = directory / "release"
                process = subprocess.Popen(
                    arguments(
                        self.binary,
                        scenario,
                        directory,
                        1,
                        f"--release={release}",
                        "--no-descriptors",
                    ),
                    env={**os.environ, "HOME": str(directory)},
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                try:
                    port = None
                    for said in process.stdout:
                        if said.startswith("listening on "):
                            port = int(said.split()[-1])
                            break
                    self.assertIsNotNone(port)
                    client = socket.create_connection(("127.0.0.1", port), timeout=30)
                    for said in process.stdout:
                        if said.startswith("held before exit"):
                            break
                    # The connection is shut while the process still lives.
                    self.assertIsNone(process.poll())
                    client.settimeout(30)
                    try:
                        self.assertEqual(client.recv(1), b"")
                    except ConnectionResetError:
                        pass
                    self.assertIsNone(process.poll())
                    client.close()
                    release.touch()
                    stdout, stderr = process.communicate(timeout=30)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                self.assertEqual(process.returncode, status, stderr)
                self.assertEqual(
                    storage_failure_lines(stderr),
                    [
                        "kwaque storage failure "
                        + line.format(
                            device=directory / "device-0",
                            marker=directory / DAMAGE_MARKER,
                        )
                    ],
                )
                self.assertNotIn("shutdown step ran", stdout)
                self.assertNotIn("exit handler ran", stdout)
                self.assertEqual(crash_reports(directory), [])

    def run_pair(
        self,
        first: str,
        second: str,
        held: str,
        *extra: str,
        taken_after: float = 1.0,
        release: Path | None = None,
    ):
        """One end, or a start's marker, held while another comes; with the
        run, its directory and what the pipe that stood for standard error took
        once it took anything."""
        # Full: a line waits a second for it. The invariant path's own line has
        # no bound, so it is read from some time after the second caller came.
        reader, writer = os.pipe()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        fcntl.fcntl(writer, fcntl.F_SETPIPE_SZ, 4096)
        os.write(writer, b"x" * 4096)
        process = subprocess.Popen(
            arguments(
                self.binary,
                "pair",
                Path(directory.name),
                1,
                f"--first={first}",
                f"--second={second}",
                f"--held={held}",
                f"--full-pipe={writer}",
                *([] if release is None else [f"--release={release}"]),
                *extra,
            ),
            env={**os.environ, "HOME": directory.name},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            pass_fds=[writer],
            text=True,
        )
        os.close(writer)
        errors = open(reader, encoding="utf-8")
        taken: list[str] = []
        taking = threading.Timer(taken_after, lambda: taken.append(errors.read()))
        # One that nothing ends is killed, which no case expects.
        hung = threading.Timer(20, process.kill)
        hung.start()
        stdout = ""
        for said in process.stdout:
            stdout += said
            if said == "second came\n":
                taking.start()
            if said == "marker released\n" and release is not None:
                threading.Timer(0.5, release.touch).start()
        _, stderr = process.communicate()
        hung.cancel()
        self.assertIn("second came\n", stdout, stderr)
        taking.join()
        errors.close()
        lines = taken[0].removeprefix("x" * 4096).splitlines()
        result = subprocess.CompletedProcess(
            process.args, process.returncode, stdout, stderr
        )
        self.assert_no_stop_ran(result)
        return result, Path(directory.name), lines

    def test_an_end_held_in_its_marker_is_the_first_one_s_once_let_go(self) -> None:
        # Whoever comes while damage is being marked leaves the stamp and the
        # marker to the one that has them, and the end that was first stands.
        # A start only marks: the next end is then the process's.
        for first, second, status, cause in (
            ("damage", "start", 13, "damage"),
            ("damage", "damage", 13, "damage"),
            ("damage", "device", 13, "damage"),
            ("damage", "defect", 13, "damage"),
            ("damage", "stall", 13, "damage"),
            ("start", "damage", 13, "damage"),
            ("start", "device", 1, "device"),
            ("start", "defect", -signal.SIGABRT, "defect"),
            ("start", "stall", 1, "stall"),
        ):
            with self.subTest(first=first, second=second):
                result, directory, _ = self.run_pair(
                    first,
                    second,
                    "marker",
                    "--released-ms=1",
                    # Only a second stall is to be found, not the first end,
                    # which is let go some 150 ms after it began: a threshold of
                    # seconds leaves the judge room under load.
                    "--threshold-ms=" + ("2000" if second == "stall" else "20000"),
                )
                self.assertEqual(
                    result.returncode, status, result.stdout + result.stderr
                )
                self.assertIn("second came\nmarker released\n", result.stdout)
                (line,) = storage_failure_lines(result.stderr)
                self.assertIn(f" cause={cause} ", line)
                self.assertNotIn("held in a write", line)
                self.assertTrue((directory / DAMAGE_MARKER).is_fifo())

    def test_an_end_held_in_its_marker_is_ended_by_the_judge(self) -> None:
        # Held for good, as a stalled data directory on no watched device would
        # hold it: the judge reads the ending stamp and ends the process in its
        # place, saying what the held one would have.
        for first, second in (
            ("damage", "damage"),
            ("damage", "start"),
            ("damage", "device"),
            ("damage", "stall"),
            ("start", "damage"),
            ("start", "device"),
            ("start", "stall"),
        ):
            with self.subTest(first=first, second=second):
                result, directory, _ = self.run_pair(first, second, "marker")
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                (line,) = storage_failure_lines(result.stderr)
                reason = (
                    "store content device=0 file=store.meta error=corrupt data"
                    if first == "start"
                    else "corrupt data in a sealed segment shard=0 device=0 "
                    rf"path={directory / 'device-0'} segment={SEGMENT} "
                    "operation=file error=kwaque:24"
                )
                self.assertRegex(
                    line,
                    r"^kwaque storage failure cause=stall status=1 reason=the "
                    r"process's end held in a write age_ms=\d+ "
                    rf"ending=\[cause=damage status=13 reason={reason}\]$",
                )
                if first == "start":
                    self.assertNotIn("start marked", result.stdout)
                self.assertEqual(crash_reports(directory), [])

    def test_an_end_the_judge_took_is_the_judge_s_once_let_go(self) -> None:
        # The judge is held before its exit, and the end let go meanwhile: only
        # one of them leaves.
        with tempfile.TemporaryDirectory() as directory:
            result, _, _ = self.run_pair(
                "damage",
                "device",
                "marker",
                "--released-ms=1000",
                release=Path(directory) / "release",
            )
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertEqual(result.stdout.count("held before exit\n"), 1, result.stdout)
        self.assertIn("marker released\n", result.stdout)

    def test_a_stall_met_while_another_ends_is_not_the_judge_s(self) -> None:
        # A device's operation is held too long while an end writes its marker,
        # itself held less than that: its status stands. The stall starts half
        # the threshold before the end and the end is let go some 4.6 s after
        # it began, so the stall is over the threshold for about 0.6 s while
        # the end holds the stamp, which is 3.4 s short of the threshold.
        result, _, _ = self.run_pair(
            "stall",
            "damage",
            "marker",
            "--threshold-ms=8000",
            "--released-ms=4500",
        )
        self.assertEqual(result.returncode, 13, result.stdout + result.stderr)
        (line,) = storage_failure_lines(result.stderr)
        self.assertIn(" cause=damage status=13 ", line)

    def test_the_first_cause_keeps_the_status(self) -> None:
        # Held in its line for a second, it ends the process all the same, and
        # the second says nothing and leaves nothing.
        for first, second, status, reports in (
            ("device", "process", 1, 0),
            ("process", "defect", 1, 0),
            ("defect", "device", -signal.SIGABRT, 1),
            ("judge", "defect", 1, 0),
        ):
            with self.subTest(first=first, second=second):
                result, directory, _ = self.run_pair(
                    first,
                    second,
                    "line",
                    "--threshold-ms=" + ("200" if first == "judge" else "20000"),
                )
                self.assertEqual(
                    result.returncode, status, result.stdout + result.stderr
                )
                self.assertFalse((directory / DAMAGE_MARKER).exists())
                self.assertEqual(len(crash_reports(directory)), reports)

    def test_damage_found_beside_another_end_leaves_its_marker(self) -> None:
        # The first end is held in its line for a second, and its status
        # stands. The judge's end is the last to hold anything.
        for first, second, status, reports in (
            ("device", "damage", 1, 0),
            ("device", "start", 1, 0),
            ("process", "damage", 1, 0),
            ("defect", "damage", -signal.SIGABRT, 1),
            ("judge", "damage", 1, 0),
            ("judge", "start", 1, 0),
        ):
            with self.subTest(first=first, second=second):
                result, directory, _ = self.run_pair(
                    first,
                    second,
                    "line",
                    "--threshold-ms=" + ("200" if first == "judge" else "20000"),
                )
                self.assertEqual(
                    result.returncode, status, result.stdout + result.stderr
                )
                marker = (directory / DAMAGE_MARKER).read_text()
                self.assertIn("\nWhat: ", marker)
                self.assertRegex(marker, r"\nError: .*\n$")
                self.assertEqual(len(crash_reports(directory)), reports)

    def test_an_end_waits_for_the_marker_another_shard_writes(self) -> None:
        # The first end gave its line up after a second: it waits for the
        # second's marker, which the judge reads through the first's stamp.
        result, directory, _ = self.run_pair(
            "device", "damage", "both", "--threshold-ms=20000", "--released-ms=1500"
        )
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("second came\nmarker released\n", result.stdout)

        result, directory, lines = self.run_pair(
            "device", "damage", "both", "--threshold-ms=2000"
        )
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        (line,) = lines
        self.assertIn(" cause=stall ", line)
        self.assertIn(" ending=[cause=device status=1 reason=wal shard=0 ", line)

    def test_damage_beside_another_end_that_cannot_be_marked_is_told(self) -> None:
        # The end says nothing of it, and no start finds it again.
        result, directory, lines = self.run_pair(
            "device",
            "damage",
            "line",
            "--threshold-ms=20000",
            "--broken-marker",
            taken_after=0,
        )
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(
            "kwaque damage marker not written step=open_existing errno=2 "
            "cause=damage status=13 reason=corrupt data in a sealed segment "
            f"shard=0 device=0 path={directory / 'device-0'} "
            f"segment={SEGMENT} operation=file error=kwaque:24",
            lines,
        )

    def test_a_device_set_aside_ends_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as name:
            result = self.run_probe("set-aside", Path(name))
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            self.assertIn("went on\n", result.stdout)
            (line,) = storage_failure_lines(result.stderr)
            self.assertIn(" cause=stall status=1 ", line)
            self.assertIn(" device=1 ", line)

    def test_the_last_end_writes_nothing_to_a_regular_file(self) -> None:
        # Its write waits for its device, which may be the one that stalled,
        # and nobody watches the judge's thread. Any other end's line is
        # watched, and written.
        for scenario, lines in (("stall", 0), ("device", 1)):
            with self.subTest(end=scenario), tempfile.TemporaryDirectory() as name:
                directory = Path(name)
                errors = directory / "errors"
                with errors.open("w") as output:
                    result = subprocess.run(
                        arguments(self.binary, scenario, directory, 1),
                        env={**os.environ, "HOME": str(directory)},
                        stdout=subprocess.PIPE,
                        stderr=output,
                        text=True,
                        timeout=60,
                        check=False,
                    )
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(len(storage_failure_lines(errors.read_text())), lines)

    def test_two_causes_at_once_end_the_process_once(self) -> None:
        for _ in range(5):
            with tempfile.TemporaryDirectory() as name:
                directory = Path(name)
                result = self.run_probe("race", directory, shards=2)
                (line,) = storage_failure_lines(result.stderr)
                if result.returncode == 1:
                    self.assertIn("cause=device", line)
                else:
                    self.assertEqual(result.returncode, 13, result.stderr)
                    self.assertIn("cause=damage", line)
                # Whichever was first.
                self.assertIn(
                    "\nWhat: corrupt data in a sealed segment\n",
                    (directory / DAMAGE_MARKER).read_text(),
                )
                self.assertEqual(crash_reports(directory), [])

    def test_an_end_allocates_nothing(self) -> None:
        for cause, status in (
            ("device", 1),
            ("process", 1),
            ("damage", 13),
            ("stall", 1),
        ):
            with self.subTest(cause=cause), tempfile.TemporaryDirectory() as name:
                directory = Path(name)
                result = self.run_probe(cause, directory, "--inject")
                self.skip_without_injection(result)
                self.assertEqual(
                    result.returncode, status, result.stdout + result.stderr
                )
                self.assertEqual(len(storage_failure_lines(result.stderr)), 1)
                self.assertEqual(crash_reports(directory), [])

    def test_a_closed_standard_error_changes_no_status(self) -> None:
        # A write to a closed pipe raises SIGPIPE, an end the service manager
        # takes as a clean stop and does not restart. Seastar blocks it on
        # every reactor. The device end finds the pipe readerless when it
        # polls and writes nothing; the invariant path writes, fails with
        # EPIPE, and still aborts.
        for scenario, status in (("device", 1), ("invariant", -signal.SIGABRT)):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as name:
                directory = Path(name)
                result = self.run_probe(scenario, directory, "--broken-stderr")
                self.assertEqual(result.returncode, status, result.stdout)
                self.assertEqual(len(crash_reports(directory)), 0 if status == 1 else 1)


if __name__ == "__main__":
    unittest.main()
