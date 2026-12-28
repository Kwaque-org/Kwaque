from __future__ import annotations

import signal
import sys
import unittest
from pathlib import Path

from tests.smoke.broker_test_support import (
    BrokerProcess,
    EXIT_STORE_DAMAGED,
    REACTOR_ARGUMENTS,
    assert_clean_shutdown,
    assert_one_error,
    engine_digest,
    lease_loopback_endpoint,
    log_path,
    run_broker,
    test_directory,
    write_config,
)

MARKER_TEXT = (
    "The store is damaged. Every start of this broker refuses with exit status 13\n"
    "while this file exists.\n\nWhat: corrupt data in a sealed segment\n"
)


class DamageMarkerSmokeTest(unittest.TestCase):
    def test_a_damaged_store_refuses_every_start_until_the_marker_is_removed(
        self,
    ) -> None:
        binary = Path(sys.argv[1])
        template = Path(sys.argv[2])
        with test_directory() as directory:
            root = Path(directory)
            data_directory = root / "data"
            data_directory.mkdir()
            marker = data_directory / ".kwaque-store-damaged"
            marker.write_text(MARKER_TEXT, encoding="utf-8")
            endpoint = lease_loopback_endpoint()
            config = root / "kwaque.yaml"
            write_config(template, config, data_directory, endpoint)

            # Whoever starts it, by hand or a supervisor that ignores exit
            # statuses, meets the same refusal.
            for _ in range(2):
                result = run_broker(binary, config, *REACTOR_ARGUMENTS)
                self.assertEqual(result.returncode, EXIT_STORE_DAMAGED, result.stdout)
                assert_one_error(result.stdout, f"the store is damaged: {marker}")
                self.assertIn("It reads:\n" + MARKER_TEXT, result.stdout)
                # Refused after the PID-file lock and before crash tracking:
                # the start is not counted and leaves no crash report.
                self.assertIn("startup stage=pid_file state=ready", result.stdout)
                self.assertNotIn("startup stage=crash_tracking", result.stdout)
                self.assertFalse((data_directory / ".kwaque-crash-loop").exists())
                self.assertFalse((data_directory / "crash_reports").exists())
                self.assertFalse((data_directory / "kwaque.pid").exists())
                self.assertEqual(marker.read_text(encoding="utf-8"), MARKER_TEXT)

            # Only the operator removes it; then the broker starts.
            marker.unlink()
            broker = BrokerProcess(binary, config, log_path(root, "broker.log"))
            try:
                broker.wait_until_ready(endpoint)
                output = broker.stop(signal.SIGTERM)
                assert_clean_shutdown(output)
                self.assertIn("startup stage=damage_marker state=absent", output)
            finally:
                broker.kill_if_running()

    def test_a_restart_verdict_nothing_decides_ends_with_the_marker(self) -> None:
        """A decision record the control never handed out is damage: the start
        ends with status 13, the marker names the record, and no byte that an
        engine keeps changes."""
        binary = Path(sys.argv[1])
        template = Path(sys.argv[2])
        with test_directory() as directory:
            root = Path(directory)
            data_directory = root / "data"
            endpoint = lease_loopback_endpoint()
            config = root / "kwaque.yaml"
            write_config(template, config, data_directory, endpoint)
            # A first start leaves a store a restart reads.
            broker = BrokerProcess(binary, config, log_path(root, "first.log"))
            try:
                broker.wait_until_ready(endpoint)
                assert_clean_shutdown(broker.stop(signal.SIGTERM))
            finally:
                broker.kill_if_running()
            decisions = next(data_directory.glob("shards/*/decisions"))
            (decisions / "0000000000000001.meta").write_bytes(b"\x00" * 4096)
            before = engine_digest(data_directory)

            result = run_broker(binary, config, *REACTOR_ARGUMENTS)
            self.assertEqual(result.returncode, EXIT_STORE_DAMAGED, result.stdout)
            self.assertIn(
                "storage start refused shard=0 reason=store content", result.stdout
            )
            self.assertIn("decision=0000000000000001", result.stdout)
            marker = data_directory / ".kwaque-store-damaged"
            self.assertIn(
                "decision=0000000000000001", marker.read_text(encoding="utf-8")
            )
            # Damage is the operator's, not a crash: no report is written in
            # the recorder's prepared placeholder. Nothing was deleted.
            reports = [
                path
                for path in data_directory.glob("crash_reports/*.crash")
                if path.stat().st_size != 0
            ]
            self.assertEqual(reports, [])
            self.assertEqual(engine_digest(data_directory), before)

            # The marker refuses the next start before it reads anything.
            again = run_broker(binary, config, *REACTOR_ARGUMENTS)
            self.assertEqual(again.returncode, EXIT_STORE_DAMAGED, again.stdout)
            self.assertNotIn("storage start refused", again.stdout)

    def test_a_marker_that_cannot_be_written_is_told_and_the_status_stands(
        self,
    ) -> None:
        """Whichever step of a start finds the damage, a marker it cannot write
        is one error line naming the step, and the start still ends with status
        13."""
        binary = Path(sys.argv[1])
        template = Path(sys.argv[2])
        with test_directory() as directory:
            root = Path(directory)
            data_directory = root / "data"
            endpoint = lease_loopback_endpoint()
            config = root / "kwaque.yaml"
            write_config(template, config, data_directory, endpoint)
            broker = BrokerProcess(binary, config, log_path(root, "unmarked.log"))
            try:
                broker.wait_until_ready(endpoint)
                assert_clean_shutdown(broker.stop(signal.SIGTERM))
            finally:
                broker.kill_if_running()
            # Names no file, so no marker is found and none can be made there.
            marker = data_directory / ".kwaque-store-damaged"
            marker.symlink_to(root / "nowhere")
            decisions = next(data_directory.glob("shards/*/decisions"))
            record = decisions / "0000000000000001.meta"
            identity = data_directory / "store.meta"
            kept = identity.read_bytes()
            for found_by, damage in (
                ("the engines", lambda: record.write_bytes(b"\x00" * 4096)),
                ("the store step", lambda: identity.write_bytes(kept[:64])),
            ):
                with self.subTest(found_by=found_by):
                    damage()
                    result = run_broker(binary, config, *REACTOR_ARGUMENTS)
                    self.assertEqual(
                        result.returncode, EXIT_STORE_DAMAGED, result.stdout
                    )
                    self.assertIn(
                        "damage marker not written step=open_existing errno=2",
                        result.stdout,
                    )
                    self.assertIn("the store is damaged: ", result.stdout)
                    self.assertFalse(marker.exists())


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
