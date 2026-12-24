from __future__ import annotations

import re
import signal
import sys
import unittest
from pathlib import Path

from tests.smoke.broker_test_support import (
    EXIT_NOT_CONFIGURED,
    REACTOR_ARGUMENTS,
    REACTOR_BACKEND,
    BrokerProcess,
    assert_clean_shutdown,
    assert_one_error,
    lease_loopback_endpoint,
    log_path,
    run_broker,
    test_directory,
    write_config,
)

MEBIBYTE = 1024 * 1024
SMALL_SHARD_BYTES = 132 * MEBIBYTE
RECOMMENDED_SHARD_BYTES = 1024 * MEBIBYTE
# The least shard memory whose plan holds at the defaults under the native
# allocator's charge: the storage plan test's floor.
NATIVE_FLOOR_BYTES = 180 * MEBIBYTE
# Seastar gives a shard its memory in whole 2 MiB.
SHARD_MEMORY_GRANULE = 2 * MEBIBYTE
DIAGNOSTIC_PATTERN = r"(?m)^(\s*diagnostic_memory_per_shard_bytes:)\s*\d+\s*$"
REFUSAL_PATTERN = (
    r"workload class (\w+) cannot give (.+?): it needs (\d+) (\w+) "
    r"and has (\d+), (\d+) short; shard memory (\d+) bytes below required "
    r"(\d+) bytes \((\d+) MiB\); open-file soft limit (\d+)"
)


def with_shard_memory(template: Path, output: Path, memory: int) -> Path:
    """The template with its diagnostic shard memory, which a system-allocator
    build plans with, set to `memory`."""
    contents, count = re.subn(
        DIAGNOSTIC_PATTERN, rf"\g<1> {memory}", template.read_text(encoding="utf-8")
    )
    if count != 1:
        raise AssertionError("development template must name one diagnostic budget")
    output.write_text(contents, encoding="utf-8")
    return output


def reactor_arguments(memory: int) -> tuple[str, ...]:
    return (
        f"--reactor-backend={REACTOR_BACKEND}",
        "--max-networking-io-control-blocks=1000",
        "--smp=1",
        f"--memory={memory}",
        "--overprovisioned",
    )


class StoragePlanSmokeTest(unittest.TestCase):
    def test_a_shard_below_its_plan_is_refused_naming_the_memory_required(
        self,
    ) -> None:
        binary = Path(sys.argv[1])
        template = Path(sys.argv[2])
        with test_directory() as directory:
            root = Path(directory)
            config = root / "small.yaml"
            write_config(
                with_shard_memory(
                    template, root / "small-template.yaml", SMALL_SHARD_BYTES
                ),
                config,
                root / "data",
                lease_loopback_endpoint(),
            )
            # The plan is refused before any store is opened.
            (root / "data").mkdir()
            result = run_broker(
                binary, config, *reactor_arguments(SMALL_SHARD_BYTES), cwd=root
            )
            # The host or the configuration must change first.
            self.assertEqual(result.returncode, EXIT_NOT_CONFIGURED, result.stdout)
            assert_one_error(result.stdout, "the storage budget plan does not hold")
            error = next(
                line
                for line in result.stdout.splitlines()
                if "the storage budget plan does not hold" in line
            )
            match = re.search(REFUSAL_PATTERN, error)
            self.assertIsNotNone(match, error)
            self.assertEqual(match.group(1), "foreground_protocol")
            self.assertEqual(
                int(match.group(3)) - int(match.group(5)), int(match.group(6))
            )
            self.assertEqual(int(match.group(7)), SMALL_SHARD_BYTES)
            # The least memory whose plan holds, one a shard can be given.
            required = int(match.group(8))
            self.assertGreater(required, SMALL_SHARD_BYTES)
            self.assertEqual(required % SHARD_MEMORY_GRANULE, 0)
            self.assertEqual(int(match.group(9)) * MEBIBYTE, required)
            if "allocator_stats=native" in result.stdout:
                self.assertEqual(required, NATIVE_FLOOR_BYTES)
            self.assertNotIn("startup stage=admin state=ready", result.stdout)

            # A start at exactly the memory named holds.
            endpoint = lease_loopback_endpoint()
            config = root / "required.yaml"
            write_config(
                with_shard_memory(template, root / "required-template.yaml", required),
                config,
                root / "required-data",
                endpoint,
            )
            broker = BrokerProcess(
                binary,
                config,
                log_path(root, "required.log"),
                reactor_arguments(required),
            )
            try:
                broker.wait_until_ready(endpoint)
                plan = re.search(
                    r"startup storage plan shard_memory_bytes=(\d+) ",
                    broker.output(),
                )
                self.assertIsNotNone(plan, broker.output())
                self.assertEqual(int(plan.group(1)), required)
                assert_clean_shutdown(broker.stop(signal.SIGTERM))
            finally:
                broker.kill_if_running()

    def test_a_shard_below_one_gibibyte_starts_with_a_warning(self) -> None:
        binary = Path(sys.argv[1])
        template = Path(sys.argv[2])
        with test_directory() as directory:
            root = Path(directory)
            endpoint = lease_loopback_endpoint()
            config = root / "kwaque.yaml"
            write_config(template, config, root / "data", endpoint)
            broker = BrokerProcess(
                binary, config, log_path(root, "broker.log"), REACTOR_ARGUMENTS
            )
            try:
                broker.wait_until_ready(endpoint)
                output = broker.output()
                self.assertIn(
                    "per-shard memory is below the recommended "
                    f"{RECOMMENDED_SHARD_BYTES} bytes",
                    output,
                )
                plan = re.search(
                    r"startup storage plan shard_memory_bytes=(\d+) "
                    r"recommended_shard_memory_bytes=(\d+)",
                    output,
                )
                self.assertIsNotNone(plan, output)
                self.assertLess(int(plan.group(1)), RECOMMENDED_SHARD_BYTES)
                self.assertEqual(int(plan.group(2)), RECOMMENDED_SHARD_BYTES)
                output = broker.stop(signal.SIGTERM)
                assert_clean_shutdown(output)
            finally:
                broker.kill_if_running()


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
