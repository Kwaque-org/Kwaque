from __future__ import annotations

import re
import signal
import sys
import unittest
from pathlib import Path

from tests.smoke.broker_test_support import (
    ADMIN_RESERVATION_BYTES,
    REACTOR_BACKEND,
    BrokerProcess,
    assert_clean_shutdown,
    assert_released_pid_file,
    http_get,
    lease_loopback_endpoint,
    log_path,
    reactor_headroom,
    test_directory,
    write_config,
)

# One shard, or two of half each: every shard has the memory its storage
# budget plan needs.
TOTAL_MEMORY_BYTES = 1024 * 1024 * 1024
DIAGNOSTIC_MEMORY_BYTES = 512 * 1024 * 1024
CONFIGURED_MEMORY_METRIC = "kwaque_resource_manager_memory_configured_bytes"


def reactor_arguments(shards: int) -> tuple[str, ...]:
    return (
        f"--reactor-backend={REACTOR_BACKEND}",
        "--max-networking-io-control-blocks=1000",
        f"--smp={shards}",
        "--memory=1G",
        "--overprovisioned",
    )


def configured_memory(exposition: str) -> int:
    values = []
    for line in exposition.splitlines():
        if line.startswith(
            (CONFIGURED_MEMORY_METRIC + "{", CONFIGURED_MEMORY_METRIC + " ")
        ):
            values.append(float(line.rsplit(maxsplit=1)[1]))
    if len(values) != 8:
        raise AssertionError(
            f"expected one aggregated configured-memory sample per workload: {values}"
        )
    total = sum(values)
    if not total.is_integer():
        raise AssertionError(f"configured memory was not integral: {values}")
    return int(total)


class ResourceMemorySmokeTest(unittest.TestCase):
    def test_native_memory_supports_one_and_two_shards(self) -> None:
        binary = Path(sys.argv[1])
        template = Path(sys.argv[2])
        with test_directory() as directory:
            root = Path(directory)
            for shards in (1, 2):
                with self.subTest(shards=shards):
                    endpoint = lease_loopback_endpoint()
                    data_directory = root / f"data-{shards}"
                    config = root / f"kwaque-{shards}.yaml"
                    write_config(template, config, data_directory, endpoint)
                    broker = BrokerProcess(
                        binary,
                        config,
                        log_path(root, f"broker-{shards}.log"),
                        reactor_arguments(shards),
                    )
                    try:
                        broker.wait_until_ready(endpoint)
                        output = broker.output()
                        match = re.search(
                            r"runtime shards=(\d+) "
                            r"minimum_shard_memory_bytes=(\d+|unavailable).*?"
                            r"memory_budget_per_shard_bytes=(\d+)",
                            output,
                        )
                        self.assertIsNotNone(match, output)
                        observed_shards = int(match.group(1))
                        budget_per_shard = int(match.group(3))
                        expected_minimum = TOTAL_MEMORY_BYTES // shards
                        self.assertEqual(observed_shards, shards)
                        synthetic = "allocator_stats=synthetic" in output
                        if synthetic:
                            self.assertEqual(match.group(2), "unavailable")
                            self.assertEqual(budget_per_shard, DIAGNOSTIC_MEMORY_BYTES)
                            self.assertIn(
                                "class_budget_source=explicit_diagnostic_budget", output
                            )
                        else:
                            self.assertIn("allocator_stats=native", output)
                            self.assertEqual(int(match.group(2)), expected_minimum)
                            self.assertEqual(budget_per_shard, expected_minimum)
                        # The plan is the smallest shard's.
                        plan = re.search(
                            r"startup storage plan shard_memory_bytes=(\d+) ",
                            output,
                        )
                        self.assertIsNotNone(plan, output)
                        self.assertEqual(int(plan.group(1)), budget_per_shard)

                        status, content_type, metrics = http_get(endpoint, "/metrics")
                        self.assertEqual(status, 200)
                        self.assertEqual(content_type, "text/plain")
                        self.assertEqual(
                            configured_memory(metrics),
                            shards
                            * (
                                budget_per_shard
                                - reactor_headroom(budget_per_shard, synthetic)
                                - ADMIN_RESERVATION_BYTES
                            ),
                        )

                        output = broker.stop(signal.SIGTERM)
                        assert_clean_shutdown(output)
                        assert_released_pid_file(
                            data_directory / "kwaque.pid", broker.process.pid
                        )
                    finally:
                        broker.kill_if_running()


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
