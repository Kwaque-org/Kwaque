from __future__ import annotations

import os
import re
import signal
import socket
import sys
import time
import unittest
from pathlib import Path

from tests.smoke.broker_test_support import (
    BrokerProcess,
    assert_clean_shutdown,
    initialize_store,
    lease_loopback_endpoint,
    log_path,
    test_directory,
    write_config,
)

# Every step a broker's stop runs, as the log names each when it begins: the
# early notification, the start report joined, then the lifecycle's steps in
# the reverse of their start, then the crash bookkeeping.
STOP_ORDER = (
    "readiness",
    "runtime_abort",
    "admission",
    "start_report",
    "services",
    "space",
    "storage",
    "journal",
    "store",
    "stall_judge",
    "admin",
    "runtime_environment",
    "resource_registry",
    "data_directory",
    "crash_recorder",
    "restart_tracker",
)


class NotifySocket:
    """A datagram socket standing in for the service manager."""

    def __init__(self) -> None:
        self.name = f"@kwaque-smoke-notify-{os.getpid()}-{time.monotonic_ns()}"
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.socket.bind("\0" + self.name[1:])
        self.socket.setblocking(False)
        self.states: list[str] = []

    def close(self) -> None:
        self.socket.close()

    def drain(self) -> list[str]:
        while True:
            try:
                self.states.append(self.socket.recv(4096).decode("utf-8"))
            except BlockingIOError:
                return self.states

    def wait_for(self, state: str, timeout: float = 30.0) -> list[str]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if state in self.drain():
                return self.states
            time.sleep(0.05)
        raise AssertionError(f"the service manager never got {state!r}: {self.states}")


class ServiceManagerSmokeTest(unittest.TestCase):
    def test_start_report_and_stop_order(self) -> None:
        """The service manager hears each step, READY=1 and STOPPING=1, and the
        stop runs its early notification before every step, in order."""
        binary = Path(sys.argv[1])
        template = Path(sys.argv[2])
        manager = NotifySocket()
        self.addCleanup(manager.close)
        endpoint = lease_loopback_endpoint()
        with test_directory() as directory:
            root = Path(directory)
            config = root / "kwaque.yaml"
            write_config(template, config, root / "data", endpoint)
            environment = dict(os.environ)
            environment["NOTIFY_SOCKET"] = manager.name
            # The operator command that makes the store reports nothing.
            initialize_store(binary, config, environment=environment)
            self.assertEqual(manager.drain(), [])
            broker = BrokerProcess(
                binary,
                config,
                log_path(root, "service-manager.log"),
                environment=environment,
                initialize=False,
            )
            try:
                broker.wait_until_ready(endpoint)
                states = manager.wait_for("READY=1\nSTATUS=serving")
                steps = [s for s in states if s.startswith("STATUS=")]
                self.assertEqual(
                    steps,
                    [
                        "STATUS=stall_judge",
                        "STATUS=store",
                        "STATUS=journal",
                        "STATUS=storage",
                        "STATUS=space",
                    ],
                )
                self.assertEqual(states[-1], "READY=1\nSTATUS=serving")
                output = broker.stop(signal.SIGTERM)
                assert_clean_shutdown(output)
                states = manager.wait_for("STOPPING=1")
                self.assertEqual(states.count("STOPPING=1"), 1)
                self.assertEqual(states[-1], "STOPPING=1")
                order = re.findall(r"Shutting down: ([a-z_]+)", output)
                self.assertEqual(tuple(order), STOP_ORDER)
            finally:
                broker.kill_if_running()


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
