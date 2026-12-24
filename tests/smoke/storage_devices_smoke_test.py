from __future__ import annotations

import fcntl
import os
import re
import signal
import sys
import unittest
from contextlib import contextmanager
from pathlib import Path
from typing import Callable, Iterator

from tests.smoke.broker_test_support import (
    EXIT_NOT_CONFIGURED,
    EXIT_STORE_DAMAGED,
    EXIT_SUCCESS,
    EXIT_USAGE,
    REACTOR_ARGUMENTS,
    BrokerProcess,
    Endpoint,
    StorageDevice,
    assert_clean_shutdown,
    assert_one_error,
    configure_devices,
    crash_reports,
    http_get,
    initialize_store,
    lease_loopback_endpoint,
    log_path,
    run_broker,
    store_digest,
    test_directory,
    write_config,
)

MOUNT_MARKER = "mounted"

# storage_device_state's values for a device in service and set aside
# (src/base/metric_schema.h); an index no device is configured at has no series.
HEALTHY = (0.0, 1.0)
FAILED = (6.0,)
UNCONFIGURED = ()


@contextmanager
def mode(path: Path, permissions: int) -> Iterator[None]:
    """Holds `path` at `permissions`, as a device refusing the broker would."""
    before = path.stat().st_mode & 0o7777
    path.chmod(permissions)
    try:
        yield
    finally:
        path.chmod(before)


def identities(output: str, *kinds: str) -> list[str]:
    """The lines a command printed of the identities of `kinds`."""
    prefixes = tuple(f"{kind} " for kind in kinds)
    return [line for line in output.splitlines() if line.startswith(prefixes)]


class Store:
    """A broker's data directory, which holds its control record and data, and
    data devices beside it, each under a directory of its own as a mounted one
    is."""

    def __init__(self, root: Path, devices: int, control_role: str = "all") -> None:
        self.root = root
        self.binary = Path(sys.argv[1])
        self.template = Path(sys.argv[2])
        self.data = root / "data"
        self.devices = [StorageDevice(self.data, control_role)]
        for index in range(1, devices):
            self.devices.append(StorageDevice(self.mounted(index)))
        self.starts = 0

    def mounted(self, index: int) -> Path:
        path = self.root / f"mount-{index}" / "device"
        path.mkdir(parents=True)
        return path

    def configure(self) -> tuple[Path, Endpoint]:
        self.starts += 1
        endpoint = lease_loopback_endpoint()
        config = self.root / f"kwaque-{self.starts}.yaml"
        write_config(self.template, config, self.data, endpoint)
        configure_devices(config, self.devices)
        return config, endpoint

    def initialize(self, *arguments: str) -> str:
        return initialize_store(self.binary, self.configure()[0], *arguments).stdout

    def digest(self) -> list[dict[str, str]]:
        return [store_digest(device.path) for device in self.devices]


class StorageDevicesSmokeTest(unittest.TestCase):
    def assert_serves(self, store: Store, states: list[tuple[float, ...]]) -> str:
        """A start that serves with each device in its state, then a clean
        stop; the log."""
        config, endpoint = store.configure()
        broker = BrokerProcess(
            store.binary,
            config,
            log_path(store.root, f"broker-{store.starts}.log"),
            initialize=False,
        )
        try:
            broker.wait_until_ready(endpoint)
            _, _, metrics = http_get(endpoint, "/metrics")
            for index, expected in enumerate(states):
                sample = re.search(
                    rf'(?m)^kwaque_storage_device_state\{{[^}}]*device="{index}"[^}}]*\}} (\S+)$',
                    metrics,
                )
                if not expected:
                    self.assertIsNone(sample, metrics)
                    continue
                self.assertIsNotNone(sample, metrics)
                self.assertIn(float(sample.group(1)), expected, f"device {index}")
            output = broker.stop(signal.SIGTERM, allowed=("storage device set aside",))
            assert_clean_shutdown(output)
            return output
        finally:
            broker.kill_if_running()

    def assert_refused(self, store: Store, *names: str) -> str:
        """A start refused with status 6 and one error for each of `names`, that
        writes nothing to the store."""
        before = store.digest()
        result = run_broker(store.binary, store.configure()[0], *REACTOR_ARGUMENTS)
        self.assertEqual(result.returncode, EXIT_NOT_CONFIGURED, result.stdout)
        for name in names:
            assert_one_error(result.stdout, name)
        self.assertEqual(store.digest(), before)
        return result.stdout

    def test_a_store_of_three_devices_starts_stops_and_gains_a_fourth(self) -> None:
        with test_directory() as directory:
            store = Store(Path(directory), 3)
            made = store.initialize()
            self.assertEqual(
                [line.split()[2] for line in identities(made, "device")],
                [str(device.path) for device in store.devices],
            )
            self.assert_serves(store, [HEALTHY, HEALTHY, HEALTHY, UNCONFIGURED])
            self.assert_serves(store, [HEALTHY, HEALTHY, HEALTHY, UNCONFIGURED])

            fourth = store.mounted(3)
            store.devices.append(StorageDevice(fourth))
            self.assert_refused(
                store,
                f"{fourth} holds no store: run kwaque --initialize-store "
                f"--add-device {fourth}",
            )
            added = store.initialize("--add-device", str(fourth))
            self.assertEqual(
                identities(added, "cluster", "broker", "device")[:-1],
                identities(made, "cluster", "broker", "device"),
            )
            self.assert_serves(store, [HEALTHY] * 4)

            # An addition cut after its identity was published is finished with
            # the identity it holds.
            for path in sorted((fourth / "shards").rglob("*"), reverse=True):
                path.rmdir()
            (fourth / "shards").rmdir()
            self.assert_refused(
                store,
                f"{fourth}: holds an unfinished addition: run kwaque "
                f"--initialize-store --add-device {fourth}",
            )
            again = store.initialize("--add-device", str(fourth))
            self.assertEqual(identities(again, "device"), identities(added, "device"))
            self.assert_serves(store, [HEALTHY] * 4)

    def test_each_refusal_names_its_device(self) -> None:
        with test_directory() as directory:
            store = Store(Path(directory), 3)
            store.initialize()
            first, second = store.devices[1].path, store.devices[2].path

            # A mount that is missing leaves the directory under it, where no
            # lock's file is made.
            store.devices[1] = StorageDevice(first, mount_marker=MOUNT_MARKER)
            for device in (first, second):
                (device / "kwaque.pid").unlink()
            self.assert_refused(store, str(first), str(first / MOUNT_MARKER))
            for device in (first, second):
                self.assertFalse((device / "kwaque.pid").exists())
            (first / MOUNT_MARKER).touch()
            self.assert_serves(store, [HEALTHY] * 3)

            # A root that is missing refuses before any lock is asked for, so
            # one another process holds is not what the start answers.
            away = second.rename(second.with_name("away"))
            with (first / "kwaque.pid").open("r+b") as held:
                fcntl.flock(held, fcntl.LOCK_EX)
                self.assert_refused(
                    store, f"{second}: the storage device root is missing"
                )
            away.rename(second)

            # A root inside another's is one device named twice.
            inside = first / "inside"
            inside.mkdir()
            store.devices[2] = StorageDevice(inside)
            self.assert_refused(store, str(first), str(inside))
            inside.rmdir()
            store.devices[2] = StorageDevice(second)

            # An identity gone from under its shards is damage, whose marker
            # names the file.
            identity = second / "store.meta"
            kept = identity.read_bytes()
            identity.unlink()
            before = store.digest()
            result = run_broker(store.binary, store.configure()[0], *REACTOR_ARGUMENTS)
            self.assertEqual(result.returncode, EXIT_STORE_DAMAGED, result.stdout)
            self.assertEqual(store.digest(), before)
            # Nothing so far was a crash.
            self.assertEqual(crash_reports(store.data), [])
            marker = store.data / ".kwaque-store-damaged"
            for text in (result.stdout, marker.read_text(encoding="utf-8")):
                self.assertIn(f"device=2 path={second} file={identity}", text)
            marker.unlink()
            identity.write_bytes(kept)

            # So is a control record that does not decode.
            control = next(store.data.glob("shards/*/control"))
            kept = control.read_bytes()
            control.write_bytes(kept[:80] + bytes([kept[80] ^ 1]) + kept[81:])
            result = run_broker(store.binary, store.configure()[0], *REACTOR_ARGUMENTS)
            self.assertEqual(result.returncode, EXIT_STORE_DAMAGED, result.stdout)
            for text in (result.stdout, marker.read_text(encoding="utf-8")):
                self.assertIn(f"device=0 path={store.data} file={control}", text)
            marker.unlink()
            control.write_bytes(kept)
            self.assert_serves(store, [HEALTHY] * 3)

    def failures(self, device: Path) -> list[tuple[str, Callable[[], object]]]:
        """Each call of a start's store step that `device` can refuse, and how
        it is made to."""
        shard = next((device / "shards").iterdir())
        return [
            ("root", lambda: mode(device.parent, 0)),
            ("mount_marker", lambda: mode(device, 0o600)),
            ("lock", lambda: mode(device / "kwaque.pid", 0)),
            ("probe", lambda: mode(device, 0o500)),
            ("identity", lambda: mode(device / "store.meta", 0)),
            ("contents", lambda: mode(shard, 0)),
        ]

    @unittest.skipIf(os.geteuid() == 0, "root bypasses directory permissions")
    def test_a_start_sets_aside_a_data_device_that_fails_at_any_call(self) -> None:
        with test_directory() as directory:
            store = Store(Path(directory), 3)
            store.initialize()
            device = store.devices[1].path
            store.devices[1] = StorageDevice(device, mount_marker=MOUNT_MARKER)
            (device / MOUNT_MARKER).touch()
            for call, failing in self.failures(device):
                with self.subTest(call=call):
                    (device / "kwaque.pid").touch()
                    before = store.digest()
                    with failing():
                        output = self.assert_serves(
                            store, [HEALTHY, FAILED, HEALTHY, UNCONFIGURED]
                        )
                    self.assertRegex(
                        output,
                        rf"storage device set aside device=1 path={device} "
                        rf"cause=permission call={call}",
                    )
                    self.assertEqual(store_digest(device), before[1])
            # The next start tries it again.
            self.assert_serves(store, [HEALTHY, HEALTHY, HEALTHY, UNCONFIGURED])

    @unittest.skipIf(os.geteuid() == 0, "root bypasses directory permissions")
    def test_a_device_the_broker_cannot_do_without_refuses_the_start(self) -> None:
        """Permission is the operator's to grant: status 6, naming the device,
        for the last data device and for the control device."""
        with test_directory() as directory:
            store = Store(Path(directory), 2, control_role="wal_control")
            store.initialize()
            device = store.devices[1].path
            store.devices[1] = StorageDevice(device, mount_marker=MOUNT_MARKER)
            (device / MOUNT_MARKER).touch()
            for call, failing in self.failures(device):
                with self.subTest(device="last data device", call=call):
                    (device / "kwaque.pid").touch()
                    with failing():
                        output = self.refused_for_permission(store)
                    self.assertIn(str(device), output)
            for call, failing in self.failures(store.data)[4:]:
                with self.subTest(device="control device", call=call):
                    with failing():
                        output = self.refused_for_permission(store)
                    self.assertIn(str(store.data), output)

    def refused_for_permission(self, store: Store) -> str:
        result = run_broker(store.binary, store.configure()[0], *REACTOR_ARGUMENTS)
        self.assertEqual(result.returncode, EXIT_NOT_CONFIGURED, result.stdout)
        assert_one_error(result.stdout, "permission denied")
        return result.stdout

    def test_a_refused_command_leaves_nothing_it_made(self) -> None:
        with test_directory() as directory:
            store = Store(Path(directory), 1)
            store.data = store.root / "new" / "data"
            store.devices = [
                StorageDevice(store.data, "all"),
                StorageDevice(store.root / "other" / "device"),
                StorageDevice(store.root / "unmounted", mount_marker=MOUNT_MARKER),
            ]
            refused = run_broker(
                store.binary,
                store.configure()[0],
                "--initialize-store",
                *REACTOR_ARGUMENTS,
            )
            self.assertEqual(refused.returncode, EXIT_NOT_CONFIGURED, refused.stdout)
            self.assertIn(str(store.root / "unmounted"), refused.stdout)
            for made in ("new", "other", "unmounted"):
                self.assertFalse((store.root / made).exists(), made)

            # Its arguments are read before it makes or locks anything.
            store.devices = store.devices[:2]
            for arguments, status, expected in (
                (("--cluster-id", "typo"), EXIT_USAGE, "--cluster-id"),
                (("--add-device", "/elsewhere"), EXIT_NOT_CONFIGURED, "/elsewhere"),
            ):
                refused = run_broker(
                    store.binary,
                    store.configure()[0],
                    "--initialize-store",
                    *arguments,
                    *REACTOR_ARGUMENTS,
                )
                self.assertEqual(refused.returncode, status, refused.stdout)
                self.assertIn(expected, refused.stdout)
                self.assertNotIn("startup stage=", refused.stdout)
                self.assertFalse((store.root / "new").exists())

            made = run_broker(
                store.binary,
                store.configure()[0],
                "--initialize-store",
                *REACTOR_ARGUMENTS,
            )
            self.assertEqual(made.returncode, EXIT_SUCCESS, made.stdout)

    @unittest.skipIf(os.geteuid() == 0, "root bypasses directory permissions")
    def test_a_command_refused_a_root_says_so_as_a_start_would(self) -> None:
        """A device root an initialization cannot make, under a parent it may
        not write, refuses it with status 6 naming the device, as a start
        refused that root is, and leaves nothing it made."""
        with test_directory() as directory:
            store = Store(Path(directory), 1)
            store.data = store.root / "new" / "data"
            locked = store.root / "locked"
            locked.mkdir()
            device = locked / "device"
            store.devices = [StorageDevice(store.data, "all"), StorageDevice(device)]
            with mode(locked, 0o500):
                refused = run_broker(
                    store.binary,
                    store.configure()[0],
                    "--initialize-store",
                    *REACTOR_ARGUMENTS,
                )
            self.assertEqual(refused.returncode, EXIT_NOT_CONFIGURED, refused.stdout)
            self.assertRegex(
                refused.stdout,
                rf"{re.escape(str(device))}: the storage device root cannot be "
                r"read \([^)]*\): give the broker's user access to it",
            )
            self.assertFalse(device.exists())
            self.assertFalse((store.root / "new").exists())


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
