from __future__ import annotations

import os
import re
import sys
import tempfile
import unittest
from pathlib import Path

from tests.smoke.broker_test_support import (
    EXIT_NOT_CONFIGURED,
    REACTOR_ARGUMENTS,
    TEST_JOURNAL_FILE_BYTES,
    TEST_JOURNAL_FILES,
    initialize_store,
    lease_loopback_endpoint,
    run_broker,
    set_metadata,
    store_digest,
    write_config,
)

GIB = 1024 * 1024 * 1024
# The largest WAL a shard may keep: 64 files of 1 GiB.
LARGEST_FILE = GIB
LARGEST_COUNT = 64
# The largest metadata.journal_file_bytes the configuration accepts.
LARGEST_JOURNAL_FILE = 256 * 1024 * 1024
# The least space a filesystem keeps free of promises.
FLOOR_LEAST = GIB


def reactor_arguments(shards: int) -> tuple[str, ...]:
    """The tests' reactor arguments at `shards` shards of 512 MiB each."""
    kept = tuple(
        argument
        for argument in REACTOR_ARGUMENTS
        if not argument.startswith(("--smp=", "--memory="))
    )
    return (*kept, f"--smp={shards}", f"--memory={shards * 512}M")


def ceiling_shards(directory: Path, each: int) -> int | None:
    """The fewest shards, at most eight, whose `each` bytes do not fit what the
    filesystem of `directory` has available above its floor."""
    found = os.statvfs(directory)
    available = found.f_bavail * found.f_frsize
    capacity = found.f_blocks * found.f_frsize
    floor = max(capacity // 100, FLOOR_LEAST)
    for shards in range(1, 9):
        if shards * each + floor > available:
            return shards
    return None


def small_filesystem(each: int = LARGEST_FILE * LARGEST_COUNT) -> tuple[Path, int]:
    """Where `each` bytes for each of eight shards do not fit, their largest
    WAL's, and for how few shards they do not: the tests' own filesystem, or the
    host's shared memory where that is too large. A developer's broker takes
    either."""
    for directory in (Path(os.environ.get("TEST_TMPDIR", "/tmp")), Path("/dev/shm")):
        if os.access(directory, os.W_OK):
            shards = ceiling_shards(directory, each)
            if shards is not None:
                return directory, shards
    raise unittest.SkipTest("every filesystem here holds the largest WAL of 8 shards")


def largest_wal(config: Path) -> None:
    contents = config.read_text(encoding="utf-8")
    contents, count = re.subn(
        r"(?m)^(\s*)wal_file_bytes:\s*\d+\s*$",
        rf"\g<1>wal_file_bytes: {LARGEST_FILE}\n\g<1>wal_retained_files: "
        rf"{LARGEST_COUNT}",
        contents,
    )
    if count != 1:
        raise AssertionError(f"unable to size the WAL of {config}")
    config.write_text(contents, encoding="utf-8")


class WalCeilingSmokeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.binary = Path(sys.argv[1])
        self.template = Path(sys.argv[2])

    def configured(self, root: Path, largest: bool) -> tuple[Path, Path]:
        data_directory = root / "data"
        data_directory.mkdir(exist_ok=True)
        config = root / ("largest.yaml" if largest else "kwaque.yaml")
        write_config(self.template, config, data_directory, lease_loopback_endpoint())
        if largest:
            largest_wal(config)
        return data_directory, config

    def assert_refused(self, output: str, data_directory: Path) -> None:
        self.assertIn("the control device is too small for the store", output)
        self.assertIn(f"{data_directory}: the WAL's files and control", output)
        self.assertRegex(output, r"need \d+ bytes with the space kept free")
        self.assertRegex(
            output, r"and \d+ bytes are available beside the \d+ their files"
        )

    def test_a_first_start_refuses_a_control_device_too_small_for_the_wal(
        self,
    ) -> None:
        """A store initialized with a WAL that fits, started with one that
        does not, is refused with status 6 before the start fills anything."""
        small, shards = small_filesystem()
        with tempfile.TemporaryDirectory(dir=small) as directory:
            root = Path(directory)
            data_directory, config = self.configured(root, False)
            arguments = reactor_arguments(shards)
            initialize_store(self.binary, config, reactor_arguments=arguments)
            before = store_digest(data_directory)
            _, largest = self.configured(root, True)
            result = run_broker(self.binary, largest, *arguments, timeout=120.0)
            self.assertEqual(result.returncode, EXIT_NOT_CONFIGURED, result.stdout)
            self.assert_refused(result.stdout, data_directory)
            self.assertNotIn("startup stage=storage state=", result.stdout)
            # Its journals are made: a key of theirs would change nothing.
            self.assertNotIn(
                "lower storage.wal_file_bytes or storage.wal_retained_files, metadata",
                result.stdout,
            )
            self.assertEqual(store_digest(data_directory), before)

    def test_initialization_refuses_a_control_device_too_small_for_the_wal(
        self,
    ) -> None:
        small, shards = small_filesystem()
        with tempfile.TemporaryDirectory(dir=small) as directory:
            root = Path(directory)
            data_directory, config = self.configured(root, True)
            result = run_broker(
                self.binary,
                config,
                "--initialize-store",
                *reactor_arguments(shards),
                timeout=120.0,
            )
            self.assertEqual(result.returncode, EXIT_NOT_CONFIGURED, result.stdout)
            self.assert_refused(result.stdout, data_directory)
            self.assertFalse((data_directory / "store.meta").exists())
            self.assertFalse((data_directory / "shards").exists())

    def test_the_journals_an_initialization_still_makes_have_to_fit(self) -> None:
        """A store that is whole but for its metadata journals: finishing it is
        refused where they do not fit, before one of them is made, and whatever
        an earlier try left there counts as room."""
        small, shards = small_filesystem(LARGEST_JOURNAL_FILE * LARGEST_COUNT)
        with tempfile.TemporaryDirectory(dir=small) as directory:
            root = Path(directory)
            data_directory, config = self.configured(root, False)
            arguments = reactor_arguments(shards)
            initialize_store(self.binary, config, reactor_arguments=arguments)
            for journal in data_directory.glob("shards/*/metadata"):
                with (journal / "journal-00").open("r+b") as file:
                    file.write(bytes(4096))
            before = store_digest(data_directory)
            largest = root / "largest.yaml"
            largest.write_text(config.read_text(encoding="utf-8"), encoding="utf-8")
            set_metadata(
                largest,
                journal_file_bytes=LARGEST_JOURNAL_FILE,
                journal_retained_files=LARGEST_COUNT,
            )
            result = run_broker(
                self.binary, largest, "--initialize-store", *arguments, timeout=120.0
            )
            self.assertEqual(result.returncode, EXIT_NOT_CONFIGURED, result.stdout)
            self.assert_refused(result.stdout, data_directory)
            self.assertIn(f"and the metadata journals of {shards} need", result.stdout)
            held = re.search(r"beside the (\d+) their files", result.stdout)
            self.assertIsNotNone(held)
            self.assertGreaterEqual(
                int(held.group(1)),
                shards * TEST_JOURNAL_FILES * TEST_JOURNAL_FILE_BYTES,
            )
            self.assertEqual(store_digest(data_directory), before)
            finished = initialize_store(
                self.binary, config, reactor_arguments=arguments
            )
            self.assertIn("store initialized\n", finished.stdout)

            # They count for a store that is not made yet too: nothing of it is.
            fresh = root / "fresh"
            fresh.mkdir()
            contents = largest.read_text(encoding="utf-8")
            largest.write_text(
                contents.replace(f'"{data_directory}"', f'"{fresh}"'), encoding="utf-8"
            )
            result = run_broker(
                self.binary, largest, "--initialize-store", *arguments, timeout=120.0
            )
            self.assertEqual(result.returncode, EXIT_NOT_CONFIGURED, result.stdout)
            self.assert_refused(result.stdout, fresh)
            self.assertFalse((fresh / "store.meta").exists())


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
