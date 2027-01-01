from __future__ import annotations

import re
import shutil
import signal
import sys
import unittest
from pathlib import Path

from tests.smoke.broker_test_support import (
    DAMAGE_MARKER,
    EXIT_NOT_CONFIGURED,
    EXIT_STORE_DAMAGED,
    EXIT_SUCCESS,
    REACTOR_BACKEND,
    BrokerProcess,
    Endpoint,
    assert_clean_shutdown,
    crash_reports,
    http_get,
    initialize_store,
    lease_loopback_endpoint,
    log_path,
    run_broker,
    set_metadata,
    store_digest,
    test_directory,
    write_config,
)

SHARDS = 2
REACTOR_ARGUMENTS = (
    f"--reactor-backend={REACTOR_BACKEND}",
    "--max-networking-io-control-blocks=1000",
    f"--smp={SHARDS}",
    f"--memory={512 * SHARDS}M",
    "--overprovisioned",
)

BLOCK = 4096
JOURNAL_FILES = 4
JOURNAL_FILE_BYTES = 4 * 1024 * 1024
RING_SIZE = 8
# A file's last blocks, which each start and each quiet second write over.
FOOTERS = 3


class Store:
    """One store on two shards, whose metadata journals are short."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.binary = Path(sys.argv[1])
        self.template = Path(sys.argv[2])
        self.data = root / "data"
        self.starts = 0

    def configure(
        self, ring_size: int = RING_SIZE, file_bytes: int = JOURNAL_FILE_BYTES
    ) -> tuple[Path, Endpoint]:
        self.starts += 1
        endpoint = lease_loopback_endpoint()
        config = self.root / f"kwaque-{self.starts}.yaml"
        write_config(self.template, config, self.data, endpoint)
        set_metadata(
            config,
            ring_size=ring_size,
            journal_file_bytes=file_bytes,
            journal_retained_files=JOURNAL_FILES,
        )
        return config, endpoint

    def initialize(self) -> str:
        return initialize_store(
            self.binary, self.configure()[0], reactor_arguments=REACTOR_ARGUMENTS
        ).stdout

    def broker(self) -> tuple[BrokerProcess, Endpoint]:
        config, endpoint = self.configure()
        return (
            BrokerProcess(
                self.binary,
                config,
                log_path(self.root, f"broker-{self.starts}.log"),
                reactor_arguments=REACTOR_ARGUMENTS,
                initialize=False,
            ),
            endpoint,
        )

    def journal(self, shard: int) -> Path:
        return self.data / "shards" / f"{shard:08x}" / "metadata"

    def bytes(self, shard: int) -> dict[str, bytes]:
        """Each file of a shard's journal without its footers."""
        return {
            path.name: path.read_bytes()[: -FOOTERS * BLOCK]
            for path in sorted(self.journal(shard).iterdir())
        }

    def written(self, shard: int, before: dict[str, bytes]) -> list[tuple[str, int]]:
        """The blocks of its journal that are not as they were; each was zeros."""
        after = self.bytes(shard)
        if after.keys() != before.keys():
            raise AssertionError(f"{sorted(before)} became {sorted(after)}")
        blocks = []
        for name, was in before.items():
            if after[name] == was:
                continue
            for at in range(0, len(was), BLOCK):
                if after[name][at : at + BLOCK] == was[at : at + BLOCK]:
                    continue
                if any(was[at : at + BLOCK]):
                    raise AssertionError(f"{name} was written over at {at}")
                blocks.append((name, at))
        return blocks

    def flip(self, shard: int, position: int) -> None:
        path = self.journal(shard) / "journal-00"
        with path.open("r+b") as file:
            file.seek(position)
            byte = file.read(1)
            file.seek(position)
            file.write(bytes([byte[0] ^ 1]))


class MetadataJournalSmokeTest(unittest.TestCase):
    def run_and_stop(self, store: Store) -> tuple[str, str]:
        """A start that serves and a clean stop: its log, and its metrics."""
        broker, endpoint = store.broker()
        try:
            broker.wait_until_ready(endpoint)
            _, _, metrics = http_get(endpoint, "/metrics")
            output = broker.stop(signal.SIGTERM)
            assert_clean_shutdown(output)
            return output, metrics
        finally:
            broker.kill_if_running()

    def refused(
        self, store: Store, status: int, *arguments: str, ring_size: int = RING_SIZE
    ) -> str:
        """A start, or a command, that is refused and changes nothing."""
        before = store_digest(store.data)
        result = run_broker(
            store.binary,
            store.configure(ring_size)[0],
            *arguments,
            *REACTOR_ARGUMENTS,
        )
        self.assertEqual(result.returncode, status, result.stdout)
        self.assertEqual(store_digest(store.data), before)
        self.assertEqual(crash_reports(store.data), [])
        return result.stdout

    def damaged(self, store: Store, *said: str) -> None:
        """A start that finds a journal damaged marks the store, and after it
        neither a start nor an initialization touches it."""
        output = self.refused(store, EXIT_STORE_DAMAGED)
        marker = store.data / DAMAGE_MARKER
        text = marker.read_text(encoding="utf-8")
        for one in said:
            self.assertIn(one, output)
            self.assertIn(one, text)
        self.assertIn("metadata journal is read once more", output)
        # Whatever the other shard was at, its journal was closed first.
        for shard in range(SHARDS):
            self.assertIn(f"metadata_journal_closed shard={shard}", output)
        for arguments in ((), ("--initialize-store",)):
            again = self.refused(store, EXIT_STORE_DAMAGED, *arguments)
            self.assertIn(str(marker), again)

    def assert_ordered(self, output: str, *expected: str) -> None:
        at = 0
        for one in expected:
            at = output.find(one, at)
            self.assertGreaterEqual(at, 0, f"{one!r} is not in order:\n{output}")

    def test_the_journals_serve_between_the_store_and_the_engines(self) -> None:
        with test_directory() as directory:
            store = Store(Path(directory))
            made = run_broker(
                store.binary,
                store.configure()[0],
                "--initialize-store",
                *REACTOR_ARGUMENTS,
            )
            self.assertEqual(made.returncode, EXIT_SUCCESS, made.stdout)
            self.assertIn("store initialized\n", made.stdout)
            # Each journal is read back once it is made, and none serves.
            for shard in range(SHARDS):
                self.assert_ordered(
                    made.stdout,
                    f"metadata_journal_made shard={shard} ",
                    f"metadata_journal_read shard={shard} ",
                )
            self.assertNotIn("metadata_journal_start", made.stdout)
            self.assertIn("startup stage=space state=skipped", made.stdout)
            made = [store.bytes(shard) for shard in range(SHARDS)]
            digest = store_digest(store.data)
            self.assertIn("store already initialized\n", store.initialize())
            self.assertEqual(store_digest(store.data), digest)

            for start in range(2):
                output, metrics = self.run_and_stop(store)
                self.assert_ordered(
                    output,
                    "startup stage=store state=ready",
                    "metadata_journal_read shard=",
                    "metadata_journal_start shard=",
                    "startup stage=journal state=ready",
                    "engine_start shard=",
                    "startup stage=storage state=ready",
                    "Shutting down: storage",
                    "Shutdown completed: storage",
                    "Shutting down: journal",
                    "metadata_journal_closed shard=",
                    "Shutdown completed: journal",
                    "Shutting down: store",
                )
                for shard in range(SHARDS):
                    self.assertRegex(
                        output,
                        rf"metadata_journal_read shard={shard} files=1 .* "
                        rf"groups={RING_SIZE // SHARDS + 1} .*"
                        rf"start_number={start + 1} ",
                    )
                    # Beside footers, no more than the shard's own command as it
                    # stopped, which keeps the time that it served.
                    self.assertLessEqual(
                        len(store.written(shard, made[shard])), start + 1
                    )
                self.assertRegex(metrics, r"kwaque_metadata_journal_files\S* 2")
                self.assertRegex(metrics, r"kwaque_metadata_journal_damaged_spans\S* 0")

    def test_an_initialization_that_was_cut_is_finished_and_not_started_on(
        self,
    ) -> None:
        with test_directory() as directory:
            store = Store(Path(directory))
            store.initialize()
            # As one that ended before shard 1's journal had its header.
            with (store.journal(1) / "journal-00").open("r+b") as file:
                file.write(bytes(BLOCK))
            kept = store.bytes(0)
            output = self.refused(store, EXIT_NOT_CONFIGURED)
            self.assertIn("shard=1 reason=unfinished initialization", output)
            self.assertIn("--initialize-store", output)
            # What is there says which ring it was begun with.
            output = self.refused(
                store,
                EXIT_NOT_CONFIGURED,
                "--initialize-store",
                ring_size=2 * RING_SIZE,
            )
            self.assertIn(f"made with a ring of {RING_SIZE} vnodes", output)
            self.assertIn(f"metadata.ring_size is {2 * RING_SIZE}", output)

            self.assertIn("store initialized\n", store.initialize())
            self.assertEqual(store.written(0, kept), [])
            self.run_and_stop(store)

    def test_a_start_with_another_ring_is_refused(self) -> None:
        with test_directory() as directory:
            store = Store(Path(directory))
            store.initialize()
            self.run_and_stop(store)
            for ring_size in (RING_SIZE // 2, 2 * RING_SIZE):
                output = self.refused(store, EXIT_NOT_CONFIGURED, ring_size=ring_size)
                self.assertIn(f"made with a ring of {RING_SIZE} vnodes", output)
                self.assertIn(f"metadata.ring_size is {ring_size}", output)
            self.run_and_stop(store)

    def test_a_journal_that_is_gone_is_damage_once_the_store_was_started(
        self,
    ) -> None:
        with test_directory() as directory:
            store = Store(Path(directory))
            store.initialize()
            aside = store.root / "aside"
            store.journal(1).rename(aside)
            output = self.refused(store, EXIT_NOT_CONFIGURED)
            self.assertIn("shard=1 reason=unfinished initialization", output)
            aside.rename(store.journal(1))
            self.run_and_stop(store)

            store.journal(1).rename(aside)
            self.damaged(store, "shard=1 reason=missing", str(store.journal(1)))
            self.assertFalse(store.journal(1).exists())

    def test_two_shards_journals_in_each_others_place_are_damage(self) -> None:
        with test_directory() as directory:
            store = Store(Path(directory))
            store.initialize()
            self.run_and_stop(store)
            aside = store.root / "aside"
            store.journal(0).rename(aside)
            store.journal(1).rename(store.journal(0))
            aside.rename(store.journal(1))
            self.damaged(store, "reason=store content", "of another shard")

    def test_another_stores_journal_is_not_taken_or_written_over(self) -> None:
        """Whether a start ever ran on the store or not, and whatever is asked
        for: only what is known to be nobody's is made again."""
        with test_directory() as directory, test_directory() as elsewhere:
            store, other = Store(Path(directory)), Store(Path(elsewhere))
            store.initialize()
            other.initialize()
            store.journal(1).rename(store.root / "aside")
            shutil.copytree(other.journal(1), store.journal(1))
            output = self.refused(store, EXIT_NOT_CONFIGURED, "--initialize-store")
            self.assertIn("shard=1 reason=store content", output)
            self.assertIn("another store", output)
            # Whether it is damage is a start's to say.
            self.assertFalse((store.data / DAMAGE_MARKER).exists())
            self.damaged(store, "shard=1 reason=store content", "another store")

    def test_a_flipped_byte_is_damage_only_where_a_group_needs_it(self) -> None:
        with test_directory() as directory:
            store = Store(Path(directory))
            store.initialize()
            self.run_and_stop(store)
            # Two of the footers: the third says as much as they did.
            end = JOURNAL_FILE_BYTES
            store.flip(0, end - 3 * BLOCK + 100)
            store.flip(0, end - 2 * BLOCK + 100)
            broker, endpoint = store.broker()
            try:
                broker.wait_until_ready(endpoint)
                _, _, metrics = http_get(endpoint, "/metrics")
                self.assertRegex(metrics, r"kwaque_metadata_journal_damaged_spans\S* 1")
                output = broker.stop(signal.SIGTERM, allowed=("no group needs",))
                self.assertIn(
                    "metadata journal damage that no group needs shard=0 spans=1 "
                    f"first: file=journal-00 sequence=1 position={end - 3 * BLOCK}",
                    output,
                )
            finally:
                broker.kill_if_running()
            # The start wrote them again.
            self.run_and_stop(store)

            store.flip(1, BLOCK + 200)
            self.damaged(store, "shard=1 reason=store content", f"position={BLOCK} ")

    def test_a_journal_that_may_not_be_read_is_refused(self) -> None:
        with test_directory() as directory:
            store = Store(Path(directory))
            store.initialize()
            path = store.journal(0) / "journal-02"
            mode = path.stat().st_mode & 0o7777
            path.chmod(0)
            try:
                result = run_broker(
                    store.binary, store.configure()[0], *REACTOR_ARGUMENTS
                )
            finally:
                path.chmod(mode)
            self.assertEqual(result.returncode, EXIT_NOT_CONFIGURED, result.stdout)
            self.assertIn("shard=0 reason=permission", result.stdout)
            self.assertFalse((store.data / DAMAGE_MARKER).exists())
            # A file that is no journal's is not passed over either.
            (store.journal(0) / "journal.old").touch()
            output = self.refused(store, EXIT_NOT_CONFIGURED)
            self.assertIn("shard=0 reason=unsupported format", output)
            self.assertIn("journal.old", output)

    def test_files_too_small_for_the_groups_name_the_least_that_do(self) -> None:
        with test_directory() as directory:
            store = Store(Path(directory))
            store.data.mkdir()
            ring_size = 4096
            config, endpoint = store.configure(ring_size)
            for arguments in ((), ("--initialize-store",)):
                result = run_broker(
                    store.binary, config, *arguments, *REACTOR_ARGUMENTS
                )
                self.assertEqual(result.returncode, EXIT_NOT_CONFIGURED, result.stdout)
                named = re.search(
                    rf"metadata\.journal_file_bytes is {JOURNAL_FILE_BYTES} and has "
                    r"to be at least (\d+)",
                    result.stdout,
                )
                self.assertIsNotNone(named, result.stdout)
                # Told before anything answers for the broker, or is made.
                self.assertNotIn("startup stage=admin", result.stdout)
                self.assertFalse((store.data / "store.meta").exists())
            least = int(named.group(1))
            config, _ = store.configure(ring_size, least - 1024 * 1024)
            result = run_broker(store.binary, config, *REACTOR_ARGUMENTS)
            self.assertEqual(result.returncode, EXIT_NOT_CONFIGURED, result.stdout)
            self.assertIn(f"has to be at least {least}", result.stdout)

            config, endpoint = store.configure(ring_size, least)
            broker = BrokerProcess(
                store.binary,
                config,
                log_path(store.root, "least.log"),
                reactor_arguments=REACTOR_ARGUMENTS,
            )
            try:
                broker.wait_until_ready(endpoint)
                output = broker.stop(signal.SIGTERM)
                assert_clean_shutdown(output)
                self.assertIn(f" groups={ring_size // SHARDS + 1} ", output)
            finally:
                broker.kill_if_running()

    def test_a_stop_as_the_journals_are_read_is_a_clean_one(self) -> None:
        """Whichever of its steps the stop finds the start in."""
        with test_directory() as directory:
            store = Store(Path(directory))
            store.initialize()
            for _ in range(4):
                broker, _ = store.broker()
                try:
                    broker.wait_for("startup stage=store state=ready")
                    broker.process.send_signal(signal.SIGTERM)
                    self.assertEqual(broker.process.wait(timeout=30.0), EXIT_SUCCESS)
                    output = broker.output()
                finally:
                    broker.kill_if_running()
                self.assertFalse((store.data / DAMAGE_MARKER).exists())
                if "startup stage=journal state=ready" not in output:
                    self.assertIn("startup interrupted; rolling back", output)
                    self.assertNotIn("startup stage=storage state=ready", output)
            self.run_and_stop(store)


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
