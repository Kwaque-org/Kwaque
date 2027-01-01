from __future__ import annotations

import os
import signal
import sys
import tarfile
import unittest
from pathlib import Path

from tests.smoke.broker_test_support import (
    PRODUCTION_REACTOR_BACKEND,
    BrokerProcess,
    assert_clean_shutdown,
    lease_loopback_endpoint,
    log_path,
    test_directory,
    write_config,
)

# The production profile needs the native allocator and, per shard, at least
# the memory its storage budget plan needs.
PRODUCTION_ARGUMENTS = (
    f"--reactor-backend={PRODUCTION_REACTOR_BACKEND}",
    "--max-networking-io-control-blocks=1000",
    "--smp=2",
    "--memory=1G",
    "--overprovisioned",
)


class PackageSmokeTest(unittest.TestCase):
    def test_extracted_broker_starts_and_stops(self) -> None:
        archive = Path(sys.argv[1])
        package_name = archive.name.removesuffix(".tar.gz")
        with test_directory() as directory:
            temporary_root = Path(directory)
            with tarfile.open(archive, "r:gz") as package:
                package.extractall(temporary_root, filter="data")

            package_root = temporary_root / package_name
            binary = package_root / "bin" / "kwaque"
            # Start the installed production configuration wherever the build
            # can run it; a system-allocator build refuses the production
            # profile and starts the development example instead.
            native = os.environ.get("KWAQUE_EXPECT_TEST_ALLOCATOR") == "native"
            template = (
                package_root / "etc" / "kwaque" / "kwaque.yaml"
                if native
                else package_root / "etc" / "kwaque" / "kwaque.development.yaml"
            )
            endpoint = lease_loopback_endpoint()
            config = temporary_root / "kwaque.yaml"
            # The data directory, its one device and the listener change, and
            # the WAL files take the least size the configuration accepts.
            write_config(template, config, temporary_root / "data", endpoint)
            # The installation makes the data directory and, on the mounted
            # file system, the mount marker the production configuration
            # requires (the development example requires none, and its store
            # admits no name it does not expect); --initialize-store then
            # makes the store.
            (temporary_root / "data").mkdir()
            if native:
                (temporary_root / "data" / ".kwaque_data_dir").touch()

            broker = BrokerProcess(
                binary,
                config,
                log_path(temporary_root, "package-broker.log"),
                **({"reactor_arguments": PRODUCTION_ARGUMENTS} if native else {}),
            )
            try:
                # This first start zero-writes eight 16 MiB WAL files and a
                # control reserve a shard.
                broker.wait_until_ready(endpoint, timeout=120.0)
                output = broker.stop(signal.SIGTERM)
                assert_clean_shutdown(output)
                profile = "production" if native else "development"
                self.assertIn(f"profile={profile}", output)
            finally:
                broker.kill_if_running()


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
