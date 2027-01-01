from __future__ import annotations

import fcntl
import hashlib
import json
import os
import random
import re
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from bazel.native_test_environment import normalized_environment

# The test macros export the reactor backend selected for this build, and
# bound a reactor's networking control blocks as these arguments do. A shard
# with storage devices has the memory its storage budget plan needs.
REACTOR_BACKEND = os.environ.get("KWAQUE_REACTOR_BACKEND", "epoll")
# A broker in production takes no io_uring backend.
PRODUCTION_REACTOR_BACKEND = (
    "epoll" if REACTOR_BACKEND == "io_uring" else REACTOR_BACKEND
)
REACTOR_ARGUMENTS = (
    f"--reactor-backend={REACTOR_BACKEND}",
    "--max-networking-io-control-blocks=1000",
    "--smp=1",
    "--memory=512M",
    "--overprovisioned",
)

# Documented process exit statuses (src/broker/exit_code.h).
EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_USAGE = 2
EXIT_NOT_CONFIGURED = 6
EXIT_DATA_DIRECTORY_IN_USE = 10
EXIT_CRASH_LOOP = 11
EXIT_STORE_DAMAGED = 13

ADMIN_PORT = 7825

# The least storage.wal_file_bytes the configuration accepts.
TEST_WAL_FILE_BYTES = 16 * 1024 * 1024
# The fewest metadata journal files a shard may keep, and the least size of them
# that holds the metadata groups of one shard at the default ring.
TEST_JOURNAL_FILES = 4
TEST_JOURNAL_FILE_BYTES = 5 * 1024 * 1024

# What a shard's memory holds back for the admin service
# (src/admin/admin_limits.h).
ADMIN_RESERVATION_BYTES = 6 * 1024 * 1024

# The damage marker, and every name the broker keeps at its data directory's
# root that is no file of the store.
DAMAGE_MARKER = ".kwaque-store-damaged"
BROKER_NAMES = frozenset(
    {
        DAMAGE_MARKER,
        ".kwaque-crash-loop",
        ".kwaque-direct-io-probe",
        ".kwaque_data_dir",
        "crash_reports",
        "kwaque.pid",
    }
)

# Leases live as long as this process, like the brokers that use them.
_leases: list[socket.socket] = []


@dataclass(frozen=True)
class Endpoint:
    address: str
    port: int

    def url(self, path: str) -> str:
        return f"http://{self.address}:{self.port}{path}"


def _lease(address: str) -> bool:
    lease = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        lease.bind(f"\0kwaque-test-endpoint-{address}")
    except OSError:
        lease.close()
        return False
    _leases.append(lease)
    return True


def lease_loopback_endpoint() -> Endpoint:
    """Return an admin endpoint that no concurrent test uses.

    Linux routes all of 127.0.0.0/8 to the loopback interface, so each broker
    gets its own address and keeps a fixed port; nothing probes for a free
    port that another process could take before the broker binds it. The
    lease is an abstract Unix socket named after the address: every process in
    the network namespace sees it, unlike a sandboxed temporary directory, and
    the kernel releases it when this process exits. 127.0.0.0/16 is left to
    developer brokers and other tools.
    """
    for _ in range(64):
        address = "127.{}.{}.{}".format(
            random.randrange(1, 255), random.randrange(0, 256), random.randrange(1, 255)
        )
        if _lease(address):
            return Endpoint(address, ADMIN_PORT)
    raise RuntimeError("unable to lease a loopback endpoint")


def wait_for_loopback_endpoint(address: str, timeout: float = 45.0) -> Endpoint:
    """Lease the admin endpoint at an address the test cannot choose.

    A committed configuration names one address. Within one Bazel invocation
    its tests take a Bazel resource and never meet here; tests that run it
    from another invocation on the host take turns, each waiting until the
    test holding the lease exits.
    """
    deadline = time.monotonic() + timeout
    while not _lease(address):
        if time.monotonic() >= deadline:
            raise RuntimeError(f"unable to lease the loopback endpoint {address}")
        time.sleep(0.05)
    return Endpoint(address, ADMIN_PORT)


def test_directory() -> tempfile.TemporaryDirectory[str]:
    """A temporary directory inside the test's private Bazel directory."""
    return tempfile.TemporaryDirectory(dir=os.environ.get("TEST_TMPDIR"))


def log_path(directory: Path, name: str) -> Path:
    """Where to keep a broker log so it survives a failed test.

    Bazel keeps TEST_UNDECLARED_OUTPUTS_DIR after the test, and CI uploads it.
    """
    outputs = os.environ.get("TEST_UNDECLARED_OUTPUTS_DIR")
    return (Path(outputs) if outputs else directory) / name


def write_config(
    template: Path,
    output: Path,
    data_directory: Path,
    endpoint: Endpoint,
    *,
    schema_version: int = 1,
) -> None:
    contents = template.read_text(encoding="utf-8")
    replacements = (
        (r"(?m)^(\s*schema_version:)\s*\d+\s*$", rf"\g<1> {schema_version}"),
        (
            r"(?m)^(\s*data_directory:)\s*.*$",
            rf'\g<1> "{data_directory}"',
        ),
        (r"(?m)^(\s*address:)\s*.*$", rf'\g<1> "{endpoint.address}"'),
        (r"(?m)^(\s*port:)\s*\d+\s*$", rf"\g<1> {endpoint.port}"),
    )
    for pattern, replacement in replacements:
        contents, count = re.subn(pattern, replacement, contents)
        if count != 1:
            raise AssertionError(f"unable to specialize {template} with {pattern}")
    # A template's one storage device is the data directory, as in the
    # shipped production configuration.
    contents, count = re.subn(
        r"(?m)^(\s*-\s*path:)\s*.*$", rf'\g<1> "{data_directory}"', contents
    )
    if count > 1:
        raise AssertionError(f"{template} configures more than one device")
    # A store's first start zero-writes every WAL file a shard keeps and its
    # control reserve: at the defaults, eight 128 MiB files a shard; and its
    # initialization every file of its metadata journals. Tests run beside one
    # another, so they take the least of both.
    if "wal_file_bytes:" not in contents:
        contents, count = re.subn(
            r"(?m)^(\s*)storage:\s*$",
            rf"\g<0>\n\g<1>  wal_file_bytes: {TEST_WAL_FILE_BYTES}",
            contents,
        )
        if count != 1:
            raise AssertionError(f"unable to size the WAL of {template}")
    if "metadata:" not in contents:
        contents, count = re.subn(
            r"(?m)^(\s*)storage:\s*$",
            rf"\g<1>metadata:\n\g<1>  journal_file_bytes: {TEST_JOURNAL_FILE_BYTES}\n"
            rf"\g<1>  journal_retained_files: {TEST_JOURNAL_FILES}\n\g<0>",
            contents,
        )
        if count != 1:
            raise AssertionError(f"unable to size the metadata of {template}")
    output.write_text(contents, encoding="utf-8")


@dataclass(frozen=True)
class StorageDevice:
    path: Path
    role: str = "data"
    mount_marker: str | None = None


def configure_devices(config: Path, devices: Iterable[StorageDevice]) -> None:
    """Replace the storage devices write_config() gave a configuration."""
    contents = config.read_text(encoding="utf-8")
    listed = re.search(
        r"(?m)^(?P<indent>\s*)devices:\s*\n(?:(?P=indent)\s+\S.*(?:\n|\Z))+", contents
    )
    if listed is None:
        raise AssertionError(f"{config} lists no storage devices")
    indent = listed["indent"]
    lines = [f"{indent}devices:"]
    for device in devices:
        lines.append(f'{indent}  - path: "{device.path}"')
        lines.append(f"{indent}    role: {device.role}")
        if device.mount_marker is not None:
            lines.append(f'{indent}    mount_marker: "{device.mount_marker}"')
    config.write_text(
        contents[: listed.start()] + "\n".join(lines) + "\n" + contents[listed.end() :],
        encoding="utf-8",
    )


def http_request(
    endpoint: Endpoint, path: str, method: str = "GET"
) -> tuple[int, str, dict[str, str], str]:
    """Return status, content type, headers and body, including errors."""
    request = urllib.request.Request(endpoint.url(path), method=method)
    try:
        with urllib.request.urlopen(request, timeout=2.0) as response:
            return (
                response.status,
                response.headers.get_content_type(),
                dict(response.headers.items()),
                response.read().decode("utf-8"),
            )
    except urllib.error.HTTPError as error:
        return (
            error.code,
            error.headers.get_content_type(),
            dict(error.headers.items()),
            error.read().decode("utf-8"),
        )


def http_get(endpoint: Endpoint, path: str) -> tuple[int, str, str]:
    status, content_type, _, body = http_request(endpoint, path)
    return status, content_type, body


def reactor_headroom(shard_memory: int, synthetic: bool) -> int:
    """16 MiB, and the native allocator's page array: 32 bytes a 4 KiB page,
    one past the last included, in a power-of-two span of pages."""
    headroom = 16 * 1024 * 1024
    if not synthetic:
        pages = shard_memory // 4096
        array = (32 * (pages + 1) + 4095) // 4096
        headroom += (1 << (array - 1).bit_length()) * 4096
    return headroom


def store_digest(data_directory: Path) -> dict[str, str]:
    """Every name the store holds, with the digest of each file's bytes."""
    return {
        str(path.relative_to(data_directory)): hashlib.sha256(
            path.read_bytes()
        ).hexdigest()
        if path.is_file()
        else ""
        for path in sorted(data_directory.rglob("*"))
        if path.relative_to(data_directory).parts[0] not in BROKER_NAMES
    }


def engine_digest(data_directory: Path) -> dict[str, str]:
    """The same but for the metadata journals: every start that found them whole
    counts itself in them, whatever ends it after."""
    return {
        name: digest
        for name, digest in store_digest(data_directory).items()
        if "metadata" not in Path(name).parts
    }


def storage_failure_lines(output: str) -> list[str]:
    """The lines the storage fatal action wrote."""
    return [line for line in output.splitlines() if "kwaque storage failure" in line]


def crash_reports(directory: Path) -> list[bytes]:
    """The crash reports under a data directory; the placeholder a recorder
    prepared and nothing filled is none."""
    return [
        report
        for report in (p.read_bytes() for p in directory.glob("crash_reports/*.crash"))
        if report
    ]


def version_fields(binary: Path) -> dict[str, str]:
    """Parses the tab-separated name=value fields that --version prints."""
    result = subprocess.run(
        [binary, "--version"], check=True, capture_output=True, text=True, timeout=5.0
    )
    return dict(field.split("=", 1) for field in result.stdout.strip().split("\t"))


# A broker log line that is never part of a passing run: a sanitizer report,
# a fatal reactor stop, or an error-level log record. Host checks and the
# per-shard memory recommendation report host-dependent severities (error in
# the production profile on a small test host) and are allowed.
_BAD_LOG_LINE = re.compile(
    r"runtime error:|Sanitizer|Aborting on shard|^ERROR\s", re.MULTILINE
)
_ALLOWED_LOG_LINE = re.compile(
    r"\] kwaque-broker - (?:host check |per-shard memory is below the recommended )"
)


def unexpected_log_lines(output: str, allowed: Iterable[str] = ()) -> list[str]:
    allowed = tuple(allowed)
    return [
        line
        for line in output.splitlines()
        if _BAD_LOG_LINE.search(line)
        and not _ALLOWED_LOG_LINE.search(line)
        and not any(text in line for text in allowed)
    ]


def assert_clean_log(output: str, allowed: Iterable[str] = ()) -> None:
    lines = unexpected_log_lines(output, allowed)
    if lines:
        raise AssertionError(
            "unexpected error or sanitizer output:\n" + "\n".join(lines)
        )


def assert_one_error(output: str, expected: str) -> None:
    """A rejected start reports exactly one actionable error line."""
    errors = unexpected_log_lines(output)
    if len(errors) != 1 or expected not in errors[0]:
        raise AssertionError(
            f"expected one error reporting {expected!r}, got {errors}:\n{output}"
        )


# The broker's storage stall judge ends a process whose device has held one
# operation for 20 s, looking once a second (storage_stall_judge in
# src/broker/storage_plan.h). A test waits twice that for a broker to stop, so
# a device that holds the stop is judged by the broker and the test sees the
# end it chose.
STOP_SECONDS = 2 * (20.0 + 1.0)


def run_broker(
    binary: Path,
    config: Path | None,
    *arguments: str,
    cwd: Path | None = None,
    environment: dict[str, str] | None = None,
    timeout: float = 30.0 + STOP_SECONDS,
) -> subprocess.CompletedProcess[str]:
    # The broker may run in another directory, so neither its path nor the
    # sanitizer files it opens can stay relative to this one.
    return subprocess.run(
        [binary.absolute(), *(("--config", config) if config else ()), *arguments],
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=timeout,
        cwd=cwd,
        env=normalized_environment(environment),
    )


def assert_released_pid_file(path: Path, pid: int) -> None:
    """A broker's lock file once it stopped after opening its store: it stays,
    no process locks it, and its text names the last process that locked it."""
    with path.open("r+b") as held:
        try:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise AssertionError(f"{path} is still locked") from error
        text = held.read().decode("utf-8")
    if text != f"{pid}\n":
        raise AssertionError(f"{path} names {text!r}, not process {pid}")


def set_metadata(config: Path, **values: int) -> None:
    """Give keys of the metadata group write_config() made other values, and
    those that it does not state theirs."""
    contents = config.read_text(encoding="utf-8")
    for key, value in values.items():
        contents, count = re.subn(
            rf"(?m)^(\s*{key}:)\s*\d+\s*$", rf"\g<1> {value}", contents
        )
        if count == 0:
            contents, count = re.subn(
                r"(?m)^(\s*)metadata:\s*$", rf"\g<0>\n\g<1>  {key}: {value}", contents
            )
        if count != 1:
            raise AssertionError(f"unable to set metadata.{key} of {config}")
    config.write_text(contents, encoding="utf-8")


def initialize_store(
    binary: Path,
    config: Path | None,
    *arguments: str,
    reactor_arguments: tuple[str, ...] = REACTOR_ARGUMENTS,
    cwd: Path | None = None,
    environment: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run --initialize-store, requiring it to succeed."""
    completed = run_broker(
        binary,
        config,
        "--initialize-store",
        *arguments,
        *reactor_arguments,
        cwd=cwd,
        environment=environment,
    )
    if completed.returncode != EXIT_SUCCESS:
        raise AssertionError(
            f"--initialize-store exited with {completed.returncode}:\n"
            f"{completed.stdout}"
        )
    return completed


class BrokerProcess:
    def __init__(
        self,
        binary: Path,
        config: Path | None,
        log: Path,
        reactor_arguments: tuple[str, ...] = REACTOR_ARGUMENTS,
        cwd: Path | None = None,
        arguments: tuple[str, ...] = (),
        environment: dict[str, str] | None = None,
        initialize: bool = True,
    ) -> None:
        selected = ["--config", str(config)] if config is not None else []
        if initialize:
            # A start opens only a store --initialize-store made.
            initialize_store(
                binary,
                config,
                reactor_arguments=reactor_arguments,
                cwd=cwd,
                environment=environment,
            )
        output = log.open("w", encoding="utf-8")
        try:
            self.process = subprocess.Popen(
                [binary.absolute(), *selected, *arguments, *reactor_arguments],
                stdout=output,
                stderr=subprocess.STDOUT,
                text=True,
                cwd=cwd,
                env=normalized_environment(environment),
            )
        finally:
            output.close()
        self.log_path = log

    def output(self) -> str:
        return self.log_path.read_text(encoding="utf-8")

    def wait_for(self, expected: str, timeout: float = 60.0) -> str:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            output = self.output()
            if expected in output:
                return output
            return_code = self.process.poll()
            if return_code is not None:
                raise AssertionError(
                    f"broker exited with {return_code} before {expected!r}:\n{output}"
                )
            time.sleep(0.05)
        raise AssertionError(f"timed out waiting for {expected!r}:\n{self.output()}")

    # A start opens the store and starts every shard's engine, and a store's
    # first start writes each shard's WAL files whole. Beside other tests'
    # direct writes that has taken 14 s, so the wait is about three times that.
    def wait_until_ready(self, endpoint: Endpoint, timeout: float = 40.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            return_code = self.process.poll()
            if return_code is not None:
                raise AssertionError(
                    f"broker exited with {return_code} before readiness:\n"
                    f"{self.output()}"
                )
            try:
                status, _, body = http_get(endpoint, "/v1/health/ready")
                if status == 200 and json.loads(body) == {"status": "ready"}:
                    return
            except (ConnectionError, json.JSONDecodeError, urllib.error.URLError):
                pass
            time.sleep(0.05)
        raise AssertionError(f"broker did not become ready:\n{self.output()}")

    def stop(
        self, requested_signal: signal.Signals, allowed: Iterable[str] = ()
    ) -> str:
        """Stop the broker, requiring a clean exit and a log clean of errors but
        those that name one of `allowed`."""
        if self.process.poll() is None:
            self.process.send_signal(requested_signal)
        try:
            return_code = self.process.wait(timeout=STOP_SECONDS)
        except subprocess.TimeoutExpired as error:
            self.kill_if_running()
            raise AssertionError(
                f"broker did not stop after {requested_signal.name}:\n{self.output()}"
            ) from error
        if return_code != EXIT_SUCCESS:
            raise AssertionError(f"broker exited with {return_code}:\n{self.output()}")
        output = self.output()
        assert_clean_log(output, allowed)
        return output

    def kill_if_running(self) -> None:
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=5.0)


def assert_clean_shutdown(output: str) -> None:
    requested = output.find("shutdown requested")
    completed = output.find("shutdown complete", requested + 1)
    if requested < 0 or completed < 0:
        raise AssertionError(f"missing ordered shutdown diagnostics:\n{output}")


def assert_json_response(
    endpoint: Endpoint,
    path: str,
    expected: dict[str, Any],
) -> None:
    status, content_type, body = http_get(endpoint, path)
    if status != 200 or content_type != "application/json":
        raise AssertionError(
            f"unexpected response metadata for {path}: {status} {content_type}"
        )
    actual = json.loads(body)
    if actual != expected:
        raise AssertionError(f"unexpected response for {path}: {actual}")
