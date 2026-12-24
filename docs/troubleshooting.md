# Troubleshooting

| Symptom | Cause | Diagnose or fix |
|---|---|---|
| Build uses an unexpected Bazel version | The launcher ignores `.bazelversion` | `bazel --version` must print `9.2.0` |
| `no such package` for a native dependency, or a configure script fails | Missing host build tool | `command -v make perl git python3` |
| Hermetic toolchain fails to fetch or compile | Download failure or corrupted cache entry | `bazel test //bazel:toolchain_probe_test` |
| Every target rebuilds after switching configurations | Bazel discards the analysis cache when build options change | Expected; keep one configuration per working session, or check the active one with `bazel config` |
| `Lock file is no longer up-to-date` | `MODULE.bazel` changed without refreshing the lockfile | `bazel mod tidy && git diff --stat MODULE.bazel MODULE.bazel.lock` |
| clang-tidy reports missing headers | Stale compilation database, or generated inputs not built | Run the static analysis commands in the development guide, in one configuration |
| `Could not setup Async I/O ... /proc/sys/fs/aio-max-nr` at startup | The default `linux-aio` backend needs more request capacity than the host allows | `cat /proc/sys/fs/aio-max-nr`, then raise it or start with `--reactor-backend=io_uring` |
| Reactor fails to start with an io_uring error | Kernel older than the supported baseline, or a sandbox blocking `io_uring` syscalls | `uname -r` (5.15 or newer), then fall back with `--reactor-backend=epoll` |
| `--memory` appears to be ignored | Sanitizer configurations build Seastar against the system allocator, which does not honor the reactor memory budget | Confirm with the startup warning; use `--config=release` when memory limits matter |
| Startup fails while locking memory | `--lock-memory 1` exceeds the process limit | `ulimit -l` |
| Broker exits reporting the data directory is unusable | The configured path exists but is not a directory, or is not writable | Check the `data_directory` value and its permissions; a start creates no directory: make it, or run `--initialize-store` |
| `storage device set aside` | The broker serves without a data device that failed: the line gives its index, its path and the cause, and the call that failed at a start or the shard that met it while serving | Check the device, its mount and its permissions, then restart the broker, which tries it again |
| `storage device used without its lock` | A data device had no room for its `kwaque.pid`; the broker serves it without that lock, and the data directory's lock and the device's store identity still refuse another broker | Free space, or quota, on the device; the next start makes the file and locks it |
| `kwaque storage failure cause=stall` | A device held a write-side operation (a write, sync, allocation, truncation, creating open, rename, removal or directory sync) for 20 seconds and completed no write or sync for that shard, or the broker's own end was held that long in a write | Check the device and the host's storage path named in the line; the service manager restarts the broker, which recovers |
| `kwaque storage failure cause=process` | No device failed: a WAL or control record operation was refused memory or room, or descriptors ran out at a start or stayed short for 20 seconds (`reason=descriptors`, with the open-file limits) | Check the memory given to the broker, the control device's free space and `RLIMIT_NOFILE` |
| `the store is damaged: ... .kwaque-store-damaged exists` and status 13 | An earlier run found damaged data and left the marker, which refuses every start | Read the file: it names what was found, where, and the steps. An empty or cut-off file was left by a run that had no room for its text, and refuses a start all the same |
| Second broker exits immediately | Another process holds the lock on `kwaque.pid` in that data directory | Find the holder, for example with `fuser <data_directory>/kwaque.pid`; the file stays between runs, and its text names the last process that locked it, which may have ended |
| `Unable to set SCHED_FIFO ... try adding CAP_SYS_NICE` | Seastar cannot raise timer-thread priority as an unprivileged process | Harmless for development; grant `CAP_SYS_NICE` for latency-sensitive runs |
| `Perf-based stall detector creation failed (EACCESS)` | Kernel perf events are restricted; `EACCESS` is the runtime's own spelling of the `EACCES` errno | Harmless; set `/proc/sys/kernel/perf_event_paranoid` to 1 or less for kernel backtraces |
| `IO queue was unable to find a suitable maximum request length` | Seastar's I/O probe was cut off early on this device | Informational only |
| `ASan doesn't fully support makecontext/swapcontext` | Expected under the sanitizer configurations | Informational only |
