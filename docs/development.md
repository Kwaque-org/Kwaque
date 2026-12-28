# Development

Building, testing, fuzzing, benchmarking and checking Kwaque, and how the
repository is laid out.

Keep related commands in the same build configuration: switching configurations
can invalidate Bazel's analysis cache and rebuild dependencies. Personal overrides
belong in an untracked `user.bazelrc`.

The validation profiles enable first-party warnings as errors and select explicit
allocator and injection settings:

- `ci-debug`: native allocator with allocation-failure injection, without optimization.
- `ci-native`: native allocator without injection or optimization.
- `ci-release`: optimized, hardened native binaries with injection disabled.
- `ci-sanitizer`: system allocator with ASan and UBSan; injection is disabled.

Native reactor tests and benchmarks enable real-OOM abort. Synthetic injection
remains independently recoverable, and required fault sweeps verify that injection
actually occurred. Reactor and process-policy tests compare compiled capabilities
and effective OOM behavior with independent expectations supplied by each profile.
Unsupported process injection/OOM cases are reported as skipped.

`fuzz` combines libFuzzer with ASan and UBSan. The normal developer `dev`
configuration uses light optimization and ASan. All configurations are defined
in the source tree's `.bazelrc`.

Every configuration except `release` guards Seastar thread stacks and enables
libc++'s extensive hardening checks. Configurations that use the system
allocator (`dev`, `debugger`, `debug`, `ci-sanitizer`, and `fuzz`) also enable
Seastar's debug checks: cross-shard pointer and promise checks, forced
preemption, and task-queue shuffling. `fuzz` keeps task order unshuffled so a
crashing input replays.

Reactor tests and benchmarks run on the `epoll` backend unless
`--//bazel:reactor_backend=linux-aio` or `--//bazel:reactor_backend=io_uring` is
set. The CI debug suite runs on `linux-aio`, and a scheduled job runs it on
`io_uring`. Tests tagged `exclusive` assert bounds on real elapsed time, so Bazel
runs them alone.

CI skips native builds, tests, formatting, and analysis for additions or edits
limited to README files, contributor/security documents, and prose under
`docs/`. Workflow syntax and CI selection checks still run, and so do the tests
that hold the installation and operations guides to the code. Source, tests,
build/tool configuration, dependency inventories, deletions, and unknown paths
receive the complete checks. Manual workflow dispatches always run the full CI
suite, as do changes whose complete Git comparison cannot be established.

CI caches Bazel itself and the repository cache, written by runs on `main` and
restored by pull requests and merge queue runs. The pull request jobs run on
runners whose remote Bazel cache keeps build outputs; test results are never
cached, so every test runs on every run. The scheduled jobs run on GitHub's
runners with no build cache and compile from source. The analysis jobs and the
native policy job run independently of the release builds.

The x86-64 release job builds every ordinary target, the simulated storage tests
apart and two at a time; the AArch64 release job builds every one but the
simulated storage tests, two at a time. Both run the focused runtime and
process-policy tests, the storage suites and the determinism goldens without
cached results, and then test the shipped package, the broker processes and the
fuzz replays on `linux-aio`. A newer push cancels a superseded pull request run but
never a run on `main`.

A single `CI result` job depends on every other job; it is the status check to
require before merging. It fails when any job fails or is cancelled, including a
job skipped because an earlier one failed, which GitHub would otherwise count as
passing.

## Ordinary tests and builds

Run all ordinary tests, including reactor, smoke, and packaging tests:

```bash
bazel test --config=ci-debug \
  --build_tag_filters=-fuzz,-manual --test_tag_filters=-fuzz,-manual //...
```

Release coverage builds tests and benchmarks as well as libraries and the broker:

```bash
bazel build --config=ci-release --build_tag_filters=-fuzz,-manual //...
```

Run the ordinary suite with sanitizers:

```bash
bazel test --config=ci-sanitizer \
  --build_tag_filters=-fuzz,-manual --test_tag_filters=-fuzz,-manual //...
```

The real adapter and environment suite uses loopback networking, an in-process
DNS server, and directories below `TEST_TMPDIR`. Cleanup is awaited and failures
propagate. To repeat that focused suite in sandboxes:

```bash
bazel test --config=ci-debug --spawn_strategy=sandboxed \
  --runs_per_test=10 --cache_test_results=no //src/runtime/tests:hermetic_contracts
```

Tests that start the broker or another native binary use the same sanitizer
options as C++ tests, so a sanitizer report fails them, and they scan the
broker's log for unexpected errors. Each broker in a test listens on its own
loopback address. Broker logs are kept in Bazel's test undeclared outputs.

`--//bazel:reactor_backend=epoll|linux-aio|io_uring` selects the reactor
backend for every test, including the Python harnesses; CI runs linux-aio, and
a scheduled job runs io_uring.

Builds in Seastar's debug mode (`dev`, `debugger`, `debug` and `ci-sanitizer`)
shuffle the reactor's task queue, and so does any build with
`--@seastar//:shuffle_task_queue=true`. Each shard logs
`task queue shuffle seed N`; rerun a failure in the same order with
`--test_env=SEASTAR_SHUFFLE_TASK_QUEUE_SEED=N`. Test randomness otherwise comes
from explicit fixture seeds, which a repository check enforces.

A scheduled job repeats every `smoke` and `stress` test twenty times with
GoogleTest shuffling, and another collects line coverage:

```bash
bazel test --config=ci-debug --runs_per_test=20 --cache_test_results=no \
  --test_env=GTEST_SHUFFLE=1 --build_tag_filters=smoke,stress \
  --test_tag_filters=smoke,stress,-manual //...
bazel coverage --config=ci-debug \
  --build_tag_filters=-fuzz,-manual,-benchmark \
  --test_tag_filters=-fuzz,-manual,-benchmark //...
```

The combined report is `bazel-out/_coverage/_coverage_report.dat`.

## Determinism goldens

The same fixed random, fault-decision, trace, terminal-digest, and structured-event
constants run on x86-64 and native AArch64 under both debug and release in CI:
inside the debug suite, inside both release jobs, and in a dedicated AArch64
debug job.
Run the suite locally with either configuration:

```bash
bazel test --config=ci-debug //src/simulation/tests:determinism_goldens
bazel test --config=ci-release //src/simulation/tests:determinism_goldens
```

## Bounded fuzzing

The PR smoke runs every test tagged `fuzz`, so a new fuzz target is included
without editing the workflow. Each target starts with its checked-in corpus and
a two-second fuzzing budget:

```bash
bazel test --config=ci --config=fuzz --keep_going --test_output=all \
  --test_env=KWAQUE_FUZZ_MINIMIZE_SECONDS=30 \
  --test_arg=-seed=1 --test_arg=-max_total_time=2 \
  --build_tag_filters=fuzz --test_tag_filters=fuzz,-manual //...
```

Each target sets its own input cap: most at 16 KiB, a few parsers at their
format's size, and the configuration parser at one byte past its 64 KiB
production limit. Stateful inputs are capped at 16 KiB and
have additional command, callback, object, and retained-byte limits. Every
stateful input owns a fresh fixture and drains it before returning.

Each fuzz target also has a `<name>_replay` test that runs the empty input and
its corpus through the target in ordinary builds. CI runs the replays in the
debug and sanitizer suites and in the x86-64 and AArch64 release jobs, which
never fuzz.

The scheduled workflow gives every test tagged `fuzz-campaign` ten minutes, one
target per job. It keeps each target's corpus between runs
(`KWAQUE_FUZZ_CORPUS_DIR`): a campaign starts from the checked-in seeds and a
sample of that corpus chosen by its seed, and afterwards the wrapper replaces
the corpus with a libFuzzer merge of it and what the campaign found. An input
that fails during the merge fails the campaign; a merge that does not finish in
30 minutes leaves the corpus as it was. To run one campaign locally:

```bash
bazel test --config=ci --config=fuzz --test_output=all \
  --test_timeout=720 --test_env=KWAQUE_FUZZ_MINIMIZE_SECONDS=30 \
  --test_arg=-max_total_time=600 --test_arg=-timeout=15 \
  //src/simulation/tests:scheduler_fuzz
```

The native per-input timeout and an external watchdog bound stuck inputs.
Diagnostic minimization after a failure has a separate budget; the original
failure status is preserved.

The wrapper resolves runfiles before changing the child's working directory.
Writable corpora stay below `TEST_TMPDIR`; logs and original/minimized failure
inputs go into Bazel's test undeclared outputs, alongside `test.log` under
`bazel-testlogs`. CI uploads these outputs when a test fails. Keep a fixed failure's
reproducer in the corresponding checked-in corpus when landing its fix.

`signal_canary_test` verifies an intentional reactor crash, minimization, and
fresh-process replay and should pass. Its underlying manual
`signal_canary_fuzz` target intentionally fails when run directly.

## Reproduction replay

A semantic mismatch prints a canonical block from `KQREPRO 01` through
`END KQREPRO`. It contains the input and configuration, schema identities, typed
outcome, terminal digest, scheduler trace, and structured events. Extract that
whole block into a file outside the checkout, set `reproduction` to that file's
path, and feed it to the replay runner:

```bash
bazel run --config=ci-debug //src/simulation/tests:fuzz_replay < "$reproduction"
```

Exit 0 means the recorded outcome and
artifacts were reproduced, 1 means replay differed, and 2 means the envelope was
invalid. A sanitizer signal may terminate before an envelope is emitted; retain
its native crash input and harness identity for replay through the same fuzzer.

The current harness version is 1; any other harness version is rejected before
scenario execution. Input and configuration are bounded at 16 KiB each, and the
structured-event log at 128 KiB. Scheduler traces are bounded at 128 KiB for
scheduler/rule cases, 1 MiB for file histories, and 4 MiB for concurrent network
histories. Large traces use the cooperative chunked codec; output lines remain
at most 4 KiB. A replay difference reports the artifact and first entry's context.

The subprocess reproduction test checks capture, replay, mutations, and portable
output and retains its canonical sample in test undeclared outputs:

```bash
bazel test --config=ci-debug //src/simulation/tests:fuzz_reproduction_test
```

## Benchmarks

Use release binaries for measurements. List the available benchmark binaries and
cases before selecting comparable work:

```bash
bazel query 'attr(tags, benchmark, //...)'
bazel run --config=ci-release //src/runtime/tests:runtime_contract_bench -- --list
```

Each benchmark also has a `<name>_test` target that runs every case once with
`--iterations=1 --duration=0 --runs=1`, so ordinary test runs execute benchmark
code without measuring it.

The byte, runtime-contract, event, and simulation binaries include buffer, queue,
scheduler, trace, event, fake-file, network, and bandwidth cases. Simulation
absolute timings are informational. The paired comparison tool uses three
randomized rounds with at least seven samples per invocation, checks allocation
and task counts, and rejects a median paired timing regression above five percent.
A speed win requires all three rounds to be below the baseline.

Build the release binary, then write results to a fresh directory outside the
checkout. This example compares the paired queue-admission cases:

```bash
bazel build --config=ci-release //src/runtime/tests:runtime_contract_bench
mkdir -p "$HOME/.cache/kwaque"
kwaque_results="$(mktemp -d "$HOME/.cache/kwaque/bench.XXXXXXXX")"
python3 tools/compare_benchmarks.py \
  --binary bazel-bin/src/runtime/tests/runtime_contract_bench \
  --pair native_queue_admission.admit_pop_charge4096=kwaque_queue_admission.admit_pop_charge4096 \
  --output-dir "$kwaque_results/queue"
```

The tool retains native JSON, logs, invocation order, and a comparison manifest.
It requests OOM abort and records a native pre-run profile before accepting each
result. Comparisons require optimized native allocation with injection and
sanitizers disabled. The profile hook runs before timing and allocation snapshots;
the caller still supplies release-build evidence for the measured binary.
Invocations use the `epoll` reactor backend unless `--reactor-backend=linux-aio`
or `--reactor-backend=io_uring` selects another; the manifest records the choice.
Equal work and fixture boundaries still require review; a passing time ratio
alone does not establish an equivalent workload.

## Formatting and repository checks

```bash
bazel run //tools:format_cpp_changed -- --check
bazel run //tools:format_cpp_changed -- --check --base=main
bazel run //tools:buildifier_check
ruff format --check && ruff check
python3 tools/check_generated_artifacts.py
python3 tools/check_dependency_inventory.py
python3 tools/check_package_licenses.py
python3 tools/check_bazel_package_cycles.py
python3 tools/check_cross_shard_usage.py
python3 tools/check_abort_subscriptions.py
python3 -m tools.check_runtime_boundaries
python3 tools/check_determinism.py
python3 -m tools.check_package_edges
```

`--base=main` also checks files committed on a branch since it left `main`.
Buildifier lint warnings fail the check like formatting differences, and
`//tools:buildifier_fix` applies the fixable ones. Python is formatted and linted
with ruff 0.16.9 using `.ruff.toml`. The license check compares the package's
`licenses/` directories with the C and C++ dependencies of the packaged binaries.

The determinism checker is a lexical tripwire; executable goldens and noise tests
remain necessary. Run the Python tooling tests directly without compiling C++:

```bash
python3 -B -m unittest discover -s tools -p '*_test.py'
python3 -B -m unittest bazel.fuzz_test_wrapper_test
```

## Static analysis

Generate a fresh compilation database in the same configuration as the inputs
being analyzed. Ordinary analysis includes tests, benchmarks, and simulation;
strict analysis selects production sources using Bazel target ownership and
package boundaries:

```bash
bazel build --config=ci-debug --remote_download_outputs=all \
  --aspects=//bazel:analysis_inputs.bzl%analysis_inputs \
  --output_groups=clang_tidy_inputs --build_tag_filters=-fuzz,-manual //...
bazel run --config=ci-debug //tools:compile_commands -- --config=ci-debug
bazel run --config=ci-debug //tools:clang_tidy -- --production-config=.clang-tidy-strict
```

Fuzz-only translation units need the fuzz configuration. CI runs this in a
separate job, using ordinary checks for the fuzzers and their dependencies:

```bash
bazel build --config=ci --config=fuzz --remote_download_outputs=all \
  --aspects=//bazel:analysis_inputs.bzl%analysis_inputs \
  --output_groups=clang_tidy_inputs --build_tag_filters=fuzz //...
bazel run --config=ci --config=fuzz //tools:compile_commands -- --fuzz-only --config=ci --config=fuzz
bazel run --config=ci --config=fuzz //tools:clang_tidy
```

The preparation builds request C++ compilation prerequisites throughout the
selected dependency graph, including implementation dependencies and build-tool
configurations. Code generators and required foreign-library build actions may
still run; linked tests and benchmarks are not requested merely for analysis.
`--remote_download_outputs=all` ensures cached generated headers and other
intermediate inputs are present for standalone clang-tidy. Full compilation and
link validation remain in the build and test jobs.

The databases remain ignored. Ordinary analysis retains every distinct compile
variant of a source file; strict analysis uses the production commands in
`.cache/clang-tidy-production/compile_commands.json`. Fuzz-only generation updates
the main database while preserving this production subset. Regenerate the debug
database before returning to strict analysis after switching build configurations.
The generator adjusts compiler flags for workspace analysis; normal builds
continue to enforce strict header layering.

The combined command partitions by exact compiler arguments: production commands
receive strict checks once, and every remaining command receives baseline checks.
A test variant of a production source remains in the baseline partition. Both
passes run even if one reports findings, and either failure fails the command.
The original databases are preserved. Without `--production-config`,
`//tools:clang_tidy` runs the full baseline scope; `//tools:clang_tidy_strict`
remains available for a standalone production pass.

Both clang-tidy commands use the parallel runner from the pinned LLVM toolchain,
with two processes by default. CI keeps this limit to control memory use. Each
completed file reports its elapsed time. Increase concurrency locally when
memory permits, or select individual source files for a quick iteration:

```bash
bazel run --config=ci-debug //tools:clang_tidy -- --jobs=4
bazel run --config=ci-debug //tools:clang_tidy_strict -- --jobs=4
bazel run --config=ci-debug //tools:clang_tidy -- src/runtime/file.cc
bazel run --config=ci-debug //tools:clang_tidy -- --profile src/runtime/file.cc
```

These commands reuse the prepared compilation database and generated inputs;
keep them in the same configuration. Use `--jobs=1` to minimize concurrent memory
use. `--profile` reports aggregated native check timings to identify expensive
checks. A source selection still checks all of that file's compile variants.
After changing a shared header, analyze its affected source files or run the
complete scope. In CI a pull request checks the translation units it changes;
`main` and every other run check all of them, ordinary, strict-production and
fuzz.

Every enabled check is an error. Both configurations report diagnostics in
first-party headers as well as source files; headers under `external/` and
generated headers under `bazel-out/` are excluded. Strict production checks add
the static analyzer's C++ checkers, `this auto` for capturing lambda coroutines
(their captures then live in the coroutine frame), unused Seastar futures, and
move, copy and redundancy checks to the baseline. Checks are listed one by one,
apart from static-analyzer families, so a toolchain upgrade cannot enable new
ones.

## Protocol models

`specs/` holds TLA+ models of protocols whose correctness depends on the order of
their steps. The model checker takes every order a small instance allows, with
crashes, power losses and damaged blocks between any two steps. It needs `java` on
the path (CI uses 17); the driver downloads the pinned checker once, into
`.cache/tlc`.

```bash
python3 tools/run_tlc.py                        # what a pull request runs
python3 tools/run_tlc.py --tier nightly         # larger sizes and random walks
python3 tools/run_tlc.py --case without-chain   # one case, by name
```

Each model's `cases.json` lists its cases. A case holds, or names the one property
it must break: leaving out any rule of the protocol has to break something, and a
state that a check relies on has to be reached. The driver fails a case that gives
any other answer, and refuses a model with a rule, an invariant or a property that
no case breaks. `--logs` keeps the checker's output, with the steps that lead to a
violation.

A model also holds runs of the code that implements it, under `traces/`: the steps
that a test observed on its simulated device and told its callers, one a line. The
checker must find a behaviour of the model that takes every step of a run, and must
refuse the altered copies of it that `cases.json` lists, each at the step it names.
A test keeps the checked-in runs true to the code. After a change to the order of
steps, write them anew and ask the model:

```bash
runs="$(mktemp -d)"
bazel build //src/simulation/tests:journal_trace_test
TEST_SRCDIR="${PWD%/*}" TEST_WORKSPACE="${PWD##*/}" KWAQUE_TRACES="${runs}" \
  bazel-bin/src/simulation/tests/journal_trace_test -- -c1 -m512M
python3 tools/run_tlc.py --traces "${runs}"
```

A run that the model refuses is reported with the first step it does not allow.
`KWAQUE_SWEEP_OFFSET` picks other random runs.

A change to a protocol's order of steps changes its model first. CI checks the
models when they, the driver or the workflow change.

## Package

Build the shipped artifact with the release configuration, and test it with
`ci-release`, which tells the tests the build uses the native allocator:

```bash
bazel build --config=release //:kwaque_tar //:kwaque_tar_sha256
bazel test --config=ci-release //bazel/packaging:all
```

The package tests assert the exact file layout, the libraries and glibc version
each binary needs, the checksum, and that the extracted broker starts and stops
cleanly; under the native allocator it starts the installed production
configuration. A scheduled job builds the release package twice, on separate
runners from separate checkout paths and output bases, and requires
byte-identical archives.

## Pre-commit hooks

```bash
pre-commit install        # run the hooks on every commit
pre-commit run --all-files
```

The hooks cover merge-conflict markers, large added files, line endings,
whitespace, end-of-file newlines, Python formatting and lint, C++ and Protobuf
formatting, Bazel formatting and lint, and generated-artifact checks. Hook
revisions are frozen to commits. They require `pre-commit` on the host.
Continuous integration enforces the formatting, lint and generated-artifact checks
but not the merge-conflict, large-file, whitespace, line-ending and end-of-file
hooks.

## Repository layout

| Path | Contents |
|---|---|
| `src/base` | Compiler attributes, strong byte and count types, typed errors, results, logging, build metadata, and the fixed metric descriptor inventory. |
| `src/config` | Bootstrap configuration schema, YAML decoding, validation, redacted rendering. |
| `src/runtime` | Shard ownership and lifecycle, typed runtime failures, cross-shard value rules, statically dispatched runtime contracts, owner-local operation statistics, and production clock, timer, random, file, network, and DNS mechanisms. |
| `src/bytes` | Immutable fragmented buffers, bounded construction and scatter export, checked parsing, fuzzing, and benchmarks. |
| `src/resource` | Workload classes, process/shard resource ownership, native memory admission, and bounded work queues. |
| `src/admin` | Administrative HTTP service, health and version responses, metric registration. |
| `src/broker` | Broker assembly: entry point, application ownership, ordered startup and stop, data directory and PID files, host checks, the storage budget plan, the store step and its judgement, the storage stage and its failure actions, the fatal action, the damage marker and the stall judge's composition, the crash tracker and recorder. |
| `src/simulation` | Deterministic scheduler, virtual time and timers, counter-addressed randomness, replayable faults, fake files/network/DNS, structured-event capture, and owner-local metrics. |
| `src/observability` | Bounded typed structured events, canonical event logs, and owner-stamped sinks. |
| `src/codec` | Checksums, digests, cooperative work accounting, and the envelope and frame codecs. |
| `src/compression` | Compression of record batches. |
| `src/model` | Records, batches, identities and positions, and their codecs. |
| `src/storage` | The storage engine: the write-ahead log, segments, checkpoints, recovery, devices and space. |
| `src/protocol` | The control codecs over the Protocol Buffers schemas. |
| `src/raft` | The metadata journal: the records of its files and of snapshots, the log of each group a shard holds, its making, the writer that makes records durable, the start that reads its files and repairs the last one, the snapshots that let a log be cut, the reclaimer that gives files and memory back before proposals wait for them, and the driver that applies what a group of one voter committed. `src/broker/shard_metadata.h` composes one a shard. |
| `src/metadata` | What the metadata's commands say and do: their encoding, the state a group's commands make and its place in a snapshot, and the machine that the journal's driver applies them to. The commands, the objects and `apply` are pure: they see no clock, configuration, storage or journal. |
| `src/cluster`, `src/replication`, `src/range`, `src/consumer`, `src/cloud`, `src/security` | Packages reserved for components not yet built; each holds only its `BUILD` file. |
| `docs/` | The guides: getting started, installation, configuration, operations, troubleshooting, development and the protocol boundary. |
| `proto/` | Versioned Protocol Buffers control schemas and their generated-code consumers. |
| `conf/` | Example broker configuration. |
| `bazel/` | Build rules, dependency declarations, third-party overlays, packaging, rule probes. |
| `tools/` | Repository scripts: formatting, static analysis, compilation database, integrity checks. |
| `specs/` | TLA+ models of protocols, with the cases that check them. |
| `tests/smoke/` | Subprocess tests that exercise the built broker as a process. |

### Dependency direction

Every package is private by default. A package exposes a target to others only
with an explicit `visibility` attribute, and an undeclared cross-package
dependency fails at analysis time. `//bazel/tests:visibility_policy_test`
asserts that. Two rules follow:

- Dependencies flow toward `src/base`. Nothing depends on `src/broker`, which is
  the assembly point where concrete services are wired together.
- Prefer the narrowest visibility that works. Exposing a target to one consuming
  package is better than making it public.

The package graph must stay acyclic; `//tools:check_bazel_package_cycles`
enforces this and runs in continuous integration.
