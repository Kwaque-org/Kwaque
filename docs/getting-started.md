# Getting started

Build Kwaque from source and run one broker on a development machine. To
install the released package on a server instead, see
[Installation](installation.md).

## Build hosts

The build fetches its own compiler, sysroot, and third-party sources, so no
project-specific system packages are needed. It does require:

| Tool | Why |
|---|---|
| A Bazel launcher honoring `.bazelversion` | Selects the pinned Bazel `9.2.0`. [Bazelisk](https://github.com/bazelbuild/bazelisk) is the supported way to get it. |
| `git` | Release builds record the revision and worktree state; other builds report `unknown`. |
| `make` | Several native dependencies build through their own configure/make scripts. |
| `perl` | OpenSSL's `Configure` script is Perl. |
| `python3` | Repository tooling and subprocess tests. |

64-bit Linux on x86-64 or AArch64. A first build compiles the whole dependency
graph, including Seastar and OpenSSL, and needs several gigabytes of disk in the
Bazel cache.

## First run

Build the broker and run it from the repository root with the committed
development configuration, which it reads from `conf/kwaque.yaml` by default:

```bash
bazel build --config=dev //:kwaque
bazel-bin/src/broker/kwaque --smp 1 --initialize-store
bazel-bin/src/broker/kwaque --smp 1
```

A broker opens only a store `--initialize-store` made (see
[Operator commands](operations.md#operator-commands)), which writes the shard's
metadata journal, 128 MiB at the example's sizes. Its first start writes the
shard's WAL files whole, about 1 GiB in `./data`,
and refuses with status 6 when its file system cannot hold them above the space
the broker keeps free (1 %, and at least 1 GiB). The development example
binds the administrative listener to `127.0.0.1:7825` and keeps its data in
`./data`, resolved against the directory the broker starts in. In another
shell:

```bash
curl -s http://127.0.0.1:7825/v1/health/live
curl -s http://127.0.0.1:7825/v1/health/ready
curl -s http://127.0.0.1:7825/v1/version
curl -s http://127.0.0.1:7825/metrics | head
```

Stop the broker with `Ctrl+C` or `SIGTERM`; it drains readiness, stops accepting
administrative connections, and exits zero.

Print build metadata without starting the reactor:

```bash
bazel-bin/src/broker/kwaque --version
```
