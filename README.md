# Kwaque

> You can't break Kwaque with an earthquake.

**The self-governing trust layer for AI data.**

AI products run on live data: the model calls to bill, the actions agents take,
the signals models act on. Kwaque is an open-source data streaming platform
built to carry that data and to be trusted with it. Every event stays in order,
none is lost or stored twice, and the cluster runs itself: streams divide and
merge as their traffic moves, machines join and leave without anyone moving
data, and every decision the system makes on its own is recorded with its
reason.

Kwaque is written in C++ on a thread-per-core runtime and licensed under
Apache 2.0. It is in early development; [Status](#status) says what runs today.

## Why a new platform

A data streaming platform keeps events in order, stores them safely and lets any
program read them again later. The common design divides each stream into a
fixed number of partitions when the stream is created, and keeps each partition
whole on particular machines. That design was right for its time. Four of its
consequences have since become the limits of every system built on it:

- **Capacity is chosen on the first day.** A stream's partition count can grow
  but never shrink, and growing it moves keys to other partitions, which breaks
  the order of their events.
- **Adding a machine means moving data.** A new machine takes no load until
  whole partitions are copied onto it.
- **Recovery copies whole partitions.** A lost machine leaves every partition it
  held one copy short until someone reassigns each one and it is copied in full.
- **One controller coordinates everything.** A single active controller keeps
  the record of every stream and machine and applies changes one at a time.

These belong to the design, not to an implementation, so a faster engine on the
same design keeps them. Kwaque changes the design: the unit of storage is a
small segment instead of a whole partition, and the cluster balances on its own.

## What trust means

Trust in Kwaque means five things: four promises about the data it holds, and
governance for the AI agents that use it.

| Promise | What it means |
|---|---|
| **Durable** | A write is confirmed only once it is on disk on every copy. After a crash, Kwaque verifies what it finds on disk before trusting it. |
| **Exact** | Events that share a key stay in order however their stream is divided and redivided, and a retried write is never stored twice. |
| **Self-governing** | Streams split and merge as traffic changes, machines join and leave without anyone moving data, and no single controller stands in the way. |
| **Explainable** | Every automatic decision to split, merge, place or repair data is recorded with what triggered it, what was checked and what happened. Each kind of decision can run in recommend-only mode before Kwaque acts on its own. |
| **Governed** | Identity, budgets, an audit trail and a kill switch for the agents that write and read, enforced inside the platform where the data lives, rather than in a gateway in front of it. |

## How it works

### Records, segments, ranges and topics

- A **record** is a key, a value and headers.
- A **segment** is an ordered run of records. It takes new records until it
  reaches its size or its age, is then **sealed**, and never changes again.
- A **range** owns a contiguous share of a topic's keys and keeps their records
  in order, as a series of segments.
- A **topic** is a named set of ranges that together cover every key.

Each segment is copied to its own set of machines, independently of every other
segment. What is copied, placed and repaired is therefore always one small
segment, never a topic's whole history.

### Ranges split and merge

A range that carries too much traffic is sealed, and two child ranges take
over, each with half of its keys. Two neighbouring halves that fall quiet are
sealed, and one range takes over both. A range is always sealed before its
successors accept data, so the records of a key stay in order across every
split and merge. Only the ranges involved change; the rest of the topic carries
on. One limit remains: a single very busy key cannot be divided, since dividing
it would break its order.

### Balanced by design

Every new segment is placed on machines with room for it. Segments open all the
time, so load spreads across the cluster as it is written: a machine added
today takes new segments today, and nothing old has to move. When a machine
fails, its open segments are sealed at the last point every surviving copy
agrees on and writing continues on a healthy set of machines. Sealed segments
that lost a copy are restored in the background, below live traffic, one small
piece at a time; each piece never changes, so a repair can be verified, paused
and resumed.

### No single controller

The record of what exists and where it lives is cut into a fixed number of
slices. Each slice is kept by its own small group of machines, which agree on
every change with the Raft consensus algorithm. A topic's settings and each of
its ranges land in different slices, so changes to them do not queue behind
one another, and one very large topic spreads its bookkeeping across many
groups.

### Confirmed means on disk, on every copy

Each copy of an open segment makes a batch durable in one place before it
reports back: a small batch in its write-ahead log, whose bytes the segment file
takes later, and a large one in the segment file itself. The writer is
confirmed only when every copy has done so. Every batch carries a checksum, and
after a crash each machine verifies what it finds before it serves it. A
storage device that fails is set aside while the rest keep serving; a failure
Kwaque cannot serve past ends the process with a stated status, and the next
start recovers from what the devices hold.

### One thread per core

Each core runs one thread with its own memory, its own connections and its own
queue of work. Cores share nothing and pass messages instead of taking locks,
and there is no garbage collector to pause them. Storage I/O bypasses the
operating system's cache, and every kind of work runs within a fixed memory
budget, so behaviour stays predictable under load.

## Built for AI workloads

AI teams need a data streaming platform they can trust without staffing it.
Their data grows several times over in a year, their traffic swings hard within
a day, and few of them want a team whose whole job is keeping the platform
alive. Kwaque is being built for the data an AI product cannot afford to lose,
double or reorder:

- usage and billing events, where no model call can go uncounted;
- messages between services and agents, with their history kept for replay;
- live signals for models, delivered while they are still fresh.

## Status

Kwaque is in early development and is not ready for production use. Today the
repository holds one broker:

- a storage engine on every core of a machine: a write-ahead log with group
  commit, segments, checkpoints, and crash recovery that verifies what it reads;
- the broker process, which opens the store, starts the engine on every core at
  once, sets aside a failed data device and ends itself with a stated status
  when a storage failure leaves it nothing to serve;
- operator commands that initialize a store and add a device, and an
  administrative listener for health, version and metrics;
- a deterministic simulation of time, files, the network and faults, under which
  the storage engine is tested.

Replication across machines, ranges that split and merge, the sharded metadata
groups, the client protocol and agent governance are designed and not yet built.

## Getting started

```bash
bazel build --config=dev //:kwaque
bazel-bin/src/broker/kwaque --smp 1 --initialize-store
bazel-bin/src/broker/kwaque --smp 1
# In another shell:
curl -s http://127.0.0.1:7825/v1/health/ready
```

[Getting started](docs/getting-started.md) covers the build host and a first
run; [Installation](docs/installation.md) covers the release package and the
hosts it runs on.

## Documentation

| Guide | What it covers |
|---|---|
| [Getting started](docs/getting-started.md) | Building from source and running one broker |
| [Installation](docs/installation.md) | The release package, runtime hosts, host checks and I/O calibration |
| [Configuration](docs/configuration.md) | The bootstrap file and the runtime options |
| [Operations](docs/operations.md) | Signals, exit statuses, storage failures, health endpoints and operator commands |
| [Troubleshooting](docs/troubleshooting.md) | Symptoms, causes and fixes |
| [Development](docs/development.md) | Build configurations, tests, fuzzing, benchmarks, checks and the repository layout |
| [Protocol boundary](docs/protocol.md) | The control schemas and the record-batch formats |

## Project documents

- [Contributing](CONTRIBUTING.md)
- [Security policy](SECURITY.md)
- [Dependency baseline](DEPENDENCIES.md)
- [Third-party software](THIRD_PARTY.md)
- [Code of conduct](CODE_OF_CONDUCT.md)

## Acknowledgements

Kwaque runs on [Seastar](https://github.com/scylladb/seastar), the
thread-per-core asynchronous runtime developed and maintained by ScyllaDB. The
broker builds against the [Seastar fork maintained by
Redpanda](https://github.com/redpanda-data/seastar), whose additional runtime
work Kwaque uses directly. Thank you to both projects, and to the maintainers of
every dependency listed in [THIRD_PARTY.md](THIRD_PARTY.md), for the work Kwaque
is built on.

## License

Kwaque's original work is licensed under the [Apache License 2.0](LICENSE).
Third-party dependencies remain subject to their respective licenses; see
[THIRD_PARTY.md](THIRD_PARTY.md) and [NOTICE](NOTICE).
