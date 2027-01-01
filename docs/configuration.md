# Configuration

The broker reads one bootstrap file, `conf/kwaque.yaml` relative to the working
directory unless `--config` names another. The package installs the production
example as `etc/kwaque/kwaque.yaml` and the development example as
`etc/kwaque/kwaque.development.yaml`; in the source tree they are
`conf/kwaque.production.yaml` and `conf/kwaque.yaml`. Every key sits under a
top-level `kwaque` mapping.

| Key | Default | Meaning |
|---|---|---|
| `schema_version` | required | Configuration schema; this broker accepts `1` |
| `data_directory` | `./data` | Broker state; must be absolute unless `developer_mode` is true |
| `admin.address`, `admin.port` | `127.0.0.1`, `7825` | Numeric listener address and port |
| `developer_mode` | `false` | For development hosts only; see below |
| `storage_strict_data_init` | `false` | Require `.kwaque_data_dir` in the data directory |
| `crash_loop_limit` | `5` | Unclean exits before startup is refused; `null` disables |
| `diagnostic_memory_per_shard_bytes` | unset | Workload budget for system-allocator diagnostic builds |
| `storage` | required | The storage devices and the WAL's files, below |
| `metadata`, `topic_defaults`, `range` | their defaults | Validated groups, below |

`storage` holds:

| Key | Default | Bounds | Meaning |
|---|---|---|---|
| `devices` | required | 1 to 8 | The storage devices, each a mapping of the three keys below; exactly one has the `wal_control` or `all` role |
| `devices[].path` | required | | The device's root directory; absolute unless `developer_mode` is true, never starting with `~`, and no two the same |
| `devices[].role` | required | `data`, `wal_control`, `all` | What the device holds: segments, the WAL and control records, or both |
| `devices[].mount_marker` | unset | one file name | A file the operator makes at the root of the device's mounted file system; a start refuses with status 6 when it is missing, and `--initialize-store` makes no root where one is configured |
| `maximum_batch_bytes` | `1052672` | 4,096 to 8,388,808 | The largest batch any topic of the broker may be given, which every shard's memory is planned for; a topic is refused a larger one. A start is refused while the store has a topic that was ever allowed a larger one |
| `metadata_alignment_bytes` | `4096` | 4,096 to 65,536, a power of two | The alignment of the WAL's, the control records' and the metadata journals' writes |
| `wal_file_bytes` | `134217728` (128 MiB) | 16 MiB to 1 GiB, a multiple of 1 MiB | The size of each of a shard's WAL files |
| `wal_retained_files` | `8` | 2 to 64 | The WAL files a shard holds on its device from its first start |

`metadata` sizes each shard's metadata journal, the log that every metadata
command is made durable in before it counts, and says how long an idle producer
is kept:

- `ring_size` is the number of vnodes the cluster's metadata is divided among,
  spread over the shards. It is fixed when the store is made: a start with
  another value ends with status 6 and names both.
- `journal_file_bytes` and `journal_retained_files` are the files each shard
  makes at `--initialize-store` and uses again and again. Another size, or
  another number, is taken at a start, for the files that are not in use then: one
  in use keeps its size until a start finds that it was given back. A start that
  would leave fewer files than are in use and two besides is refused.
- `cohort_bytes` is the most one write of the journal holds;
  `pending_proposals` and `pending_proposal_bytes` are the commands a shard takes
  before others wait.
- `producer_expiration_ms` is how long a producer is kept that nobody uses,
  counted as every age is in the time that the broker serves. One goes sooner
  where producers fill three quarters of their part of a shard's metadata memory,
  which is an eighth of it, or that memory is seven eighths full: those that were
  idle the longest first, and none that was used in the last minute. A crash may
  forget uses of up to three quarters of that time; a stop writes them down.

The `topic_defaults` and `range` groups are optional too, and each key is checked
against its bounds, so a file written for the components that will read them is
accepted now. This broker reads two keys of `range`, for its storage budget plan:
`range.unsealed_bytes`, divided among the shards as the bytes each keeps in
unsealed segments; and `range.maximum_consume_streams`, the most consume streams
a shard serves, with no value the most its readers' budget serves.

`topic_defaults` are the settings of a topic whose creator names none. A start
refuses, with status 6 and the key's name, defaults that make no policy
together. A key that the file leaves out takes the default below, or less where
the keys it does set and `storage.maximum_batch_bytes` leave less: with
`retention_ms: 60000` alone, a segment's lifetime and the retry window are a
minute too. The startup policy record prints what they come to. A changed
default changes no topic that exists. Lifetimes, retention and the retry window
count the time the broker serves, not the date, so nothing ages while it is down
and a clock that is set wrong deletes nothing: a broker that was away for a week,
or a store brought back from a copy, has as much of each left as when it stopped.
A crash loses about the last five minutes of that time at the most.
`retention_bytes` is a whole topic's, all its ranges together.

| Key | Default | Bounds |
|---|---|---|
| `metadata.ring_size` | `256` | 1 to 4,096, a power of two |
| `metadata.journal_file_bytes` | 16 MiB | 4 MiB to 256 MiB, a multiple of 1 MiB, and at least four times `metadata.cohort_bytes` and what the shard's metadata groups write when a file is begun and when the oldest one is given back (16 KiB each, or a block of `storage.metadata_alignment_bytes` and up to 7 KiB more where that is larger) |
| `metadata.journal_retained_files` | `8` | 4 to 64 |
| `metadata.pending_proposals` | `1024` | 64 to 65,536 |
| `metadata.pending_proposal_bytes` | 4 MiB | 1 MiB to 64 MiB |
| `metadata.cohort_bytes` | 1 MiB | 256 KiB to 1 MiB, a multiple of 64 KiB |
| `metadata.producer_expiration_ms` | `86400000` | at least 60,000 |
| `topic_defaults.maximum_record_bytes` | `1048576` | 1 to 1,048,576, and no more than `maximum_batch_bytes` less 200 |
| `topic_defaults.maximum_batch_bytes` | `1052672` | 201 to 8,388,808, and no more than `storage.maximum_batch_bytes` nor than an empty segment of `segment_bytes` takes |
| `topic_defaults.segment_bytes` | `1000000000` | 1,048,576 to 2,000,000,000, and no more than `retention_bytes` |
| `topic_defaults.segment_lifetime_ms` | `3600000` | 60,000 to 31,536,000,000, and no more than `retention_ms` |
| `topic_defaults.retention_ms` | `604800000` | 60,000 to 3,153,600,000,000; `null` for no limit |
| `topic_defaults.retention_bytes` | `null` | 1,048,576 to 124,518,000,000,000, no less than `segment_bytes` and no more than 62,259 times it; `null` for no limit |
| `topic_defaults.retry_window_ms` | `86400000` | 60,000 to 31,536,000,000, and no more than `retention_ms` |
| `topic_defaults.retry_depth` | `8` | 1 to 32 |
| `range.stop_deadline_ms` | `20000` | 1,000 to 840,000 |
| `range.unsealed_bytes` | 10 GiB | 128 MiB to 1,024 GiB |
| `range.retention_sweep_interval_ms` | `300000` | 1,000 to 3,600,000 |
| `range.maximum_expiring_per_range` | `64` | 1 to 1,024 |
| `range.queue_requests` | `64` | 1 to 4,096 |
| `range.queue_bytes` | 4 MiB | 64 KiB to 64 MiB |
| `range.roll_rate_per_range_per_minute` | `1` | 1 to 60 |
| `range.roll_burst_per_range` | `2` | 1 to 16 |
| `range.roll_rate_per_shard_per_second` | `8` | 1 to 1,000 |
| `range.roll_burst_per_shard` | `16` | 1 to 1,024 |
| `range.placement_threshold_percent` | `1` | 0 to 100 |
| `range.placement_byte_cost_ps` | `500` | at least 1 |
| `range.placement_batch_cost_ns` | `5000` | at least 1 |
| `range.placement_minimum_load` | `100` | at least 1 |
| `range.maximum_consume_streams` | unset | 1 to 1,000,000 |
| `range.wheel_touches_per_task` | `256` | 1 to 65,536 |

Byte sizes are written as plain integers; the tables give larger defaults in
binary units for reading.

The file is one YAML 1.2 document of at most 64 KiB of UTF-8 text, nested at
most eight collections deep. Unknown and duplicate keys are rejected. Integers
are plain decimal without leading zeros or prefixes, booleans are `true` or
`false` (any of the three core capitalizations), and numbers and booleans must
be unquoted and untagged. A string that reads as another type, such as `123`,
must be quoted. Values are not shell words: a leading `~` is rejected rather
than expanded. The broker logs the absolute configuration path and data
directory it used.

The schema version is checked before any other key, so a file written for a
newer broker reports its version rather than its first unfamiliar key. Until the
first release, a change to the key set or to the meaning of a key edits version
1 in place.

Log levels are runtime options, not configuration: use
`--default-log-level` and `--logger-log-level kwaque-broker=debug`. List the
available loggers with `--help-loggers`.

The broker reads native runtime options from its command line and explicitly
selected `--io-properties` or `--io-properties-file` input. It does not load
personal `~/.config/seastar/seastar.conf` or `io.conf` files, and the two explicit
I/O sources cannot be combined. The mount points the I/O properties name for one
disk, joined with a `:` between each two as its queue's label, may hold 128
bytes; any shorter path on the same file system, or a link to one, names the
same disk. Enabled `--unsafe-bypass-fsync`,
`--kernel-page-cache`, and `--relaxed-dma` are rejected before reactor startup in
every broker profile.

Startup records the resolved profile, allocator/instrumentation capabilities,
requested runtime settings, and available observations before creating broker
data-directory state. The configuration checksum is SHA256 of the exact bytes
loaded for parsing; changing the file afterward affects a later launch, not the
current snapshot. Native settings such as device NOWAIT or successful NUMA binding
are marked unobserved where the option value cannot prove the result.
`developer_mode` changes no CPU placement, polling or allocator. It allows
relative data and device paths and a system-allocator build, bypasses crash-loop
limiting, logs shard memory below the recommended 1 GiB as a warning rather than
an error, and turns the store step's refusals of a device's deployment into
warnings: a file system that refuses direct I/O, btrfs, ZFS, tmpfs or hugetlbfs,
files that do no direct I/O, segments that cannot align to the device, a
control device whose direct I/O alignment is above
`storage.metadata_alignment_bytes`, and a loop device below a root that does not
do direct I/O on its backing file. Those weaken durability, so a production
host never sets it; a native DMA alignment above what a file takes is refused
in either mode. Non-loopback admin configuration emits an unauthenticated/TLS
exposure warning; the current admin API remains health, version, and metrics only.

Native-allocator broker builds abort when managed allocation cannot succeed after
reclaim. Configured admission limits still return typed errors, and injected
allocation failures remain exceptions for testing. System-allocator builds require
explicit `developer_mode: true` for diagnostic use and report native OOM abort as
unavailable. The presence-only `--abort-on-seastar-bad-alloc` option cannot disable
the broker default or enable native allocator behavior in a system-allocator build.

System-allocator diagnostic runs also require an explicit
`diagnostic_memory_per_shard_bytes`; the local example sets 512 MiB. Native builds
use observed allocator capacity even when that diagnostic setting is present.
With `storage_strict_data_init: true`, `.kwaque_data_dir` must already exist inside
the data directory before startup. The broker never creates this marker.
The operator must control the data directory and its parent paths; PID inode
checks protect cleanup identity, not arbitrary external directory replacement.

Production restart limiting defaults to `crash_loop_limit: 5`; developer mode
bypasses it. A start refused with status 6 or 13 is not counted, nor one a stop
request ended with status 0. Prepared crash reports and restart state are
created only after PID ownership, which is held through shutdown bookkeeping;
the restart state is kept after a clean stop, with no count, so a start never
needs room to count itself in it.

Startup reports read-only host checks for cgroup limits, descriptors, swap,
selected tuning state and, for each storage device, filesystem, free space and
matching device I/O configuration.
It does not tune the host or treat configured I/O rates as measured throughput.
The admin listener uses bounded connections, headers, metrics work and absolute
request lifetimes.
