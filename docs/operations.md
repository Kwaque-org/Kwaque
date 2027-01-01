# Operations

How a broker behaves as a process: its signals, exit statuses, storage failures,
service-manager notifications, health endpoints, and the operator commands that
run instead of a broker.

## Process contract

Signals:

| Signal | Effect |
|---|---|
| `SIGTERM`, `SIGINT` | Drain and stop; a repeated signal does not escalate |
| `SIGHUP` | Ignored; the configuration is static, so restart to apply changes |
| `SIGKILL` | Immediate termination; the next start sees an unclean exit |

Exit statuses are stable, so a service manager can decide whether to restart:

| Status | Meaning | Retry? |
|---|---|---|
| 0 | Clean stop, or a stop requested before startup completed | |
| 1 | Unexpected failure; a storage device the broker cannot serve without failed or stalled; a WAL, control record or metadata journal operation was refused memory or room; or descriptors ran out at a start, or stayed short for 20 seconds | Yes |
| 2 | Invalid command line | No |
| 6 | Invalid configuration or runtime options; a store the configuration does not describe (none made yet, an unfinished initialization, another broker's, another shard count's or another `metadata.ring_size`) or of a format this build does not know; a missing mount marker, a refused deployment, or permission or space refused where the broker cannot go without | No; fix the configuration, the host or the command |
| 10 | Another process owns the data directory (`kwaque.pid` is locked) | No |
| 11 | The crash-loop limit refused startup | No; inspect `crash_reports` |
| 12 | The CPU lacks instructions the broker was built for | No |
| 13 | The store is damaged; `.kwaque-store-damaged` names what was found | No; inspect, repair or quarantine, then remove the file |
| Killed by `SIGABRT` | An internal failure; a crash report is kept | Yes |

A start refused with status 6 or 13 is no crash: it leaves no crash report and
does not count toward the crash-loop limit, so every try says what to change.
Nor is a start that a stop request ended with status 0: an operator's stop is no
unclean exit. One killed before it ended, or whose stop failed, stays counted.

A storage failure ends the broker only when it cannot serve past it. A failed
write or sync on the WAL and control device, a device failure on a device that
holds control records, the last data device set aside, and a write-side
operation a device holds for 20 seconds each end it with status 1, with no drain
and no crash report: the next start recovers from what the devices hold. An
operation counts as held only while its device completes no other write or sync
of the same shard, so a device that is merely busy ends nothing. A data device
that fails while other data devices serve is set aside on every shard and stays
aside until the broker restarts, which tries it again; the line naming it is
logged as `storage device set aside`, and an operation left hanging on it ends
nothing but may hold a stop. A device that carries no write is probed once a
second with a write and a sync of a block of its own: a probe that fails its
device is a write failure there, and one that fails for anything else is made
again the next second. A write-side operation held for 5 seconds while its
shard completes nothing else there takes the device out of placement on every
shard, until it ends. A device that runs out of space takes no new
segments. When a shard has opened no file for 20 seconds since an open was
refused for want of descriptors, the broker ends with status 1 and names
`RLIMIT_NOFILE`'s soft and hard values. Damage ends it with status 13 and writes
`.kwaque-store-damaged`.

Each end writes one `kwaque storage failure` line to standard error, and one with
status 1 or 13 also shuts every connection, since a process with input or output
in flight on a failed device can stay after it has ended. The line names the
cause and the status first:

| `cause=` | `status=` | What it was |
|---|---|---|
| `device` | 1 | A device failed, named by `device=`, its index in `storage.devices`, and `path=` where the failure says which |
| `process` | 1 | No device failed: an operation the broker cannot go on without was refused memory, room or descriptors |
| `stall` | 1 | A device held an operation for 20 seconds, or the end of the process itself was held that long in a write; `ending=[...]` then says what it was ending for |
| `damage` | 13 | Stored bytes are damaged, at the place it names |
| `defect` | `SIGABRT` | An internal failure |

The first failure decides the line and the status. Damage found while the broker
is already ending for something else still leaves `.kwaque-store-damaged`, and
the next start ends with status 13, as long as the marker is written in time: an
end for a stall waits at most a second for a marker being written. The line of a
stall is not written when standard error is a regular file, whose write could
wait for the same device.

A start goes on the same way without a data device that fails at any of the
calls it makes there, while another data device is left: its root and mount
marker, its lock, the direct I/O probe, its identity and the walk of what it
holds. One error line names it, `storage device set aside`, with its index in
`storage.devices`, its path, the cause (`io_error`, `read_only`, `gone` or
`permission`) and the call that failed (`call=`), and the next start tries it
again. The same line names a device a running broker sets aside, with the shard
that met the failure (`shard=`) in place of the call. The same failure on the
control device or the last data device ends the start, each named: with status 6
for a permission refused, which no restart frees, and otherwise with status 1.
Space sets no device aside, since a device set aside is not read and so nothing
on it could be freed. A start uses a data device with no room for its
`kwaque.pid` without it, as it uses any device with no room for the probe's
file, and a warning says so (`storage device used without its lock`, with its
index, path, lock file and cause); the data directory's lock and each device's
store identity still refuse another broker. No room for the control device's
`kwaque.pid`, or for any device's in a command, ends with status 6. A root or a
mount marker that is missing, or that is not the directory or file the
configuration names, always refuses the start with status 6, before any lock is
taken.

A start that finds damage nothing in the broker can decide ends with status 13
and writes `.kwaque-store-damaged`, deleting nothing: corrupt, malformed or
truncated store content, another store's record, a file or an identity missing
from what holds data, a record a later stamp proves damaged, two copies that
differ, a claim its target cannot hold, a prepared segment a WAL record says was
written, a seal it cannot prove, or a control record older than its store: a WAL
file newer than the record's head that holds a group of its own (a newer file
that holds none is a rotation a crash cut short, and is removed). The marker and
the error line name the place:
the device, its path and the file, or the shard with the segment as its directory
is named and the offset at which what stopped the start begins, the WAL file and
position, the checkpoint, or the decision record. A marker that cannot be written
whole is told with the first step that failed (`damage marker not written`, or
`marker_failed=` on the line of an end), and the status stands; the file refuses
every start even when its text could not be written, as on a full file system. A
record of a format this build does not know is not damage: its bytes are whole,
so the start ends with status 6 and no marker, naming the place, for a build that
reads it. A start refused for permission, for space on the control device, for
its own memory budget or for a fixed bound the store is past, which the line
names, ends with status 6, since no restart frees any of them; a device failure
the start cannot set aside, or descriptors that ran out, end it with status 1,
whatever it was reading. The first shard whose start is refused stops every
other shard's start at its next step, and its verdict is the one the start ends
with.

Each shard keeps its metadata in a journal of its own on the device that holds
the control records, in `shards/<shard>/metadata`: a fixed set of files, made
whole by `--initialize-store` and used again and again, and beside them the
snapshots of its groups. Once the store is open, and before any storage engine
starts, every shard reads its journal, all at once and changing nothing, and the
start goes on only when each is sound: everything that a later write or a footer
proves was durable is there, the ring is the configured `metadata.ring_size`, and
the shard holds exactly the groups that are its own. A quiet journal is proven
within a second, and at a stop. One `metadata_journal_read` line a
shard gives the files, bytes and records it read, its groups, the snapshots they
were given back from, the damaged places it passed over and the time, and one
`metadata_journal_start` line says that it serves, with a `metadata_state_start`
line of the topics, ranges, segments and producers it has and the memory they take
of what there is for them. Then:

- What follows it, which nothing proves was durable, is written over, and one
  warning, `metadata journal tail`, says where it was: `cut short`, as a crash
  leaves a write that was never answered, or `damaged`, when a command of the last
  second before the crash may have been in it.
- Damage in bytes that no group needs any more is passed over with one warning,
  `metadata journal damage that no group needs`, and counted in
  `kwaque_metadata_journal_damaged_spans`.
- Damage that lost something a group needs ends the start with status 13 and
  `.kwaque-store-damaged`, whichever shard it is on. A start reads such a journal
  a second time first, so that one bad read marks nothing. So does a journal that
  is missing where a start once ran, one that is another shard's or another
  store's, and one of whose files there are two copies.
- A place that the device does not read is as good as damaged where no group needs
  it. Where one does, the start ends as any failure of the device does.
- A command that this build does not know, or that no build should have made, is no
  damage, since its bytes are the ones that were committed: status 6 with nothing
  written, and a build that takes it starts on the store as it is.
- A shard without a journal, or with what is left of a header, on whose store no
  start ever ran is an initialization that did not end: status 6, and
  `--initialize-store` finishes it.

A shard holds the state of its groups in memory too, within a bound that the
startup storage plan gives it: `metadata_state_bytes`, 75 MiB for a shard of 1 GiB
at the defaults. Above fifteen sixteenths of that, what would make the state grow
is refused, and what ends or frees something goes on; `metadata state near its
bound` says when seven eighths are passed, and `metadata state left its bound`
when that is over. A start does not refuse a store for being above its bound, as
one is whose shards were given less memory than before: the journal does with less
for its groups' logs, once it has snapshotted some of them, and `metadata state
above its bound` says by how much. Where that is not enough either, the start
changes nothing and ends with status 6, once every shard has read its journal:
`metadata start refused` names the shard that holds the most and what it holds,
and the error line the least shard memory with room for it.

A start that makes files of the set says so in `metadata journal files made`, and
one that has no room for some in `metadata journal files not made`: a later start
makes them, but with fewer than four none goes on. Files of a snapshot that could
not be removed, at a start or behind a newer snapshot, are told by `metadata
snapshot files not removed` and removed by a later start.

Every age in the metadata is counted in the time its shard has served, which the
journal keeps: each command holds it, a shard that is given none for five minutes
makes one of its own, and so does a stop after more than a second without one. The
date is written beside it for people and decides nothing.

What the metadata takes away it says in one `metadata_decision` event, once the
command that did it is durable: `expire_segments`, for `retention_time`,
`retention_bytes` or both; `trim_range` and `declare_lost`, for an
`operator_request`; and `expire_producers`, once for all that a pass removed
because they were `idle` or made room for others (`memory`). A segment that was
ended though it could have gone on is one too, `begin_roll`, with the reason
`idle_age`, `admin`, `policy`, `device_low` or `device_stalled`. The event names
the range, how many segments or producers it was, their bytes, the offsets from
`expected` to `actual` that it was about, and the command's place in its group's
log; of producers it has their number alone. A crash may lose the event, and
never what it tells: a range keeps the last four reasons why records left it,
each with the policy that allowed it or the operator's own words, and no start
tells one again.

What a client's command does to a topic is one `metadata_command` event, once it
is durable, and so is each step that the broker then takes: `create_topic`,
`seal_topic`, `delete_topic` and `alter_topic_policy`, and `seal_range`,
`delete_range`, `update_range_policy`, `topic_sealed` and `purge_topic`. It names
the topic, the range where there is one, the vnode and the command's place in its
log. One that another command overtook in the log has the outcome that refused it,
such as `stale_epoch` with the version it was made over (`expected`) and the one
that was there (`actual`). For each of a topic's own there is also a line with the
topic's name and, of a client's, its request, who asked and why:
`metadata_topic_made`, `metadata_topic_altered`, `metadata_topic_sealing`,
`metadata_topic_sealed`, `metadata_topic_deleted` and `metadata_topic_purged`. The
caller's words are escaped, so a line is one line whatever they hold.

An altered policy is the topic's at once, and each of its ranges goes on by the one
that it has until it is given the new one. A policy that would keep records for a
shorter time, or fewer of them, is refused unless the request says that data may
expire, since a sweep follows and nothing brings the records back. So is a shorter
retry window of a topic that has a size to keep to, since nothing goes by its size
before that window is over. A policy that lets a topic hold more is refused where
the shards have no room for that. `metadata_topic_made` has the fields that the
topic's creator named, and `metadata_topic_altered` each that became other than it
was, by its key of `topic_defaults`, as in `retention_ms=604800000(default)->3600000`;
`(default)` marks one that nobody named.

A stop closes the journals after the storage engines and before the store's locks
are let go. While a shard's commands have waited for a second for room in its
journal, readiness is withdrawn with the reason `journal_ceiling`, and one
`metadata journal ceiling` line says how many of its files are in use, whether
files or memory are what is short (`short_of`), and of memory what its groups'
logs hold and may (`history_bytes`), which group holds the oldest file, and which
group's snapshot was refused last and for what, if the last one was. The first
refusal of a snapshot is a `metadata snapshot refused` line of its own. A write of
the journal that takes longer than a second is told by a `metadata journal write
slow` warning, at most one in 10 s with the number not told since, and one held
for 20 s ends the broker as any storage write does.

A store's first start makes each shard's WAL files and control reserve whole,
`storage.wal_retained_files` files of `storage.wal_file_bytes` and about 1.25
MiB a shard. Before it writes any of them, and before `--initialize-store`
writes anything, the broker reads the free space of the device that holds the
control records: when it cannot hold them, and for `--initialize-store` the
shards' metadata journals, `metadata.journal_retained_files` files of
`metadata.journal_file_bytes` a shard, above the space the broker keeps free
(1 % of the filesystem, and at least 1 GiB), it ends with status 6, naming the
device, the bytes it needs and the bytes available. A later start never refuses
for it. A WAL file or reserve a start could not make
for want of space is counted as owed, so no segment is promised those bytes,
and is made again once the filesystem has room. Each segment is promised its
space a step at a time, 8 MiB by default and less when a shard's share is
short, so a device can hold many open segments; a segment that cannot have its
next step takes no more data: an append that needs the step is refused as one
for a new segment.

Once the storage engines are ready, the broker reads each filesystem that holds
a storage device once a second and shares what may still be promised among the
shards. Its first reading is taken before the broker is ready, and a first reading the
filesystem refuses ends the start with status 1. A later reading it refuses
leaves its devices taking no new segment until one succeeds;
three passes in a row that fail inside the broker itself end it as an internal
defect, with a crash report.

Each change of a storage device's state across the shards is one
`device_state_changed` event and one `storage device state` log line naming the
device's index in `storage.devices`, its path, the state and its cause, the
filesystem's reading (its bytes and its inodes) and the thresholds it was
judged by. The states, worst
last, are `low` (no room left to promise, for `space` or `inodes`), `stale` (no
recent reading, `unsampled`), `full` (a write was refused for `space` or by a
`quota`) and `in_service` once none holds on any shard. A worse state is told
at once and a better one only after 10 s with nothing worse held: the state
told then is the worst held within those 10 s, so a filesystem hovering at its
limit is told twice, not once a second. A device's filesystem whose readings
stop coming is `stale` within 3 s, whatever stopped them. A device set aside
after a failure is one `set_aside` event, naming the failure, beside its
`storage device set aside` line. A device taken out of placement for a held
operation is told by its metric alone, as `stalled`, with no event.

A shard whose WAL holds `storage.wal_retained_files` files that it cannot
reclaim refuses new appends that need another WAL file. The first refusal
writes one `storage wal ceiling` line naming the files, the limit, the segment
whose first PREPARE holds the oldest file and where that PREPARE begins, a
device set aside when it holds that segment, and why reclaiming removed
nothing more; readiness is withdrawn with the reason `wal_ceiling`. Once the
ceiling clears and 10 s pass with no refusal, one `storage wal ceiling ended`
line gives the episode's length, its refusals and how often it cleared inside
it. Seals that wait for a place among the segments a restart named write one
line when they start waiting and one when they stop.

Every metric the endpoint serves is named with the `kwaque_` prefix. Storage
metrics, each device labeled by its index in `storage.devices`, with a series
for each configured device only:
`kwaque_storage_device_state` (healthy 0, alert 1, low 2, stale 3, full 4,
stalled 5, failed 6),
`kwaque_storage_device_share_bytes` (what the shards may still promise),
`kwaque_storage_device_available_bytes` and
`kwaque_storage_device_capacity_bytes` (the filesystem's last reading),
`kwaque_storage_space_sample_failures_total`,
`kwaque_storage_space_shortfall_bytes` (WAL files and control reserves the
shards are short of now), `kwaque_storage_start_remaining_entries` (catalog
entries the start under way has yet to finish, 0 once it ends) and
`kwaque_storage_wal_renames_refused_total` (WAL renames,
and WAL files and directories to make, refused for space with nothing changed,
each retried: a count that grows while the filesystem shows room is a quota or a
full directory the free space cannot show). Devices on one filesystem each report its share,
available bytes and capacity, so those are not summed over devices. A device
is in alert when its filesystem's bytes neither in use nor promised (the
available bytes less what segments and WAL files are still owed) are fewer than
5 % of its size or 2 GiB, whichever is larger, or when fewer than 5 % of its
inodes are free; an alert refuses nothing.

Metadata metrics, summed over the shards:
`kwaque_metadata_journal_writes_total`, `kwaque_metadata_journal_records_total`,
`kwaque_metadata_journal_bytes_total` and
`kwaque_metadata_journal_write_microseconds_total`, whose ratios are the records,
bytes and time of one commit write (entries carried forward and the markers of
snapshots, which give files back, are written like commands and counted with
them; zeroing a file, the footers that say how far one is durable and the records
that begin one are not, but the time that a commit waited for its file is);
`kwaque_metadata_journal_waiting_proposals` (commands that wait to be taken),
`kwaque_metadata_journal_files` (files in use),
`kwaque_metadata_journal_damaged_spans` (what the last start passed over),
`kwaque_metadata_snapshots_total` and `kwaque_metadata_snapshot_bytes_total`.

Of the metadata itself there are fourteen more, none with a name or an identity in
it: `kwaque_metadata_commands_total` and `kwaque_metadata_commands_refused_total`
count the commands answered since the start, `kwaque_metadata_commands_exhausted_total`
those refused for want of metadata memory, and
`kwaque_metadata_command_microseconds_total`, over the first two together, is how
long one takes. `kwaque_metadata_commands_timed_out_total` counts those that their
callers' deadlines ended with no answer; a request that is only to be validated is
counted by none. `kwaque_metadata_topics`, `kwaque_metadata_ranges` (those not
sealed), `kwaque_metadata_segments` and `kwaque_metadata_producers` are what there
is, and `kwaque_metadata_state_bytes` what it takes of
`kwaque_metadata_state_limit_bytes`. `kwaque_metadata_state_reserved_bytes` is what
all topics of the broker may come to hold by their policies, and
`kwaque_metadata_state_unreserved_bytes` what is left for more on the shard that
has the least, both counted by shard 0: a topic is refused by this, and not by
what there is.
`kwaque_metadata_served_seconds` is the time that ages are counted in, as shard 0
has it. It stands still while the broker is down, which is why a segment of last
week may still be there.

Of the I/O scheduler's metrics the broker keeps `kwaque_io_queue_total_bytes`
and `kwaque_io_queue_total_operations`, each by device queue and by the
scheduling group that issued the I/O, and `kwaque_io_queue_flow_ratio` by
device queue; it drops the others, so the series a shard registers stay within
what the metrics endpoint serves at eight devices. A queue's series carry its
mount points as one label, joined by `:`; a start whose I/O properties name
mount points longer than 128 bytes for one queue ends with status 6. A disk is
the device its mount point is on, so any shorter path on that file system, or a
link to one, names the same disk.

The broker reports to the service manager named by `NOTIFY_SOCKET`, as
`sd_notify(3)` describes: `STATUS=` as each start step after the admin listener
begins, `READY=1` with `STATUS=serving` once the start has ended, and
`STOPPING=1` as soon as a stop is requested. While a start's file operations
advance, it extends the start timeout by 30 seconds (`EXTEND_TIMEOUT_USEC`)
every 5 seconds, so `TimeoutStartSec` ends only a start whose work has stopped;
nothing is extended once a stop is requested.

A stop first takes readiness down, tells the service manager, and closes
admission on every shard: requests already accepted still complete. The storage
engines then stop on every shard at once, each closing its writable segments 128
at a time, then the metadata journals close, and the store's locks are
released. A step that fails does not stop
the rest: every step still runs and the broker exits with status 1. A stop ends
early only as a serving broker would: a write-side operation a device holds for
20 seconds, or a failure the broker cannot serve past, ends it with status 1,
and damage with status 13. Otherwise the service manager's `TimeoutStopSec` ends
a stop that hangs, and the next start recovers it as a crash. The package
includes a reference systemd unit, `share/kwaque/systemd/kwaque.service`, for a
broker installed under `/opt/kwaque`
and running as the `kwaque` user. It uses `Type=notify`, restarts the broker
after an unexpected failure (status 1), and keeps a broker that cannot start from
restarting in a loop with `RestartPreventExitStatus=2 6 10 11 12 13`. Its
`TimeoutStopSec` leaves room for a full drain: a broker killed while draining
counts toward its crash-loop limit.

Health endpoints:

- `/v1/health/live` returns 200 from the moment the admin listener starts
  until the broker stops, including while it drains. A liveness failure means the
  process should be restarted.
- `/v1/health/ready` returns 200 only after startup completes and 503 from the
  start of drain. Route traffic by readiness.
- Readiness is also withdrawn while any shard holds a reason, such as
  `wal_ceiling`, a WAL at its retained limit, or `journal_ceiling`, a metadata
  journal with no room. The 503 names each reason and
  the indexes of the devices it is held for, as `"reasons"` and `"devices"`.
  Readiness returns only 10 s after the last shard released the last reason,
  so it changes at most twice in 10 s however often a reason comes and goes;
  in those 10 s the reason is also listed under `"restoring"`.
- The admin listener starts after the short startup stages and before the ones
  that grow with stored data: opening the store, reading the metadata journals
  and starting the storage engines on every shard, whose first start writes each shard's WAL files and control
  reserve whole (about 1 GiB a shard at the defaults). Liveness answers
  through them; readiness waits for them. Before the
  listener starts, liveness requests are refused, so give a supervisor a
  startup allowance, such as a Kubernetes `startupProbe` on
  `/v1/health/live`, rather than a short liveness deadline.
- Every endpoint answers `HEAD`. Errors are RFC 9457 problem documents
  (`application/problem+json`) with a stable `code` member; other methods on a
  known path return 405 with `Allow: GET, HEAD`.

The data directory holds `kwaque.pid`, an exclusive lock for the broker's
lifetime; each storage device's root holds one too, or shares the data
directory's. A start never removes a `kwaque.pid` it found, and keeps those it
made once it opened the store, so a clean stop removes none: its lock is let go
and the file stays, so that a device with no room left can be locked again. A
start that ends before it opens the store removes only the files it made. The
text of a `kwaque.pid` no process locks names the last process that locked it.
The data directory also holds `.kwaque-crash-loop`, where each start counts
itself before it does anything else and a clean stop leaves no count. It is
written over the block it already holds and kept, so a start counts itself in it
with no room left. A start that must make it and is refused space or quota there
ends with status 6, naming the data directory.
A start creates neither the data directory nor a device root:
`--initialize-store` does, private to its owner, and only where no mount marker
is configured. At startup the
broker raises its open-file soft limit to the hard limit; a limit below 10,000
is reported as an error and below 200,000 as a warning, so set `LimitNOFILE` or
the equivalent high enough for the deployment.

## Operator commands

Each command runs instead of a broker and exits. It holds the data directory's
lock and every storage device's lock for its run, so a command refuses while a
broker runs and a broker refuses while a command runs (status 10). A command
never starts crash tracking, the admin listener, readiness or the service
manager notification, so a failed command never counts toward the crash-loop
limit. Its arguments are checked before it makes or locks anything, and a command
that is refused leaves no directory it made. Its outcome is printed on standard
output; the log is on standard error. A command that a stop interrupts did not
do what it was asked, and ends with status 1.

| Command | Effect |
|---|---|
| `--initialize-store [--cluster-id <uuid>]` | Makes the store on every configured device and each shard's metadata journal, or finishes an interrupted initialization with the identities and the journals it finds, minting only what no device holds. A complete store that matches the configuration is left as it is. Prints the cluster, broker and device identities and the shard count. Refused with 13 while `.kwaque-store-damaged` exists; damage that it finds itself ends it with status 6 and marks nothing, which is a start's to do |
| `--initialize-store --add-device <path>` | Adds the configured data device at `<path>`, which must be empty, to a complete store |

A start opens only a complete store that matches the configuration: one
cluster and one broker across the devices, each device in its configured role
and metadata alignment, and the shard count the store was made with. The shard
count follows the host unless `--smp` pins it, and a store made with one count
refuses another, naming the `--smp` value to start with, so a production
broker pins `--smp`. With `storage_strict_data_init` on, as the shipped
production configuration sets it, `.kwaque_data_dir` must already exist in the
data directory; the operator makes it on the mounted file system, and nothing
in Kwaque creates it. Containers run `--initialize-store` before the broker and
test its exit status.
