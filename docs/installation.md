# Installation

What a Kwaque host needs, how to install the release package, and how the broker
grades the host when it starts.

## The release package

The archive contains the broker and its CPU-checking launcher, `iotune`, the
production configuration as `etc/kwaque/kwaque.yaml` with the development
example beside it, a reference systemd unit, the README and these guides under
`docs/`, project license and notice files, and upstream license material for
every dependency compiled or linked into the binaries. The installed configuration keeps its data in `/var/lib/kwaque` and
requires its mount marker there. Make the marker on the mounted file system,
initialize the store once, then run the broker:

```bash
touch /var/lib/kwaque/.kwaque_data_dir
bin/kwaque --config etc/kwaque/kwaque.yaml --initialize-store
bin/kwaque --config etc/kwaque/kwaque.yaml
```

## Runtime hosts

Kwaque supports 64-bit Linux on Westmere-class x86-64 processors and ARMv8-A
AArch64 processors with CRC and cryptography extensions. The `kwaque` entry point
checks the required CPU instructions before loading the native broker. Keep the
packaged `bin/kwaque` and `bin/kwaque_native` together; launch through `kwaque`
so the prerequisite check runs first.

Packaged binaries need glibc 2.34 or newer and the host's `libgcc_s.so.1`.
Everything else, including OpenSSL and the C++ runtime, is linked into them; the
package tests reject any other host library, a run path, or a newer glibc symbol.
A Linux 5.15 or newer kernel is the supported baseline for the Seastar runtime.

Seastar's default reactor backend is `linux-aio`. The broker also accepts
`--reactor-backend=epoll`. It refuses the `io_uring` backends outside
`developer_mode`: the kernel lets a process end before the writes it gave them
have, and such a write may land over what the next start wrote.

Put the data directory on a local XFS filesystem; ext4 works but is reported as
a warning. Storage I/O bypasses the page cache, so tmpfs, overlayfs and network
filesystems are not supported. Outside `developer_mode` the store step refuses,
with status 6, a storage device that breaks that contract where it can tell:
btrfs, ZFS, tmpfs and hugetlbfs roots; a root that refuses `O_DIRECT` or whose
`statx` reports a direct I/O offset alignment of 0 (a kernel that reports none
is a warning); native or direct I/O
alignments above 128 KiB, a data device's segment alignment above 32 KiB, and
a WAL and control device whose direct I/O offset alignment exceeds
`storage.metadata_alignment_bytes`; and a loop device below the root that does
not do direct I/O on its backing file. With `developer_mode` each is a warning,
but for a native alignment above 128 KiB, which no file can be opened with. What
it cannot tell, such as a hypervisor's cache or a thin pool below the root, is
the operator's to rule out. The directory must be writable by the broker's user.
The broker needs no root privileges, device access, or privileged ports.
Two capabilities help: `CAP_SYS_NICE` lets Seastar raise its timer threads to
real-time priority, and `CAP_IPC_LOCK` with a large enough `RLIMIT_MEMLOCK`
allows `--lock-memory`. The reference systemd unit grants both.

Hosts must provide enough unlocked memory for the selected Seastar
`--memory` value; production CPU, memory-locking, and filesystem tuning is not
yet automated. Native-allocator builds derive workload admission from the
smallest shard-local allocator after Seastar applies `--memory`. The broker
reserves a reactor headroom of 16 MiB plus Seastar's page-descriptor array (32
bytes a 4 KiB page, in a power-of-two span of pages; the headroom is 32 MiB at
1 GiB a shard) and a separate 6 MiB for admin state per shard before dividing
the eight workload budgets. The start derives each shard's storage budget plan
from those budgets before admin, and refuses with status 6
a shard too small for its metadata journal, one writable segment, one seal of a
failed segment or a start over its derived catalog, naming the workload class, the budget and the
shortfall. The refusal also names the shard's memory and the least memory
whose plan holds (180 MiB a shard natively at the defaults), searched up to the
host's physical memory in the 2 MiB steps Seastar gives a shard its memory in;
when the shortfall is in descriptors, it names the least open-file soft limit
whose plan holds instead. A start whose plan holds makes no such search and
logs its plan in the `startup storage plan` record; below 1 GiB per shard the
start logs that 1 GiB is recommended and goes on. System-allocator builds use
`diagnostic_memory_per_shard_bytes` as a cooperative workload budget;
`--memory` does not cap their process allocations.

In a container, the cgroup's CPU set and memory limit bound the broker; choose
`--smp` and `--memory` within them. Under Kubernetes on Linux 6.12 through 7.0,
except long-term releases that carry the scheduler fix, Seastar enables
`--overprovisioned` by itself to avoid a scheduler deadlock.

### Host checks

At startup the broker grades the host and each configured storage device, and
logs one `host check` line per item. The grades are advice: none of them stops
startup, and the broker changes no host setting except raising its own open-file
soft limit.

The host is graded once:

| Check | Recommended | When not met |
|---|---|---|
| `host_physical_memory_bytes` | Readable | Warning |
| `cgroup_memory_limit_bytes` | Readable | Warning |
| `host_memory_mib_per_cgroup_cpu` | At least 2048 MiB per available CPU | Warning |
| `cgroup_effective_cpuset_cpus` | Readable | Warning |
| `cgroup_cpu_quota_millicores` | Readable | Warning |
| `cgroup_version` | Readable | Warning |
| `descriptor_limits` | Open-file soft limit of at least 200,000, after it is raised to the hard limit | Warning; error below 10,000 |
| `swap_bytes` | Readable | Warning |
| `swappiness` | `vm.swappiness` = 1 | Warning |
| `aio_max_nr` | `fs.aio-max-nr` of at least 10,000,137 | Warning |
| `clocksource` | `tsc` on x86-64, `arch_sys_counter` on AArch64 | Warning |
| `transparent_hugepages` | `always` or `madvise` | Warning |
| `io_calibration_configured` | An I/O properties file (see below) | Warning |

Each storage device is graded by its directory, and each line names its device.
Devices on one filesystem
share its `filesystem`, `disk_free_bytes` and `io_calibration_device` lines,
which name every device on it:

| Check | Recommended | When not met |
|---|---|---|
| `filesystem` | XFS | Warning on ext4; error on any other filesystem |
| `disk_free_bytes` | At least 10 GiB free | Warning |
| `io_calibration_device` | Properties for the device's filesystem, with finite rates | Warning |
| `device_root` | A directory whose device and inode are readable | Warning |

With the `linux-aio` backend each shard asks for 11,026 kernel AIO control blocks:
1,024 for storage, 2 for preemption and 10,000 for networking. When
`fs.aio-max-nr` is lower, Seastar shrinks the networking share or, below the
minimum, refuses to start.

### I/O calibration

Seastar schedules disk I/O from measured device rates. Without them it treats
the disk as unlimited, so foreground and background work compete without bounds
when the disk saturates. Measure the storage devices once with the packaged
`iotune`, while the broker is stopped, giving one `--evaluation-directory` per
configured device (it measures each filesystem once), and pass the result at
every start:

```bash
bin/iotune --evaluation-directory /var/lib/kwaque \
  --properties-file /etc/kwaque/io-properties.yaml
bin/kwaque --config /etc/kwaque/kwaque.yaml \
  --io-properties-file /etc/kwaque/io-properties.yaml
```

With the reference systemd unit, set
`KWAQUE_ARGS=--io-properties-file /etc/kwaque/io-properties.yaml` in
`/etc/default/kwaque`.

The broker's metrics label each queue's I/O with the mount points its
properties name, joined by `:`. A start ends with status 6 when they pass 128
bytes for one queue. A disk is the device its mount point is on, so any shorter
path on that file system, or a link to one, names the same disk.

A storage device on a file system of its own needs that file system mounted
before the broker starts. Give it a `mount_marker`, a file the operator makes at
the root of the mounted file system, which every start requires, and list its
path in the unit's `RequiresMountsFor=` beside `/var/lib/kwaque`. Without
either, a `nofail` mount that comes up late leaves an empty directory there: the
start refuses it with status 6, and `--initialize-store` would make a store
under the mount point.
