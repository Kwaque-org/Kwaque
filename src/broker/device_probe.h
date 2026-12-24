#pragma once

#include "src/storage/format_context.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>

#include <sys/types.h>

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

namespace kwaque::broker {

// The DMA alignments Seastar reports for a file opened with O_DIRECT: what a
// runtime file is made with.
struct direct_io_alignments final {
    std::uint64_t memory{0};
    std::uint64_t read{0};
    std::uint64_t write{0};
    std::uint64_t overwrite{0};
    bool operator==(const direct_io_alignments&) const = default;
};

// statx(2) with STATX_DIOALIGN on the probe file. `reported` is whether the
// returned mask carries STATX_DIOALIGN: a kernel before 6.1 never sets it. An
// offset alignment of 0 with the mask set means the file does no direct I/O.
struct direct_io_statx final {
    bool reported{false};
    std::uint32_t offset{0};
};

// One node of the block stack below a root, as sysfs names it.
struct block_node final {
    // The node's directory name: "nvme0n1p3", "dm-0", "loop0".
    std::string name;
    // Its "major:minor", from its dev attribute.
    std::string device;
    bool partition{false};
    // A loop device's loop/dio: whether it does direct I/O on its backing
    // file. Nothing for another kind of node.
    std::optional<bool> loop_direct_io;
};

// The walk from a root's st_dev through /sys/dev/block, each partition's
// parent disk and each node's slaves/, at most 16 nodes.
struct block_stack final {
    // No /sys/dev/block entry: an overlay, a network file system or another
    // anonymous device, whose stack cannot be told.
    bool anonymous{false};
    // The walk stopped at its bound with nodes left.
    bool truncated{false};
    std::vector<block_node> nodes;
};

// What the deployment probe read on one device root.
struct deployment_reading final {
    std::filesystem::path root;
    // A data device's segments take the segment alignment.
    bool data_device{true};
    // errno of the probe's O_DIRECT open, or 0 when it opened.
    int open_error{0};
    direct_io_alignments native;
    direct_io_statx statx;
    // statfs(2)'s f_type, when read.
    std::optional<std::uint64_t> filesystem_magic;
    block_stack stack;
};

// A refusal names the device and the values; under developer_mode each is a
// warning instead, but for a native alignment no runtime file can be made with.
struct deployment_verdict final {
    std::vector<std::string> refusals;
    std::vector<std::string> warnings;
    // What a data device's segments align to (storage::
    // device_segment_alignment()); nothing when the probe file did not open or
    // that is refused.
    std::optional<storage::storage_alignment> segment_alignment;
};

// statfs(2)'s f_type of the file systems refused by type: btrfs, which reports
// no STATX_DIOALIGN yet buffers direct writes to checksummed files, and ZFS,
// whose unaligned direct writes go through its cache and which holds no
// zero-written block.
inline constexpr std::uint64_t btrfs_magic = 0x9123683E;
inline constexpr std::uint64_t zfs_magic = 0x2fc12fc1;
// tmpfs and hugetlbfs, which have no device below them; Seastar's open forgives
// either one's refusal of O_DIRECT.
inline constexpr std::uint64_t tmpfs_magic = 0x01021994;
inline constexpr std::uint64_t hugetlbfs_magic = 0x958458f6;
// More than a runtime file is made with: its constructor refuses it.
inline constexpr std::uint64_t largest_native_alignment = 128 * 1024;
inline constexpr std::size_t block_stack_bound = 16;

namespace detail {

// Judges one device's readings, as evaluate_host_checks judges its snapshot.
[[nodiscard]] deployment_verdict
judge_deployment(const deployment_reading& reading, bool developer_mode);

// Walks the block stack below the device `device` (a root's st_dev) under
// `kernel_root`, where sysfs is mounted at sys/.
[[nodiscard]] block_stack
walk_block_stack(dev_t device, const std::filesystem::path& kernel_root);

} // namespace detail

// Probes one device root, under its lock, before any runtime file opens on
// it: creates the probe file (storage::local_deployment_probe_name) with
// Seastar's O_DIRECT open and reads its DMA alignments and statx's direct I/O
// alignments; and, whether or not that file could be made, the root's file
// system type and its block stack. With `keep`,
// the probe file stays for the caller to open through the shard's file
// system for the stall judge's idle probe, and to remove when it releases the
// lock; otherwise it is removed here. Its statx(2) and statfs(2) run off the
// shard (off_shard_call); a request on `abort` ends that wait and throws, the
// file removed. Never throws for what it reads.
[[nodiscard]] seastar::future<deployment_reading> probe_deployment(
  std::filesystem::path root,
  bool data_device,
  bool keep,
  std::filesystem::path kernel_root,
  seastar::abort_source* abort);

} // namespace kwaque::broker
