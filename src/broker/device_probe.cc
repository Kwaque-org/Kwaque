#include "src/broker/device_probe.h"

#include "src/base/units.h"
#include "src/broker/off_shard_call.h"
#include "src/storage/footer_format.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_segment.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>

#include <sys/stat.h>
#include <sys/statfs.h>
#include <sys/syscall.h>
#include <sys/sysmacros.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <cstddef>
#include <exception>
#include <fcntl.h>
#include <optional>
#include <string_view>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace kwaque::broker {
namespace {

// The kernel's struct statx (include/uapi/linux/stat.h): the build's C
// library headers predate its direct I/O fields, and its layout is the
// kernel's ABI.
struct kernel_statx final {
    std::uint32_t mask;
    std::uint32_t block_size;
    std::uint64_t attributes;
    std::uint32_t links;
    std::uint32_t user;
    std::uint32_t group;
    std::uint16_t mode;
    std::uint16_t spare_mode;
    std::uint64_t inode;
    std::uint64_t size;
    std::uint64_t blocks;
    std::uint64_t attributes_mask;
    // Four timestamps of 16 bytes each.
    std::array<std::uint64_t, 8> times;
    std::uint32_t device_major_of_file;
    std::uint32_t device_minor_of_file;
    std::uint32_t device_major;
    std::uint32_t device_minor;
    std::uint64_t mount;
    std::uint32_t direct_io_memory;
    std::uint32_t direct_io_offset;
    std::array<std::uint64_t, 12> spare;
};
static_assert(sizeof(kernel_statx) == 0x100);
static_assert(offsetof(kernel_statx, direct_io_memory) == 0x98);
static_assert(offsetof(kernel_statx, direct_io_offset) == 0x9c);
// The mask bit for those two fields, from Linux 6.1.
constexpr std::uint32_t statx_direct_io_alignment = 0x00002000U;

// statx(2) on the probe file, and statfs(2) and stat(2) on its root, off the
// shard.
struct root_status_call final {
    root_status_call(
      const std::filesystem::path& probe_file,
      const std::filesystem::path& device_root) noexcept {
        keep(probe_file, probe);
        keep(device_root, root);
    }
    void run() noexcept {
        statx_result = static_cast<int>(::syscall(
          SYS_statx,
          AT_FDCWD,
          probe.data(),
          0,
          statx_direct_io_alignment,
          &status));
        statfs_result = ::statfs(root.data(), &system);
        stat_result = ::stat(root.data(), &root_status);
    }

    // Empty for a name too long to ask about, which every call then refuses.
    using name_text = std::array<char, PATH_MAX>;
    static void
    keep(const std::filesystem::path& path, name_text& text) noexcept {
        const auto& name = path.native();
        if (name.size() < text.size()) {
            std::copy(name.begin(), name.end(), text.begin());
        }
    }
    name_text probe{};
    name_text root{};
    kernel_statx status{};
    int statx_result{-1};
    struct ::statfs system{};
    int statfs_result{-1};
    struct ::stat root_status{};
    int stat_result{-1};
};

// One bounded sysfs attribute, without its trailing newline; nothing when it
// cannot be read.
std::optional<std::string> attribute(const std::filesystem::path& path) {
    const int descriptor = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (descriptor < 0) {
        return std::nullopt;
    }
    std::array<char, 64> buffer{};
    const auto read = ::read(descriptor, buffer.data(), buffer.size());
    ::close(descriptor);
    if (read < 0) {
        return std::nullopt;
    }
    std::string value{buffer.data(), static_cast<std::size_t>(read)};
    while (
      !value.empty()
      && (value.back() == '\n' || value.back() == ' ' || value.back() == '\0')) {
        value.pop_back();
    }
    return value;
}

std::string node_name(const block_node& node) {
    return node.name + " (" + node.device + ")";
}

} // namespace

namespace detail {

deployment_verdict
judge_deployment(const deployment_reading& reading, bool developer_mode) {
    deployment_verdict verdict;
    const std::string device = "storage device " + reading.root.native() + ": ";
    const auto refuse = [&](std::string text) {
        if (developer_mode) {
            verdict.warnings.push_back(
              device + std::move(text) + " (allowed by developer_mode)");
        } else {
            verdict.refusals.push_back(device + std::move(text));
        }
    };
    const auto warn = [&](std::string text) {
        verdict.warnings.push_back(device + std::move(text));
    };
    if (reading.open_error == EINVAL) {
        refuse(
          "its file system refuses O_DIRECT: the probe file's open failed "
          "with EINVAL");
    } else if (reading.open_error != 0) {
        warn(
          "the probe file could not be made (errno "
          + std::to_string(reading.open_error)
          + "), so its direct I/O is not known");
    }
    if (reading.filesystem_magic == btrfs_magic) {
        refuse(
          "it is on btrfs, which reports no STATX_DIOALIGN, buffers direct "
          "writes to files with data checksums and holds no zero-written "
          "block against a later write");
    } else if (reading.filesystem_magic == zfs_magic) {
        refuse(
          "it is on ZFS, which sends direct writes not aligned to its record "
          "size through its cache, ignores O_DIRECT in releases up to 2.2 and "
          "holds no zero-written block against a later write");
    } else if (
      reading.filesystem_magic == tmpfs_magic
      || reading.filesystem_magic == hugetlbfs_magic) {
        refuse(
          "it is on tmpfs or hugetlbfs, which keep no byte across a restart of "
          "the host and have no device below them");
    }
    if (reading.open_error == 0) {
        if (reading.statx.reported && reading.statx.offset == 0) {
            refuse(
              "its files do no direct I/O: statx reports "
              "stx_dio_offset_align 0 (data journaling, inline data, verity, "
              "or encryption without direct I/O on ext4)");
        } else if (!reading.statx.reported) {
            warn(
              "statx reports no STATX_DIOALIGN (a kernel before 6.1), so "
              "whether its files do direct I/O is not known");
        }
        const auto& native = reading.native;
        const auto largest = std::max(
          {native.memory, native.read, native.write, native.overwrite});
        if (largest > largest_native_alignment) {
            // In developer_mode too: no runtime file can be made there.
            verdict.refusals.push_back(
              device + "a native DMA alignment of " + std::to_string(largest)
              + " bytes is above the "
              + std::to_string(largest_native_alignment)
              + " a runtime file takes (memory " + std::to_string(native.memory)
              + ", read " + std::to_string(native.read) + ", write "
              + std::to_string(native.write) + ", overwrite "
              + std::to_string(native.overwrite) + ")");
        }
        const auto segment = storage::device_segment_alignment(
          {.read = byte_count{native.read},
           .write = byte_count{native.write},
           .overwrite = byte_count{native.overwrite},
           .direct_io_offset = byte_count{
             reading.statx.reported ? reading.statx.offset : 0U}});
        if (segment) {
            verdict.segment_alignment = *segment;
        } else if (reading.data_device) {
            refuse(
              "its segments cannot align to its native read, write and "
              "overwrite alignments ("
              + std::to_string(native.read) + ", "
              + std::to_string(native.write) + ", "
              + std::to_string(native.overwrite) + ") and stx_dio_offset_align "
              + std::to_string(reading.statx.offset)
              + ": no segment footer pads past "
              + std::to_string(storage::maximum_segment_alignment_bytes.value())
              + " bytes");
        }
    }
    if (reading.stack.anonymous) {
        warn(
          "it is on an anonymous device (an overlay or a network file "
          "system), so the block stack below it cannot be told");
    }
    for (const auto& node : reading.stack.nodes) {
        if (node.loop_direct_io == false) {
            refuse(
              "it is on loop device " + node_name(node)
              + " with dio 0, whose flush is one fsync of its backing file "
                "through that file's page cache");
        }
    }
    if (reading.stack.truncated) {
        warn(
          "its block stack has more than " + std::to_string(block_stack_bound)
          + " nodes; the rest were not walked");
    }
    return verdict;
}

block_stack
walk_block_stack(dev_t device, const std::filesystem::path& kernel_root) {
    block_stack stack;
    std::error_code error;
    const auto entry
      = kernel_root / "sys/dev/block"
        / (std::to_string(major(device)) + ":" + std::to_string(minor(device)));
    auto first = std::filesystem::canonical(entry, error);
    if (error) {
        stack.anonymous = true;
        return stack;
    }
    std::vector<std::filesystem::path> pending{std::move(first)};
    std::vector<std::filesystem::path> walked;
    while (!pending.empty()) {
        auto at = std::move(pending.front());
        pending.erase(pending.begin());
        if (std::ranges::find(walked, at) != walked.end()) {
            continue;
        }
        if (stack.nodes.size() == block_stack_bound) {
            stack.truncated = true;
            break;
        }
        walked.push_back(at);
        block_node node;
        node.name = at.filename().native();
        node.device = attribute(at / "dev").value_or("?");
        node.partition = std::filesystem::exists(at / "partition", error);
        if (const auto dio = attribute(at / "loop/dio")) {
            node.loop_direct_io = *dio == "1";
        }
        if (node.partition) {
            // A partition's directory is in its disk's.
            if (
              auto disk = std::filesystem::canonical(at.parent_path(), error);
              !error) {
                pending.push_back(std::move(disk));
            }
        }
        std::vector<std::filesystem::path> below;
        for (std::filesystem::directory_iterator slaves{at / "slaves", error};
             !error && slaves != std::filesystem::directory_iterator{};
             slaves.increment(error)) {
            std::error_code resolved;
            auto target = std::filesystem::canonical(slaves->path(), resolved);
            if (!resolved) {
                below.push_back(std::move(target));
            }
        }
        error.clear();
        std::ranges::sort(below);
        for (auto& next : below) {
            pending.push_back(std::move(next));
        }
        stack.nodes.push_back(std::move(node));
    }
    return stack;
}

} // namespace detail

seastar::future<deployment_reading> probe_deployment(
  std::filesystem::path root,
  bool data_device,
  bool keep,
  std::filesystem::path kernel_root,
  seastar::abort_source* abort) {
    deployment_reading reading;
    reading.root = root;
    reading.data_device = data_device;
    const auto path = root / std::string{storage::local_deployment_probe_name};
    seastar::file native;
    try {
        native = co_await seastar::open_file_dma(
          path.native(),
          seastar::open_flags::rw | seastar::open_flags::create
            | seastar::open_flags::truncate);
    } catch (const std::system_error& failed) {
        reading.open_error = failed.code().value();
    }
    const bool opened = static_cast<bool>(native);
    if (opened) {
        reading.native = {
          .memory = native.memory_dma_alignment(),
          .read = native.disk_read_dma_alignment(),
          .write = native.disk_write_dma_alignment(),
          .overwrite = native.disk_overwrite_dma_alignment()};
    }
    std::exception_ptr stopped;
    try {
        off_shard_call<root_status_call> asked{path, root};
        co_await asked.run(abort);
        if (
          opened && asked->statx_result == 0
          && (asked->status.mask & statx_direct_io_alignment) != 0) {
            reading.statx = {
              .reported = true, .offset = asked->status.direct_io_offset};
        }
        if (asked->statfs_result == 0) {
            reading.filesystem_magic = static_cast<std::uint64_t>(
              asked->system.f_type);
        }
        // A root that cannot be read says nothing of what is below it.
        if (asked->stat_result == 0) {
            reading.stack = detail::walk_block_stack(
              asked->root_status.st_dev, kernel_root);
        }
    } catch (...) {
        stopped = std::current_exception();
    }
    if (opened) {
        try {
            co_await native.close();
        } catch (...) {
        }
    }
    // Seastar makes the file before it asks for O_DIRECT, so a refused open
    // can leave it too.
    if (!opened || stopped || !keep) {
        try {
            co_await seastar::remove_file(path.native());
        } catch (...) {
        }
    }
    if (stopped) std::rethrow_exception(stopped);
    co_return reading;
}

} // namespace kwaque::broker
