#include "src/broker/device_probe.h"
#include "src/storage/local_paths.h"

#include <seastar/core/coroutine.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>
#include <sys/stat.h>
#include <sys/sysmacros.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace {
using kwaque::broker::block_stack;
using kwaque::broker::deployment_reading;
using kwaque::broker::deployment_verdict;
using kwaque::broker::direct_io_alignments;
using kwaque::broker::detail::judge_deployment;
using kwaque::broker::detail::walk_block_stack;

// A directory of its own under the test's temporary directory.
class scratch final {
public:
    scratch() {
        auto pattern = (std::filesystem::temp_directory_path()
                        / "kwaque-device-probe-XXXXXX")
                         .native();
        if (::mkdtemp(pattern.data()) == nullptr) {
            throw std::runtime_error("mkdtemp");
        }
        root_ = pattern;
    }
    scratch(const scratch&) = delete;
    scratch& operator=(const scratch&) = delete;
    ~scratch() {
        std::error_code ignored;
        std::filesystem::remove_all(root_, ignored);
    }
    [[nodiscard]] const std::filesystem::path& path() const { return root_; }

    void link(std::string_view at, std::string_view target) const {
        const auto where = root_ / at;
        std::filesystem::create_directories(where.parent_path());
        std::filesystem::create_symlink(target, where);
    }
    void file(std::string_view at, std::string_view contents) const {
        const auto where = root_ / at;
        std::filesystem::create_directories(where.parent_path());
        std::ofstream{where} << contents << '\n';
    }
    void directory(std::string_view at) const {
        std::filesystem::create_directories(root_ / at);
    }
    // A tree written by `link`, `file` and `dir` lines.
    void build(std::istream& manifest) const {
        std::string line;
        while (std::getline(manifest, line)) {
            if (line.empty() || line.front() == '#') {
                continue;
            }
            std::istringstream fields{line};
            std::string kind;
            std::string at;
            std::string value;
            fields >> kind >> at >> value;
            if (kind == "link") {
                link(at, value);
            } else if (kind == "file") {
                file(at, value);
            } else if (kind == "dir") {
                directory(at);
            } else {
                throw std::runtime_error("unknown manifest line: " + line);
            }
        }
    }

private:
    std::filesystem::path root_;
};

std::vector<std::string> names(const block_stack& stack) {
    std::vector<std::string> walked;
    for (const auto& node : stack.nodes) {
        walked.push_back(node.name);
    }
    return walked;
}

// Readings of an ext4 root on a disk that does direct I/O at 4 KiB.
deployment_reading healthy() {
    deployment_reading reading;
    reading.root = "/var/lib/kwaque/data";
    reading.native = {
      .memory = 4096, .read = 4096, .write = 4096, .overwrite = 4096};
    reading.statx = {.reported = true, .offset = 512};
    reading.filesystem_magic = 0xEF53;
    reading.stack.nodes.push_back(
      {.name = "nvme0n1",
       .device = "259:0",
       .partition = false,
       .loop_direct_io = {}});
    return reading;
}

bool names_device(const deployment_verdict& verdict) {
    for (const auto& line : verdict.refusals) {
        if (!line.starts_with("storage device /var/lib/kwaque/data: ")) {
            return false;
        }
    }
    return true;
}

// A loop device at 7:0 whose loop/dio is `dio`, with a partition 259:300 of
// it and a dm device 252:0 over each.
void loop_tree(const scratch& tree, std::string_view dio) {
    tree.link("sys/dev/block/7:0", "../../devices/virtual/block/loop0");
    tree.link(
      "sys/dev/block/259:300", "../../devices/virtual/block/loop0/loop0p1");
    tree.link("sys/dev/block/252:0", "../../devices/virtual/block/dm-0");
    tree.link("sys/dev/block/252:1", "../../devices/virtual/block/dm-1");
    tree.file("sys/devices/virtual/block/loop0/dev", "7:0");
    tree.file("sys/devices/virtual/block/loop0/loop/dio", dio);
    tree.directory("sys/devices/virtual/block/loop0/slaves");
    tree.file("sys/devices/virtual/block/loop0/loop0p1/dev", "259:300");
    tree.file("sys/devices/virtual/block/loop0/loop0p1/partition", "1");
    tree.file("sys/devices/virtual/block/dm-0/dev", "252:0");
    tree.link("sys/devices/virtual/block/dm-0/slaves/loop0", "../../loop0");
    tree.file("sys/devices/virtual/block/dm-1/dev", "252:1");
    tree.link(
      "sys/devices/virtual/block/dm-1/slaves/loop0p1", "../../loop0/loop0p1");
}

bool refused(const kwaque::broker::deployment_verdict& verdict) {
    return !verdict.refusals.empty();
}

} // namespace

SEASTAR_TEST_CASE(device_probe_refuses_a_file_that_does_no_direct_io) {
    auto reading = healthy();
    BOOST_CHECK(!refused(judge_deployment(reading, false)));
    const auto least = judge_deployment(reading, false).segment_alignment;
    BOOST_CHECK(least && least->bytes() == kwaque::byte_count{4096});
    reading.statx.offset = 0;
    const auto verdict = judge_deployment(reading, false);
    BOOST_CHECK(refused(verdict));
    BOOST_REQUIRE_EQUAL(verdict.refusals.size(), 1U);
    BOOST_CHECK(names_device(verdict));
    BOOST_CHECK(
      verdict.refusals[0].find("stx_dio_offset_align 0") != std::string::npos);
    // An O_DIRECT open the file system refuses.
    reading = healthy();
    reading.open_error = EINVAL;
    BOOST_CHECK(refused(judge_deployment(reading, false)));
    // tmpfs and hugetlbfs have no device below them.
    for (const auto magic :
         {kwaque::broker::tmpfs_magic, kwaque::broker::hugetlbfs_magic}) {
        reading = healthy();
        reading.filesystem_magic = magic;
        BOOST_CHECK(refused(judge_deployment(reading, false)));
    }
    co_return;
}

SEASTAR_TEST_CASE(device_probe_refuses_btrfs_and_zfs_outside_developer_mode) {
    for (const auto magic :
         {kwaque::broker::btrfs_magic, kwaque::broker::zfs_magic}) {
        auto reading = healthy();
        // As btrfs and ZFS before 2.3.2 do, with no STATX_DIOALIGN.
        reading.statx = {};
        reading.filesystem_magic = magic;
        const auto verdict = judge_deployment(reading, false);
        BOOST_CHECK(refused(verdict));
        BOOST_CHECK(names_device(verdict));
        const auto allowed = judge_deployment(reading, true);
        BOOST_CHECK(!refused(allowed));
        BOOST_CHECK(allowed.refusals.empty());
        BOOST_CHECK_EQUAL(allowed.warnings.size(), 2U);
    }
    co_return;
}

SEASTAR_TEST_CASE(device_probe_bounds_the_alignments_before_a_runtime_file) {
    auto reading = healthy();
    reading.native.read = reading.native.write = reading.native.overwrite
      = 64 * 1024;
    // Above what a segment footer pads to on a data device; fine elsewhere.
    BOOST_CHECK(refused(judge_deployment(reading, false)));
    reading.data_device = false;
    BOOST_CHECK(!refused(judge_deployment(reading, false)));
    // Above what a runtime file is made with, on any device, and judged
    // without making one.
    reading.native.memory = 256 * 1024;
    const auto verdict = judge_deployment(reading, false);
    BOOST_CHECK(refused(verdict));
    BOOST_CHECK(verdict.refusals[0].find("262144") != std::string::npos);
    // statx's offset alignment joins the segment alignment.
    reading = healthy();
    reading.statx.offset = 16 * 1024;
    const auto aligned = judge_deployment(reading, false);
    BOOST_CHECK(!refused(aligned));
    BOOST_REQUIRE(aligned.segment_alignment.has_value());
    BOOST_CHECK(
      aligned.segment_alignment->bytes() == kwaque::byte_count{16 * 1024});
    co_return;
}

SEASTAR_TEST_CASE(device_probe_reports_what_it_cannot_tell) {
    auto reading = healthy();
    reading.statx = {};
    auto verdict = judge_deployment(reading, false);
    BOOST_CHECK(!refused(verdict));
    BOOST_CHECK_EQUAL(verdict.warnings.size(), 1U);
    reading = healthy();
    reading.stack = {.anonymous = true, .truncated = false, .nodes = {}};
    verdict = judge_deployment(reading, false);
    BOOST_CHECK(!refused(verdict));
    BOOST_CHECK_EQUAL(verdict.warnings.size(), 1U);
    // Every refusal is a warning under developer_mode, but for an alignment no
    // runtime file can be made with: the first one opened there would end the
    // process.
    reading = healthy();
    reading.statx.offset = 0;
    verdict = judge_deployment(reading, true);
    BOOST_CHECK(!refused(verdict));
    BOOST_CHECK_EQUAL(verdict.warnings.size(), 1U);
    reading.native.memory = 256 * 1024;
    verdict = judge_deployment(reading, true);
    BOOST_CHECK(refused(verdict));
    BOOST_CHECK_EQUAL(verdict.refusals.size(), 1U);
    BOOST_CHECK(names_device(verdict));
    BOOST_CHECK_EQUAL(verdict.warnings.size(), 1U);
    co_return;
}

SEASTAR_TEST_CASE(device_probe_finds_a_loop_device_without_direct_io) {
    for (const std::string_view dio : {"0", "1"}) {
        const scratch tree;
        loop_tree(tree, dio);
        // On the loop device, on a partition of it, and on dm devices over
        // either.
        for (const auto device :
             {makedev(7, 0),
              makedev(259, 300),
              makedev(252, 0),
              makedev(252, 1)}) {
            auto reading = healthy();
            reading.stack = walk_block_stack(device, tree.path());
            BOOST_REQUIRE(!reading.stack.anonymous);
            const auto walked = names(reading.stack);
            BOOST_CHECK(std::ranges::find(walked, "loop0") != walked.end());
            BOOST_CHECK_EQUAL(
              refused(judge_deployment(reading, false)), dio == "0");
        }
    }
    co_return;
}

SEASTAR_TEST_CASE(device_probe_decodes_the_device_number) {
    const scratch tree;
    tree.link(
      "sys/dev/block/259:300", "../../devices/virtual/block/nvme0n1p300");
    tree.file("sys/devices/virtual/block/nvme0n1p300/dev", "259:300");
    // Where st_dev / 256 and st_dev % 256 lead.
    const auto device = makedev(259, 300);
    const auto wrong = std::to_string(device / 256) + ":"
                       + std::to_string(device % 256);
    tree.link("sys/dev/block/" + wrong, "../../devices/virtual/block/other");
    tree.file("sys/devices/virtual/block/other/dev", wrong);
    const auto stack = walk_block_stack(device, tree.path());
    BOOST_REQUIRE_EQUAL(stack.nodes.size(), 1U);
    BOOST_CHECK_EQUAL(stack.nodes[0].name, "nvme0n1p300");
    BOOST_CHECK_EQUAL(stack.nodes[0].device, "259:300");
    co_return;
}

SEASTAR_TEST_CASE(device_probe_walks_a_captured_host_block_tree) {
    const scratch tree;
    const auto* sources = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    const auto prefix = sources && workspace
                          ? std::string{sources} + "/" + workspace + "/"
                          : std::string{};
    std::ifstream manifest{
      prefix + "src/broker/testdata/block_tree_lvm_crypt_partition.txt"};
    BOOST_REQUIRE(manifest.good());
    tree.build(manifest);
    // The root on LVM over dm-crypt over a partition of an NVMe disk.
    const auto stack = walk_block_stack(makedev(252, 1), tree.path());
    BOOST_CHECK(!stack.anonymous && !stack.truncated);
    BOOST_CHECK(
      names(stack)
      == (std::vector<std::string>{"dm-1", "dm-0", "nvme0n1p3", "nvme0n1"}));
    BOOST_REQUIRE_EQUAL(stack.nodes.size(), 4U);
    BOOST_CHECK(stack.nodes[2].partition);
    BOOST_CHECK_EQUAL(stack.nodes[3].device, "259:0");
    auto reading = healthy();
    reading.stack = stack;
    BOOST_CHECK(!refused(judge_deployment(reading, false)));
    // Its snap's loop device does no direct I/O.
    reading.stack = walk_block_stack(makedev(7, 0), tree.path());
    BOOST_CHECK(refused(judge_deployment(reading, false)));
    // A device with no entry is anonymous.
    BOOST_CHECK(walk_block_stack(makedev(0, 42), tree.path()).anonymous);
    co_return;
}

SEASTAR_TEST_CASE(device_probe_walks_the_hosts_own_root_without_privileges) {
    struct ::stat status{};
    BOOST_REQUIRE_EQUAL(::stat("/", &status), 0);
    const auto stack = walk_block_stack(status.st_dev, "/");
    BOOST_CHECK(!stack.truncated);
    // A disk, or a device sysfs does not name.
    BOOST_CHECK(
      stack.anonymous
      || (!stack.nodes.empty() && !stack.nodes.back().partition));
    co_return;
}

SEASTAR_TEST_CASE(device_probe_reads_a_real_root_and_removes_its_file) {
    const scratch root;
    const auto file
      = root.path() / std::string{kwaque::storage::local_deployment_probe_name};
    auto reading = co_await kwaque::broker::probe_deployment(
      root.path(), true, false, "/", nullptr);
    BOOST_CHECK_EQUAL(reading.root, root.path());
    if (reading.open_error == 0) {
        BOOST_CHECK(reading.native.write != 0 && reading.native.memory != 0);
        BOOST_CHECK(reading.filesystem_magic.has_value());
    }
    BOOST_CHECK(!std::filesystem::exists(file));
    // Kept for the idle probe, the file stays for its owner to remove.
    reading = co_await kwaque::broker::probe_deployment(
      root.path(), true, true, "/", nullptr);
    BOOST_CHECK_EQUAL(std::filesystem::exists(file), reading.open_error == 0);
}

// What the root alone tells is told whether or not the probe file could be
// made: a full device is judged by its file system and what is below it as it
// is when it has room.
SEASTAR_TEST_CASE(device_probe_judges_a_root_that_takes_no_file) {
    const scratch root;
    // A directory that holds something is there in the file's place.
    std::filesystem::create_directories(
      root.path() / std::string{kwaque::storage::local_deployment_probe_name}
      / "held");
    const scratch tree;
    struct ::stat status{};
    BOOST_REQUIRE_EQUAL(::stat(root.path().c_str(), &status), 0);
    loop_tree(tree, "0");
    const auto entry = "sys/dev/block/" + std::to_string(major(status.st_dev))
                       + ":" + std::to_string(minor(status.st_dev));
    // It may be the number of a device the tree has over the loop already.
    if (!std::filesystem::exists(tree.path() / entry))
        tree.link(entry, "../../devices/virtual/block/loop0");
    const auto reading = co_await kwaque::broker::probe_deployment(
      root.path(), true, false, tree.path(), nullptr);
    BOOST_CHECK_EQUAL(reading.open_error, EISDIR);
    BOOST_CHECK(reading.filesystem_magic.has_value());
    const auto walked = names(reading.stack);
    BOOST_CHECK(std::ranges::find(walked, "loop0") != walked.end());
    const auto verdict = judge_deployment(reading, false);
    BOOST_CHECK(std::ranges::any_of(verdict.refusals, [](const auto& said) {
        return said.contains("loop device loop0");
    }));
}

// A stop request while the probe waits for the root's file system ends it, and
// the file goes with it, kept or not. The test directory takes the probe's
// direct I/O file, as every native storage test's does: one that refused it
// would leave nothing to interrupt.
SEASTAR_TEST_CASE(device_probe_interrupted_leaves_no_file) {
    const scratch root;
    const auto file
      = root.path() / std::string{kwaque::storage::local_deployment_probe_name};
    seastar::abort_source abort;
    abort.request_abort();
    // The answers may be in before the first look at them.
    bool interrupted = false;
    for (int attempt = 0; attempt != 100 && !interrupted; ++attempt) {
        std::filesystem::remove(file);
        try {
            const auto reading = co_await kwaque::broker::probe_deployment(
              root.path(), true, true, "/", &abort);
            BOOST_REQUIRE_EQUAL(reading.open_error, 0);
        } catch (const seastar::abort_requested_exception&) {
            interrupted = true;
        }
    }
    BOOST_CHECK(interrupted);
    BOOST_CHECK(!std::filesystem::exists(file));
}
