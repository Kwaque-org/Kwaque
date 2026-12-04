#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/codec/limits.h"
#include "src/model/position.h"
#include "src/runtime/file.h"
#include "src/runtime/time.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_append.h"
#include "src/storage/local_engine.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_types.h"
#include "src/storage/recovery_decision.h"
#include "src/storage/recovery_inventory.h"
#include "src/storage/retention.h"
#include "src/storage/sealed_expectation.h"
#include "src/storage/segment_lifecycle.h"
#include "src/storage/segment_seal.h"
#include "src/storage/tests/footer_test_support.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_engine_contract.h"
#include "src/storage/tests/local_installation_contract.h"
#include "src/storage/tests/local_metadata_fixture.h"
#include "src/storage/tests/local_reader_contract.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/recovery_contract.h"
#include "src/storage/tests/segment_lifecycle_contract.h"
#include "src/storage/tests/segment_scan_contract.h"
#include "src/storage/tests/segment_test_support.h"
#include "src/storage/tests/wal_scan_contract.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::storage::testing::engine_fixture_contract {
using store_contract::require;
using store_contract::take;
namespace appends = local_append_contract;
namespace engines = local_engine_contract;
namespace installation = installation_contract;
namespace lifecycle = segment_lifecycle_contract;
namespace reader = reader_contract;
namespace scan = scan_contract;
using engines::shared_out;

// The three devices the checked-in store image is of: one that holds the WAL
// and the shard's control record, and two that hold a segment each, all of
// one shard. A backend supplies each one's root and what its host says the
// directory is.
inline std::array<local_device_spec, 3> devices(
  std::array<runtime::file_path, 3> roots,
  std::array<local_directory_identity, 3> directories) {
    return {
      store_contract::specification(
        std::move(roots[0]),
        directories[0],
        0x33,
        local_device_role::wal_control,
        1),
      store_contract::specification(
        std::move(roots[1]), directories[1], 0x44, local_device_role::data, 1),
      store_contract::specification(
        std::move(roots[2]), directories[2], 0x55, local_device_role::data, 1)};
}

// Segment B's publication. The image holds none: this is segment A's, with
// B's device and identity in their places and its checksums made again; and
// with a boundary, B's footer in the place of A's.
inline std::string publication_b(bool boundary = true) {
    auto wire = local_fixture::read(
      boundary ? "publication_boundary" : "publication_empty");
    wire.replace(68, 16, std::string(16, '\x55'));
    wire.replace(136, 16, std::string(16, '\x21'));
    wire.replace(152, 16, std::string(16, '\x31'));
    put(wire, 168, 2, 8);
    if (boundary) {
        put(wire, 188, 4535, 8);
        put(wire, 196, local_fixture::read("footer_b").size(), 4);
        const auto footer = installation::literal_digest(
                              "1bcba7cd20d822da9bb4a69fb965e9f6")
                              .bytes();
        for (std::size_t i = 0; i != footer.size(); ++i)
            wire[204 + i] = std::bit_cast<char>(footer[i]);
    }
    repair(wire);
    return wire;
}

// One file of the image with neither segment sealed: where it lies, on which
// of the three devices, and what can stand in its place. `foreign` is the
// same file of another object; `stale` is an earlier whole version of
// itself. Either is empty where there is none.
struct image_file final {
    runtime::file_path path;
    std::size_t device;
    std::string foreign;
    std::string stale;
};
inline std::vector<image_file>
image_files(std::span<const local_device_spec, 3> devices) {
    const auto read = [](const char* name) {
        return local_fixture::read(name);
    };
    const auto paths = [&](std::size_t device) {
        return take(local_paths::make(devices[device].root));
    };
    const auto in = [&](
                      std::size_t device,
                      const segment_context& context,
                      local_segment_file file) {
        return take(paths(device).segment_file(
          0, {context.segment(), context.generation()}, file));
    };
    const auto a = installation::segment();
    const auto b = scan::segment_b();
    const auto data_a = segment_scan_contract::active_a();
    const auto data_b = recovery_contract::segment_b_bytes();
    std::vector<image_file> files;
    // The WAL and control device.
    files.push_back(
      {take(paths(0).store()), 0, read("image_store_data_a"), {}});
    files.push_back({take(paths(0).control(0)), 0, {}, read("control_empty")});
    files.push_back(
      {take(paths(0).wal(0, reader::wal(1))),
       0,
       read("wal_successor_gap"),
       read("wal_header") + read("prepare_a1") + read("prepare_b1")});
    // Segment A's device.
    files.push_back(
      {take(paths(1).store()), 1, read("image_store_data_b"), {}});
    files.push_back(
      {in(1, a, local_segment_file::descriptor), 1, read("descriptor_b"), {}});
    files.push_back(
      {in(1, a, local_segment_file::data), 1, data_b, read("data_header_a")});
    files.push_back(
      {in(1, a, local_segment_file::published),
       1,
       publication_b(),
       read("publication_empty")});
    // Segment B's device.
    files.push_back(
      {take(paths(2).store()), 2, read("image_store_data_a"), {}});
    files.push_back(
      {in(2, b, local_segment_file::descriptor), 2, read("descriptor_a"), {}});
    files.push_back(
      {in(2, b, local_segment_file::data), 2, data_a, read("data_header_b")});
    files.push_back(
      {in(2, b, local_segment_file::published),
       2,
       read("publication_boundary"),
       publication_b(false)});
    return files;
}

// The image, file by file, as bytes nothing of the engine wrote: every
// record, the WAL with its three PREPAREs and both segments come from the
// checked-in files. With `sealed`, segment A is the sealed one: its sealed
// root, its three objects and the publication that names them.
template<typename Backend, typename Driver>
seastar::future<> lay_out(
  Backend& files,
  std::span<const local_device_spec, 3> devices,
  bool sealed,
  Driver drive) {
    const auto made = [&](runtime::file_path path) -> seastar::future<> {
        take(co_await drive.lifecycle(files.create_directories(path)));
    };
    const auto child = [](const runtime::file_path& parent, const char* name) {
        return take(
          local_child_path(parent, take(runtime::file_name::make(name))));
    };
    const auto put = [&](
                       const runtime::file_path& path,
                       std::string bytes) -> seastar::future<> {
        co_await store_contract::write_bytes(
          files, path, std::move(bytes), drive);
    };
    {
        const auto& device = devices[0];
        const auto paths = take(local_paths::make(device.root));
        const auto shard = recovery_contract::parent_of(take(paths.control(0)));
        co_await made(child(child(shard, "checkpoints"), "evidence"));
        co_await made(child(shard, "decisions"));
        co_await made(child(shard, "deletions"));
        co_await put(
          take(paths.store()), local_fixture::read("image_store_wal"));
        co_await put(
          take(paths.control(0)), local_fixture::read("control_head"));
        co_await reader::put_wal(
          files, device, reader::wal(1), scan::interleaved(), drive);
    }
    const auto segment = [&](
                           const local_device_spec& device,
                           const segment_context& context,
                           const char* store,
                           const char* descriptor,
                           std::string data,
                           std::string published) -> seastar::future<> {
        const auto paths = take(local_paths::make(device.root));
        const local_segment_name name{context.segment(), context.generation()};
        co_await made(
          recovery_contract::parent_of(
            take(paths.object(0, name, reader::index_ref().sequence()))));
        co_await put(take(paths.store()), local_fixture::read(store));
        co_await put(
          take(paths.segment_file(0, name, local_segment_file::descriptor)),
          local_fixture::read(descriptor));
        co_await put(
          take(paths.segment_file(0, name, local_segment_file::data)),
          std::move(data));
        co_await put(
          take(paths.segment_file(0, name, local_segment_file::published)),
          std::move(published));
    };
    const auto a = installation::segment();
    co_await segment(
      devices[1],
      a,
      "image_store_data_a",
      "descriptor_a",
      segment_scan_contract::active_a()
        + (sealed ? local_fixture::read("sealed_a") : std::string{}),
      local_fixture::read(
        sealed ? "publication_all_roots" : "publication_boundary"));
    if (sealed) {
        const auto paths = take(local_paths::make(devices[1].root));
        const local_segment_name name{a.segment(), a.generation()};
        co_await put(
          take(paths.object(0, name, reader::sealed_ref().sequence())),
          local_fixture::read("sealed_retry_page"));
        co_await put(
          take(paths.object(0, name, reader::index_ref().sequence())),
          local_fixture::read("index_root")
            + local_fixture::read("index_page"));
    }
    co_await segment(
      devices[2],
      scan::segment_b(),
      "image_store_data_b",
      "descriptor_b",
      recovery_contract::segment_b_bytes(),
      publication_b());
}

// Segment A as a crash before its first sync leaves it, its blocks reported
// by their WAL barrier alone: its data file back to its header and its
// publication the one it was made with. The WAL keeps their PREPAREs.
template<typename Backend, typename Driver>
seastar::future<> drop_blocks_a(
  Backend& files, std::span<const local_device_spec, 3> devices, Driver drive) {
    const auto a = installation::segment();
    const auto paths = take(local_paths::make(devices[1].root));
    const local_segment_name name{a.segment(), a.generation()};
    co_await store_contract::write_bytes(
      files,
      take(paths.segment_file(0, name, local_segment_file::data)),
      local_fixture::read("data_header_a"),
      drive);
    co_await store_contract::write_bytes(
      files,
      take(paths.segment_file(0, name, local_segment_file::published)),
      local_fixture::read("publication_empty"),
      drive);
}

// A record of a file, at `record` in it, made to say its body is `extra`
// bytes longer than it is, with both checksums right for what it then says.
// The body's length is the four bytes at twelve of the record; its checksum
// the four at twenty-four, and the header's own the four after. The bytes as
// they were when the file holds no such record or has no room for the body.
inline std::string
overlong(std::string bytes, std::size_t record, std::size_t extra) {
    if (record + 32 > bytes.size()) return bytes;
    const std::size_t header = get(
      std::string_view{bytes}.substr(record), 10, 2);
    const std::size_t longer = get(
                                 std::string_view{bytes}.substr(record), 12, 4)
                               + extra;
    if (header < 32 || record + header + longer > bytes.size()) return bytes;
    auto head = bytes.substr(record, header);
    put(head, 12, longer, 4);
    put(
      head,
      24,
      crc(std::string_view{bytes}.substr(record + header, longer)),
      4);
    put(head, 28, 0, 4);
    put(head, 28, crc(head), 4);
    bytes.replace(record, header, head);
    return bytes;
}
// Whether the record at `record` holds both checksums of the body its header
// says it has.
inline bool sealed_at(std::string_view bytes, std::size_t record) {
    if (record + 32 > bytes.size()) return false;
    const std::size_t header = get(bytes.substr(record), 10, 2);
    const std::size_t body = get(bytes.substr(record), 12, 4);
    if (header < 32 || record + header + body > bytes.size()) return false;
    auto head = std::string{bytes.substr(record, header)};
    const auto kept = get(head, 28, 4);
    put(head, 28, 0, 4);
    return get(bytes.substr(record), 24, 4)
             == crc(bytes.substr(record + header, body))
           && kept == crc(head);
}

// What a start on the image answered, and how the table then holds its two
// segments.
struct image_start final {
    // The shard was left ready, and no failure was answered.
    bool ready{false};
    bool failed{false};
    std::optional<errc> failure;
    bool restarted{false};
    std::uint32_t recovered{0};
    std::uint64_t unresolved{0};
    // Slots the start wrote from the WAL before it published them.
    std::uint64_t materialized{0};
    // The table holds the segment as one a restart recovered.
    bool a_recovering{false}, b_recovering{false};
};

// Starts the shard on the image as it lies on its devices, with both
// segments in its owner's catalog, and stops it. Nothing is required of
// what the start answers: the image may have been damaged. `answered` is
// called once the start has returned and before the stop begins.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Answered>
seastar::future<image_start> start_on_the_image(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Answered answered) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    const auto a = installation::segment();
    const auto b = scan::segment_b();
    const std::array catalog{
      recovery_catalog_entry{
        installation::descriptor(),
        installation::segment_head(),
        model::range_logical_end{100},
        std::nullopt},
      recovery_catalog_entry{
        scan::descriptor_b(),
        scan::segment_head_b(),
        model::range_logical_end{1000},
        std::nullopt}};
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files,
         owner,
         std::span<const local_device_spec>{devices},
         devices[0],
         0,
         budget,
         budget,
         reserve,
         budget},
        engines::configuration()));
    image_start seen;
    std::exception_ptr thrown;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        seen.failed = began.failure.failed();
        seen.ready = began.state == engine_state::ready && !seen.failed;
        if (began.failure.error()) seen.failure = began.failure.error()->code();
        seen.restarted = began.restarted;
        seen.recovered = began.recovered;
        seen.unresolved = began.unresolved;
        seen.materialized = began.materialized;
        if (auto* table = engine->table()) {
            seen.a_recovering = table->life(a) == segment_life::recovering;
            seen.b_recovering = table->life(b) == segment_life::recovering;
        }
        answered();
    } catch (...) {
        thrown = std::current_exception();
    }
    // What a stop answers after a start that was refused is not the start's.
    static_cast<void>(co_await drive.lifecycle(engine->stop()));
    if (thrown) std::rethrow_exception(thrown);
    co_return seen;
}

// Whether a reader of the image's sealed segment A, which comes with what A
// was sealed as, is given the two requests of A, each the checked-in child byte
// for byte, and then the segment's end.
template<typename Table, typename Driver>
seastar::future<bool> read_sealed_a(
  Table& table,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  codec::cooperative_work& work,
  Driver drive) {
    const auto roots = reader::contexts();
    const sealed_segment_expectation expected{
      devices[1].owner.device(),
      take(local_publication_generation::make(3)),
      reader::sealed_publication(),
      installation::descriptor(),
      {roots.begin(), roots.end()},
      reader::history(),
      {scope(100, 102, 0, 2, 4096, 8192),
       codec::extent_digest{
         installation::literal_digest("7a4e89e84ab06576682af14e02ae43bd")
           .bytes()},
       runtime::file_position{12288}}};
    auto opened = co_await drive.lifecycle(table.open_session(
      installation::segment(),
      lifecycle::sight(1U << 20U),
      budget,
      work,
      &expected));
    if (!opened) co_return false;
    auto session = std::move(*opened);
    const auto read = co_await lifecycle::read_from(
      session,
      {model::range_logical_end{100}, std::nullopt},
      byte_count{1_MiB},
      drive);
    co_return read.batches.size() == 2
      && read.batches[0].logical.begin().value() == 100
      && read.batches[1].logical.begin().value() == 101
      && flat(read.batches[0].bytes) == local_fixture::read("child_a1")
      && flat(read.batches[1].bytes) == local_fixture::read("child_a2")
      && read.stop == segment_read_stop::end_of_segment;
}

// The image with segment B's data device gone: its root is not where the
// configuration says, as when it is not mounted. The start reads that
// device as lost and sets it
// aside, since the catalog names it as B's: the shard is ready, B is
// reported unavailable by its row and held, every read and seal of it
// stops unavailable, its PREPARE stays unresolved, and segment A on the
// other device is taken in and seals at R. With the device back, the next
// start takes B in as recovered.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> lost_device_set_aside(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await lay_out(files, devices, false, drive);
    const auto a = installation::segment();
    const auto b = scan::segment_b();
    auto listed_b = recovery_catalog_entry{
      scan::descriptor_b(),
      scan::segment_head_b(),
      model::range_logical_end{1000},
      std::nullopt};
    listed_b.device = devices[2].owner.device();
    const std::array catalog{
      recovery_catalog_entry{
        installation::descriptor(),
        installation::segment_head(),
        model::range_logical_end{100},
        std::nullopt},
      listed_b};
    const auto away = take(
      runtime::file_path::make(std::string{devices[2].root.value()} + "-away"));
    const auto life = [&](auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files,
             owner,
             std::span<const local_device_spec>{devices},
             devices[0],
             0,
             budget,
             budget,
             reserve,
             budget},
            engines::configuration()));
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            co_await body(*engine, began);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
        // The stopped engine holds nothing its start took, the table of
        // what it set aside included.
        require(
          budget.snapshot().tasks == 0 && budget.snapshot().bytes == 0,
          "a stopped engine still held a charge its start took");
    };
    take(
      co_await drive.lifecycle(files.rename(
        devices[2].root, away, runtime::file_rename_policy::no_replace)));
    co_await life(
      [&](engine_type& engine, const engine_start& began) -> seastar::future<> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.unavailable == 1
              && began.recovered == 2 && began.unresolved != 0
              && began.entries.size() == 2
              && began.entries[1].state == recovery_entry_state::unavailable
              && began.entries[1].unavailable
              && began.entries[1].device == devices[2].owner.device()
              && began.entries[0].recovered && !began.entries[0].unavailable,
            "a start with a lost data device did not set it aside and "
            "serve the rest");
          auto& table = *engine.table();
          require(
            table.life(b) == segment_life::recovering
              && !table.recovered_boundary(b)
              && table.is_set_aside(devices[2].owner.device()),
            "a segment on a lost device is not held as set aside");
          const auto read = co_await drive.lifecycle(
            table.open_session(b, lifecycle::sight(2000), budget, work));
          const auto sealed_b = co_await drive.lifecycle(
            table.seal_recovered(b, runtime::file_position{4096}, 3));
          require(
            !read && read.error().code() == errc::unavailable
              && sealed_b.failure.error()
              && sealed_b.failure.error()->code() == errc::unavailable
              && !sealed_b.decided,
            "a read or a seal of a segment on a lost device did not stop "
            "unavailable");
          const auto boundary = table.recovered_boundary(a);
          require(boundary.has_value(), "segment A has no recovered boundary");
          const auto sealed_a = co_await drive.lifecycle(
            table.seal_recovered(a, boundary->file_end, 2));
          lifecycle::succeeded(
            "a recovered seal beside a lost device",
            sealed_a.failure.outcome());
          require(
            sealed_a.sealed && sealed_a.expected,
            "a segment on a healthy device did not seal beside a lost one");
      });
    take(
      co_await drive.lifecycle(files.rename(
        away, devices[2].root, runtime::file_rename_policy::no_replace)));
    co_await life(
      [&](engine_type& engine, const engine_start& began) -> seastar::future<> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.unavailable == 0
              && began.recovered == 1 && began.entries[1].recovered
              && began.entries[0].sealed
              && engine.table()->life(b) == segment_life::recovering,
            "a start with the device back did not take its segment in");
          co_return;
      });
}

// The file of the image whose read a start meets failing, and when.
enum class failed_read : std::uint8_t {
    // The publication of segment B, at its first read: the start's
    // inventory.
    publication,
    // The data file of segment B, at its first read once the start's merge has
    // begun to scan the WAL's records: the merge's walk of the segment.
    walk,
    // The publication of segment A at its first read, with A sealed on its
    // device.
    sealed_publication,
};

// The image with one read of a data device failing for its device
// (device_io) at the start: the device is set aside as one the start could
// not read is, since the catalog names it. The shard is ready, the segment
// there is reported unavailable and held, the device table holds the device
// failed for an I/O error, and the segment on the other device is served.
// What is sealed on the set-aside device is read all the same, each read as
// its reader's expectation verifies it, as a device that fails while the
// shard runs keeps its sealed reads. With the read answering again, the
// next start takes the segment in. `found(target, wal)` is told the file
// whose read fails and the WAL whose records the start's merge scans, before
// any start, and answers whether the fault is armed: a run it is not armed
// in only starts and stops.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> read_failure_sets_device_aside(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  failed_read which,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const bool sealed = which == failed_read::sealed_publication;
    co_await lay_out(files, devices, sealed, drive);
    const auto a = installation::segment();
    const auto b = scan::segment_b();
    auto listed_a = recovery_catalog_entry{
      installation::descriptor(),
      installation::segment_head(),
      model::range_logical_end{100},
      std::nullopt};
    listed_a.device = devices[1].owner.device();
    // Its owner holds it sealed where the image seals it, so the start takes
    // in nothing of it.
    if (sealed) listed_a.sealed = take(local_publication_generation::make(3));
    auto listed_b = recovery_catalog_entry{
      scan::descriptor_b(),
      scan::segment_head_b(),
      model::range_logical_end{1000},
      std::nullopt};
    listed_b.device = devices[2].owner.device();
    const std::array catalog{listed_a, listed_b};
    // The failing device, the entry of the segment there, the other's.
    const std::size_t on = sealed ? 1 : 2;
    const std::uint32_t entry = sealed ? 0 : 1, other = sealed ? 1 : 0;
    const auto& context = sealed ? a : b;
    const auto target = take(take(local_paths::make(devices[on].root))
                               .segment_file(
                                 0,
                                 {context.segment(), context.generation()},
                                 which == failed_read::walk
                                   ? local_segment_file::data
                                   : local_segment_file::published));
    const auto wal = take(
      take(local_paths::make(devices[0].root)).wal(0, reader::wal(1)));
    const bool armed = found(target, wal);
    const auto life = [&](auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files,
             owner,
             std::span<const local_device_spec>{devices},
             devices[0],
             0,
             budget,
             budget,
             reserve,
             budget},
            engines::configuration()));
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            co_await body(*engine, began);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };
    if (!armed) {
        co_await life(
          [](engine_type&, const engine_start& began) -> seastar::future<> {
              take(began.failure.outcome());
              co_return;
          });
        co_return;
    }
    const auto device = devices[on].owner.device();
    co_await life(
      [&](engine_type& engine, const engine_start& began) -> seastar::future<> {
          require(
            !began.failure.failed() && began.state == engine_state::ready
              && began.unavailable == 1
              // An unsealed segment on the device is taken in held.
              && began.recovered == (sealed ? 1U : 2U)
              && began.entries.size() == 2
              && began.entries[entry].state == recovery_entry_state::unavailable
              && began.entries[entry].unavailable
              && began.entries[entry].device == device
              && !began.entries[other].unavailable
              && began.entries[other].recovered,
            "a start whose read of a segment on a data device failed for "
            "the device did not set the device aside and serve the rest");
          auto& table = *engine.table();
          require(
            table.is_set_aside(device)
              && engine.placement()->cause(device) == device_failure::io_error,
            "a device a start set aside for a failed read is not held "
            "failed for an I/O error");
          if (sealed) {
              require(
                co_await read_sealed_a(table, devices, budget, work, drive),
                "a sealed segment on a device a start set aside for a "
                "failed read was not read while its reads succeed");
              co_return;
          }
          const auto read = co_await drive.lifecycle(
            table.open_session(b, lifecycle::sight(2000), budget, work));
          const auto sealed_b = co_await drive.lifecycle(
            table.seal_recovered(b, runtime::file_position{4096}, 3));
          require(
            !read && read.error().code() == errc::unavailable
              && sealed_b.failure.error()
              && sealed_b.failure.error()->code() == errc::unavailable
              && !sealed_b.decided,
            "a read or a seal of an unsealed segment on a device a start "
            "set aside did not stop unavailable");
      });
    co_await life(
      [&](engine_type& engine, const engine_start& began) -> seastar::future<> {
          take(began.failure.outcome());
          require(
            began.state == engine_state::ready && began.unavailable == 0
              && (sealed ? began.entries[0].sealed
                         : began.entries[1].recovered
                             && engine.table()->life(b)
                                  == segment_life::recovering),
            "a start with the device's reads answering again did not take "
            "its segment in");
          co_return;
      });
}

// The three devices of the image, made one store as a shard's are, with
// nothing on them yet.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> made_one_store(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  codec::cooperative_work& work,
  Driver drive) {
    const auto made = co_await drive.lifecycle(initialize_local_stores(
      files,
      owner,
      std::span<const local_device_spec>{devices},
      {local_store_intent::create_or_resume, false},
      budget,
      store_contract::limits(),
      work));
    take(made.failure.outcome());
}
// A device's root moved to `to`, as when it is unmounted or mounted again,
// and the move made durable, so that a crash keeps it.
template<typename Backend, typename Driver>
seastar::future<> moved(
  Backend& files,
  const runtime::file_path& from,
  const runtime::file_path& to,
  Driver drive) {
    take(
      co_await drive.lifecycle(
        files.rename(from, to, runtime::file_rename_policy::no_replace)));
    auto above = take(
      co_await drive.lifecycle(
        files.open_directory(recovery_contract::parent_of(to))));
    runtime::first_failure failed;
    failed.observe(co_await drive.lifecycle(above.sync()));
    failed.observe(co_await drive.lifecycle(above.close()));
    take(failed.outcome());
}
// What its owner lists of a segment of `generation` it placed on the
// device `device` of `devices`.
inline recovery_catalog_entry placed_on(
  std::span<const local_device_spec, 3> devices,
  std::size_t device,
  std::uint64_t generation) {
    auto entry = engines::listed(generation);
    entry.device = devices[device].owner.device();
    return entry;
}

// A removal beside a lost device looks only at the devices the start could
// read. A store on three devices, one for the WAL and two for data, takes a
// segment on each data device, every group placed in its segment, so that
// the WAL holds no PREPARE of either; the one on the second data device is
// sealed, and the shard stops. Started with the first data device's root
// gone, the shard is ready with the segment there unavailable. A segment
// its owner lists as expiring that no device holds is removed by the start
// and counted gone, not owed: its directory is not looked for on the device
// set aside, nor is its removal placed there. The sealed segment, of which
// the table holds no owner, is removed by the extent its seal answered, its
// directory found on the device that holds it.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> removal_beside_lost_device(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await made_one_store(files, owner, devices, budget, work, drive);
    const auto make = [&] {
        return take(
          engine_type::make(
            {files,
             owner,
             std::span<const local_device_spec>{devices},
             devices[0],
             0,
             budget,
             budget,
             reserve,
             budget},
            engines::configuration()));
    };
    const auto kept = appends::context(1);
    const auto sealed = appends::context(2);
    std::optional<sealed_segment_expectation> expected;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            for (std::uint64_t generation = 1; generation != 3; ++generation) {
                const auto target = take(
                  co_await drive.lifecycle(table.create(
                    lifecycle::creation(devices[generation], generation),
                    work)));
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  target,
                  100,
                  generation,
                  budget,
                  work,
                  drive,
                  timer);
            }
            const auto done = co_await drive.lifecycle(table.seal(sealed));
            take(done.failure.outcome());
            require(done.expected.get() != nullptr, "a seal kept nothing");
            expected = *done.expected;
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto away = take(
      runtime::file_path::make(std::string{devices[1].root.value()} + "-away"));
    take(
      co_await drive.lifecycle(files.rename(
        devices[1].root, away, runtime::file_rename_policy::no_replace)));
    const auto expired = appends::context(9);
    const std::array catalog{
      placed_on(devices, 1, 1),
      engines::listed(9, deletion_authorization{expired, std::nullopt})};
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.unavailable == 1
            && began.unresolved == 0 && began.entries.size() == 2
            && began.entries[0].state == recovery_entry_state::unavailable
            && engine->table()->life(kept) == segment_life::recovering,
          "a start with a lost data device did not set it aside and serve "
          "the rest");
        auto& table = *engine->table();
        const auto removed = co_await drive.lifecycle(
          table.remove({sealed, expected->extent}, &*expected));
        require(
          !removed.failure.failed()
            && removed.verdict == authorization_verdict::authorized
            && removed.gone && !table.life(sealed),
          "a sealed segment beside a lost device was not removed by the "
          "extent its seal answered");
        require(
          began.gone == 1 && began.owed == 0
            && began.entries[1].state == recovery_entry_state::gone
            && !began.entries[1].owed && !table.life(expired),
          "a removal a start went on with beside a lost device was left "
          "owed");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(
      co_await drive.lifecycle(files.rename(
        away, devices[1].root, runtime::file_rename_policy::no_replace)));
    take(failed.outcome());
}

// The WAL held at its retained limit by a PREPARE of a segment on a lost
// device names that device as the cause. On the image with segment B's
// device gone, B's PREPARE stays unresolved and holds the WAL file it lies
// in. A new segment on A's device is written in the WAL, in files of 24 KiB
// under the smallest limit there is, two files, until a rotation is refused:
// every refusal the shard tells names B as the segment whose PREPARE holds
// the WAL, and B's device as the one it is on.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> pressure_names_lost_device(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await lay_out(files, devices, false, drive);
    const auto b = scan::segment_b();
    auto listed_b = recovery_catalog_entry{
      scan::descriptor_b(),
      scan::segment_head_b(),
      model::range_logical_end{1000},
      std::nullopt};
    listed_b.device = devices[2].owner.device();
    const std::array catalog{
      recovery_catalog_entry{
        installation::descriptor(),
        installation::segment_head(),
        model::range_logical_end{100},
        std::nullopt},
      listed_b};
    const auto away = take(
      runtime::file_path::make(std::string{devices[2].root.value()} + "-away"));
    take(
      co_await drive.lifecycle(files.rename(
        devices[2].root, away, runtime::file_rename_policy::no_replace)));
    auto config = engines::wal_placed();
    config.wal.capacity_bytes = byte_count{24_KiB};
    config.wal.retained_files = 2;
    // Reserved, so that the sink allocates nothing.
    std::vector<local_retention_pressure> reports;
    reports.reserve(16);
    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files,
         owner,
         std::span<const local_device_spec>{devices},
         devices[0],
         0,
         budget,
         budget,
         reserve,
         budget},
        config));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer,
          timer.deadlines(),
          catalog,
          {heard.sink(),
           {},
           [&reports](const local_retention_pressure& held) noexcept {
               if (reports.size() != reports.capacity())
                   reports.push_back(held);
           }},
          0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.unavailable == 1
            && began.unresolved != 0,
          "a start with a lost data device did not keep its segment's "
          "PREPARE unresolved");
        shared_out<Clock>(*engine);
        const auto target = take(
          co_await drive.lifecycle(
            engine->table()->create(lifecycle::creation(devices[1], 5), work)));
        for (std::uint64_t logical = 100; logical != 132 && reports.empty();
             ++logical) {
            const auto outcome = co_await appends::settle(
              engine->append()->append(
                target,
                co_await appends::request(
                  appends::child_wire(logical, 5), budget, work),
                work),
              drive);
            if (outcome.status != local_append_status::durable) break;
            co_await appends::covered<Clock>(*engine->append(), drive, timer);
        }
        require(!reports.empty(), "the WAL was not held at its retained limit");
        for (const auto& report : reports)
            require(
              report.retained == 2 && report.limit == 2 && report.segment == b
                && report.device == devices[2].owner.device(),
              "a refusal at the retained limit held by a segment on a lost "
              "device did not name that segment and its device");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(
      co_await drive.lifecycle(files.rename(
        away, devices[2].root, runtime::file_rename_policy::no_replace)));
    take(failed.outcome());
}

// A data device lost with a seal decision of its segment that reads the
// WAL. A store on three devices, one for the WAL and two for data, takes a
// segment on each data device, both written in the WAL. The one on the
// second fails for its device: its seal decision reads the WAL, so the
// cutoff it was classified from is kept, and the device crashes. Started
// with that device's root gone, the shard is ready and reports the segment
// unavailable on its device; the decision is kept,
// held by the log the start makes and counted among those it kept, and the
// cutoff stays where the decision was classified through the start's own
// checkpoint and each one forced after it, each of which publishes and is
// told. After a second crash, with the root back, the start carries the
// decision out before its merge, at the decided end, reports the segment
// sealed and covered and found sealed, retires the decision and is ready;
// the segment's batches read back.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> lost_device_keeps_decision(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await made_one_store(files, owner, devices, budget, work, drive);
    const auto make = [&] {
        return take(
          engine_type::make(
            {files,
             owner,
             std::span<const local_device_spec>{devices},
             devices[0],
             0,
             budget,
             budget,
             reserve,
             budget},
            engines::wal_placed()));
    };
    const auto a = appends::context(1);
    const auto b = appends::context(2);
    const std::array catalog{
      placed_on(devices, 1, 1), placed_on(devices, 2, 2)};
    const auto away = take(
      runtime::file_path::make(std::string{devices[2].root.value()} + "-away"));
    std::optional<recovery_decision_record> decision;
    std::optional<local_wal_cursor> classified;
    runtime::file_position end;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& checkpoint = *engine->checkpoint();
            // A first checkpoint, below every PREPARE either segment will
            // have.
            checkpoint.release_marks();
            static_cast<void>(
              take(co_await drive.lifecycle(checkpoint.request())));
            const auto on_a = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(devices[1], 1), work)));
            const auto on_b = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(devices[2], 2), work)));
            for (std::uint64_t logical = 100; logical != 102; ++logical) {
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  on_a,
                  logical,
                  1,
                  budget,
                  work,
                  drive,
                  timer);
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  on_b,
                  logical,
                  2,
                  budget,
                  work,
                  drive,
                  timer);
            }
            require(
              table.fail(
                b,
                lifecycle::file_failure_of(
                  runtime::file_failure_detail::device_io))
                == std::optional{segment_failure_kind::device},
              "a device failure is not of its device");
            co_await lifecycle::left_append_owner<Clock>(
              table, b, drive, timer);
            end = *table.failed_boundary(b)->sealable;
            const auto decided = co_await drive.lifecycle(
              table.seal_failed(b, end, 1));
            lifecycle::succeeded(
              "a device's decision", decided.failure.outcome());
            classified = checkpoint.end();
            require(
              decided.decided && !decided.sealed && checkpoint.kept()
                && classified
                && decided.decided->record.value.prepare_digest
                     != empty_suffix_plan(b, end),
              "a device failure's decision that reads the WAL did not keep "
              "the cutoff");
            decision = decided.decided->record;
            take(co_await drive.lifecycle(files.crash()));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        files.power_on();
        take(failed.outcome());
    }
    co_await moved(files, devices[2].root, away, drive);
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        std::uint64_t told = 0;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer,
              timer.deadlines(),
              catalog,
              {heard.sink(),
               {},
               {},
               [&told](const checkpoint_mark&) noexcept { ++told; }},
              0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.unavailable == 1
                && began.entries.size() == 2 && began.entries[0].recovered
                && engine->table()->life(a) == segment_life::recovering
                && began.entries[1].state == recovery_entry_state::unavailable
                && began.entries[1].unavailable
                && began.entries[1].device == devices[2].owner.device(),
              "a start with a lost data device did not report its segment "
              "unavailable, and serve the rest");
            const auto* log = local_engine_test_access::decisions(*engine);
            require(
              began.kept == 1 && log && log->decisions().size() == 1
                && log->decisions()[0].pin == decision->pin,
              "a decision of a segment on a lost device was not held by the "
              "log the start made");
            auto& checkpoint = *engine->checkpoint();
            require(
              checkpoint.kept() && checkpoint.end() == classified,
              "a start that kept a lost device's decision that reads the WAL "
              "moved the cutoff the decision was classified from");
            for (int run = 0; run != 3; ++run) {
                const auto before = told;
                checkpoint.release_marks();
                static_cast<void>(
                  take(co_await drive.lifecycle(checkpoint.request())));
                require(
                  checkpoint.end() == classified
                    && co_await lifecycle::eventually<Clock>(
                      drive, timer, [&] { return told > before; }),
                  "a checkpoint of a process that kept a lost device's "
                  "decision moved the cutoff, or was not published and "
                  "told");
            }
            take(co_await drive.lifecycle(files.crash()));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        files.power_on();
        take(failed.outcome());
    }
    co_await moved(files, away, devices[2].root, drive);
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.executed == 1
            && began.sealing == 0 && began.unavailable == 0
            && began.entries.size() == 2 && began.entries[1].executed
            && began.entries[1].sealed && began.entries[1].covered
            && began.found_sealed.size() == 1
            && began.found_sealed[0].entry == 1,
          "a start with the device back did not carry out the decision it "
          "kept before its merge");
        const auto found = decode_sealed_expectation(
          began.found_sealed[0].expected.bytes());
        require(
          found && found->extent.coverage.bytes().end() == end,
          "the segment was not sealed at the decided end");
        const auto paths = take(local_paths::make(devices[0].root));
        require(
          !take(
            co_await drive.lifecycle(files.exists(take(paths.sequence_file(
              0,
              local_sequence_file::decision,
              decision->pin.sequence.value()))))),
          "a carried-out decision was not retired");
        auto session = take(
          co_await drive.lifecycle(engine->table()->open_session(
            b, lifecycle::sight(200), budget, work, &*found)));
        const auto whole = co_await lifecycle::read_all(session, 100, drive);
        require(
          lifecycle::begins(whole, {100, 101}),
          "a batch below the decided end did not read back");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// A data device that fails what a start writes there itself is set aside,
// as one the start could not read is, and the start goes on. A store on
// three devices, one for the WAL and the control record and two for data,
// takes a segment on each data device, both written in the WAL, and the
// devices crash: `crash` crashes them and stops the shard as the crash
// leaves it, writing nothing more. With `deciding`, the segment on the second
// data device
// fails for its device first: its seal decision is made, to be carried out
// by the next start. That start then meets a flush of the segment's data
// file failing for its device (`found` says whether the run sets it to
// fail; the run that finds the file sets nothing): the flush of the seal it
// carries out, or without a decision, the fresh flush before the segment's
// recovering publication. The shard is ready all the same: the device is set
// aside, the segment reported unavailable on it and held, its reads and
// seals stopping unavailable, the segment on the other device taken in and
// recovering. A kept decision is held by the log the start makes, and the
// cutoff it was classified from stays; the PREPAREs of a segment whose
// publication failed stay as unresolved claims, as a lost device's do. A
// start after a second crash, with nothing failing, carries the decision out
// at the decided end, or takes the segment in as recovered and seals it at
// R; either way the segment's batches read back.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found,
  typename Crash>
seastar::future<> data_device_failed_at_start(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  bool deciding,
  Found found,
  Crash crash) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await made_one_store(files, owner, devices, budget, work, drive);
    const auto make = [&] {
        return take(
          engine_type::make(
            {files,
             owner,
             std::span<const local_device_spec>{devices},
             devices[0],
             0,
             budget,
             budget,
             reserve,
             budget},
            engines::wal_placed()));
    };
    const auto a = appends::context(1);
    const auto b = appends::context(2);
    const std::array catalog{
      placed_on(devices, 1, 1), placed_on(devices, 2, 2)};
    std::optional<recovery_decision_record> decision;
    std::optional<local_wal_cursor> classified;
    runtime::file_position end;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            shared_out<Clock>(*engine);
            auto& table = *engine->table();
            auto& checkpoint = *engine->checkpoint();
            // A first checkpoint, below every PREPARE either segment will
            // have.
            checkpoint.release_marks();
            static_cast<void>(
              take(co_await drive.lifecycle(checkpoint.request())));
            const auto on_a = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(devices[1], 1), work)));
            const auto on_b = take(
              co_await drive.lifecycle(
                table.create(lifecycle::creation(devices[2], 2), work)));
            for (std::uint64_t logical = 100; logical != 102; ++logical) {
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  on_a,
                  logical,
                  1,
                  budget,
                  work,
                  drive,
                  timer);
                co_await lifecycle::append_one<Clock>(
                  *engine->append(),
                  on_b,
                  logical,
                  2,
                  budget,
                  work,
                  drive,
                  timer);
            }
            if (deciding) {
                require(
                  table.fail(
                    b,
                    lifecycle::file_failure_of(
                      runtime::file_failure_detail::device_io))
                    == std::optional{segment_failure_kind::device},
                  "a device failure is not of its device");
                co_await lifecycle::left_append_owner<Clock>(
                  table, b, drive, timer);
                end = *table.failed_boundary(b)->sealable;
                const auto decided = co_await drive.lifecycle(
                  table.seal_failed(b, end, 1));
                lifecycle::succeeded(
                  "a device's decision", decided.failure.outcome());
                classified = checkpoint.end();
                require(
                  decided.decided && !decided.sealed && checkpoint.kept()
                    && classified,
                  "a device failure's decision did not keep the cutoff");
                decision = decided.decided->record;
            }
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    const auto data = take(
      take(local_paths::make(devices[2].root))
        .segment_file(
          0, {b.segment(), b.generation()}, local_segment_file::data));
    if (!found(data)) co_return;
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        bool crashed = false;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.unavailable == 1
                && began.executed == 0 && began.sealing == 0
                && began.entries.size() == 2 && began.entries[0].recovered
                && began.entries[1].state == recovery_entry_state::unavailable
                && began.entries[1].unavailable
                && began.entries[1].device == devices[2].owner.device(),
              "a start whose own writes a data device failed did not set "
              "the device aside, report its segment unavailable and serve "
              "the rest");
            auto& table = *engine->table();
            require(
              table.life(a) == segment_life::recovering
                && table.life(b) == segment_life::recovering
                && !table.recovered_boundary(b)
                && table.is_set_aside(devices[2].owner.device()),
              "a segment on a device a start set aside is not held as set "
              "aside");
            const auto sealed_b = co_await drive.lifecycle(
              table.seal_recovered(b, runtime::file_position{4096}, 3));
            require(
              sealed_b.failure.error()
                && sealed_b.failure.error()->code() == errc::unavailable
                && !sealed_b.decided,
              "a seal of a segment on a device a start set aside did not "
              "stop unavailable");
            const auto* log = local_engine_test_access::decisions(*engine);
            if (deciding) {
                require(
                  began.kept == 1 && log && log->decisions().size() == 1
                    && log->decisions()[0].pin == decision->pin
                    && engine->checkpoint()->kept()
                    && engine->checkpoint()->end() == classified,
                  "a decision a start could not carry out on a failed "
                  "device was not kept, or the cutoff it was classified "
                  "from moved");
            } else {
                require(
                  began.kept == 0 && began.unresolved != 0,
                  "the PREPAREs of a segment whose publication its device "
                  "failed did not stay unresolved");
            }
            crashed = true;
            co_await crash(*engine);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (!crashed) failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.unavailable == 0
            && began.entries.size() == 2 && began.entries[0].recovered,
          "a start with the device healthy again did not serve both "
          "segments");
        auto& table = *engine->table();
        std::optional<sealed_segment_expectation> sealed;
        if (deciding) {
            require(
              began.executed == 1 && began.entries[1].executed
                && began.entries[1].sealed && began.found_sealed.size() == 1
                && began.found_sealed[0].entry == 1,
              "a start with the device healthy again did not carry out the "
              "decision a failed start kept");
            auto decoded = decode_sealed_expectation(
              began.found_sealed[0].expected.bytes());
            require(
              decoded && decoded->extent.coverage.bytes().end() == end,
              "the segment was not sealed at the decided end");
            sealed = *decoded;
        } else {
            const auto boundary = table.recovered_boundary(b);
            require(
              began.recovered == 2 && began.entries[1].recovered
                && table.life(b) == segment_life::recovering && boundary,
              "a start with the device healthy again did not take its "
              "segment in as recovered");
            const auto sealed_b = co_await drive.lifecycle(
              table.seal_recovered(b, boundary->file_end, 3));
            lifecycle::succeeded(
              "a recovered seal after the device's return",
              sealed_b.failure.outcome());
            require(
              sealed_b.sealed && sealed_b.expected,
              "a segment taken in again did not seal at R");
            sealed = *sealed_b.expected;
        }
        // Every batch the first life reported reads back.
        auto session = take(
          co_await drive.lifecycle(table.open_session(
            b, lifecycle::sight(200), budget, work, &*sealed)));
        const auto whole = co_await lifecycle::read_all(session, 100, drive);
        require(
          lifecycle::begins(whole, {100, 101}),
          "a batch the first life reported did not read back");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// The engine starts on a store it never wrote. The image is laid out from
// the checked-in files alone, on its three devices, and the shard is started
// with both segments in its owner's catalog. The start is a restart and
// leaves the shard ready with nothing unexplained: each of the WAL's three
// PREPAREs is covered by the footer its segment's publication pins. A
// segment that was not sealed is taken in as recovered, and its blocks are
// still where the image has them once the start has rewritten what it
// rewrites. With `sealed`, segment A is the sealed one: the start does not
// take it in, and a reader that comes with what it was sealed as is given
// its two requests, each the checked-in child byte for byte.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> started_on_the_image(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  bool sealed) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await lay_out(files, devices, sealed, drive);
    const auto a = installation::segment();
    const auto b = scan::segment_b();
    const std::array catalog{
      recovery_catalog_entry{
        installation::descriptor(),
        installation::segment_head(),
        model::range_logical_end{100},
        std::nullopt},
      recovery_catalog_entry{
        scan::descriptor_b(),
        scan::segment_head_b(),
        model::range_logical_end{1000},
        std::nullopt}};
    const auto held =
      [&](const local_device_spec& device, const segment_context& context) {
          const auto paths = take(local_paths::make(device.root));
          return store_contract::read_all_bytes(
            files,
            take(paths.segment_file(
              0,
              {context.segment(), context.generation()},
              local_segment_file::data)),
            drive);
      };

    lifecycle::told heard;
    auto engine = take(
      engine_type::make(
        {files,
         owner,
         std::span<const local_device_spec>{devices},
         devices[0],
         0,
         budget,
         budget,
         reserve,
         budget},
        engines::configuration()));
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.restarted
            && began.recovered == (sealed ? 1U : 2U) && began.unresolved == 0
            && began.refused == 0 && began.gone == 0 && began.resumed == 0,
          "a start on the checked-in image did not take its segments in, or "
          "left a PREPARE of its WAL unexplained");
        const auto life_a = engine->table()->life(a);
        require(
          engine->table()->life(b) == segment_life::recovering
            && (sealed ? !life_a : life_a == segment_life::recovering),
          "a segment of the image is not held as what the image has it as");
        // The blocks are where the image has them.
        const auto data_a = co_await held(devices[1], a);
        const auto data_b = co_await held(devices[2], b);
        require(
          data_a.starts_with(segment_scan_contract::active_a())
            && data_b.starts_with(recovery_contract::segment_b_bytes()),
          "a start changed a block of the image");
        if (sealed)
            require(
              co_await read_sealed_a(
                *engine->table(), devices, budget, work, drive),
              "a reader of the sealed segment was not given the image's two "
              "requests");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(failed.outcome());
}

// The image as a crash leaves it when segment A held its two requests
// unwritten: its data file holds only its header and its publication no
// boundary, while the WAL keeps both PREPAREs. The restart writes A1, A2
// and the footer that closes them from those PREPAREs before it publishes A
// as recovering, so its file is the image's byte for byte, and the
// checkpoint the start takes passes the PREPAREs: nothing the WAL reported
// is lost, and nothing pins the file they lie in. Neither start writes
// anything again: every other PREPARE lies under a footer its segment pins.
// The next start finds A published and writes nothing.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> materialized_on_the_image(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    co_await lay_out(files, devices, false, drive);
    const auto a = installation::segment();
    const auto paths = take(local_paths::make(devices[1].root));
    const local_segment_name name{a.segment(), a.generation()};
    const auto data = take(
      paths.segment_file(0, name, local_segment_file::data));
    co_await drop_blocks_a(files, devices, drive);
    const std::array catalog{
      recovery_catalog_entry{
        installation::descriptor(),
        installation::segment_head(),
        model::range_logical_end{100},
        std::nullopt},
      recovery_catalog_entry{
        scan::descriptor_b(),
        scan::segment_head_b(),
        model::range_logical_end{1000},
        std::nullopt}};
    for (const std::uint64_t written : {2U, 0U}) {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files,
             owner,
             std::span<const local_device_spec>{devices},
             devices[0],
             0,
             budget,
             budget,
             reserve,
             budget},
            engines::configuration()));
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
            require(
              began.state == engine_state::ready && began.restarted
                && began.recovered == 2 && began.unresolved == 0
                && began.materialized == written && began.rewritten == 0
                && began.repaired == 0 && began.candidates == 0
                && began.uncertified_tails == 0
                && engine->table()->life(a) == segment_life::recovering,
              "a start did not write and publish what the WAL reported");
            const auto end = engine->checkpoint()->end();
            require(
              end && end->incarnation() != reader::wal(1),
              "the start's checkpoint did not pass the PREPAREs it wrote");
            require(
              (co_await store_contract::read_all_bytes(files, data, drive))
                == segment_scan_contract::active_a(),
              "the written segment is not the image's byte for byte");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
}

// The same image after a crash lost the blocks of segment A, with each
// segment's device named in the catalog, and one read of the WAL failing for
// its device while the start writes the run of segment A back from it, in
// the recovering publications' pass. The failure is the WAL's: the start
// fails with it, as with any read of the WAL that fails at a start, and sets
// no data device aside for it. With the read answering again, the next start
// writes segment A back and is ready. `found(wal, data)` is told the WAL and
// the data file of segment A before any start, and answers whether the fault
// is armed: a run it is not armed in only starts and stops.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> wal_read_failure_fails_start(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    co_await lay_out(files, devices, false, drive);
    const auto a = installation::segment();
    const auto data = take(
      take(local_paths::make(devices[1].root))
        .segment_file(
          0, {a.segment(), a.generation()}, local_segment_file::data));
    co_await drop_blocks_a(files, devices, drive);
    auto listed_a = recovery_catalog_entry{
      installation::descriptor(),
      installation::segment_head(),
      model::range_logical_end{100},
      std::nullopt};
    listed_a.device = devices[1].owner.device();
    auto listed_b = recovery_catalog_entry{
      scan::descriptor_b(),
      scan::segment_head_b(),
      model::range_logical_end{1000},
      std::nullopt};
    listed_b.device = devices[2].owner.device();
    const std::array catalog{listed_a, listed_b};
    const auto wal = take(
      take(local_paths::make(devices[0].root)).wal(0, reader::wal(1)));
    const bool armed = found(wal, data);
    const auto life = [&](auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files,
             owner,
             std::span<const local_device_spec>{devices},
             devices[0],
             0,
             budget,
             budget,
             reserve,
             budget},
            engines::configuration()));
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            co_await body(began);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        // What a stop answers after a start that failed is not the start's.
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };
    if (armed) {
        co_await life([&](const engine_start& began) -> seastar::future<> {
            const auto& error = began.failure.error();
            require(
              began.state == engine_state::stopped && began.unavailable == 0
                && error
                && runtime::file_detail(*error)
                     == runtime::file_failure_detail::device_io,
              "a start whose read of the WAL failed set a data device aside "
              "for it, or did not fail with it");
            co_return;
        });
    }
    co_await life([&](const engine_start& began) -> seastar::future<> {
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.unavailable == 0
            && began.recovered == 2 && began.materialized == 2,
          "a start with the WAL's reads answering again did not write A "
          "back and serve");
        co_return;
    });
}

// The same failure of a read of the WAL in a long tail,
// which the start reads again from the WAL in one pass over its span: a
// store on the image's three devices takes 128 WAL-placed batches in
// segment A on the first data device, and a crash loses its runs
// (engines::streamed_tail_store()). The failure is the WAL's: the start
// fails with it and sets no data device aside. With the read answering
// again, the next start writes segment A back and is ready. `crash` stops
// the shard as the crash leaves it; `found(wal, data)` is told the WAL file
// and the data file of segment A after the crash, and answers whether the
// fault is armed: a run it is not armed in only starts and stops.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Crash,
  typename Found>
seastar::future<> streamed_wal_read_failure_fails_start(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer,
  Crash crash,
  Found found) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await made_one_store(files, owner, devices, budget, work, drive);
    const auto config = engines::streamed_tail_configuration();
    constexpr std::uint32_t batches = 128;
    const auto stored = co_await engines::streamed_tail_store<Clock>(
      files,
      owner,
      std::span<const local_device_spec>{devices},
      devices[0],
      devices[1],
      budget,
      reserve,
      drive,
      timer,
      config,
      1,
      batches,
      false,
      crash);
    const auto a = appends::context(1);
    const auto data = take(
      take(local_paths::make(devices[1].root))
        .segment_file(
          0, {a.segment(), a.generation()}, local_segment_file::data));
    const auto wal = take(
      take(local_paths::make(devices[0].root)).wal(0, stored.wal));
    const std::array catalog{placed_on(devices, 1, 1)};
    const bool armed = found(wal, data);
    const auto life = [&](auto body) -> seastar::future<> {
        lifecycle::told heard;
        auto engine = take(
          engine_type::make(
            {files,
             owner,
             std::span<const local_device_spec>{devices},
             devices[0],
             0,
             budget,
             budget,
             reserve,
             budget},
            config));
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), catalog, {heard.sink(), {}, {}}, 0));
            co_await body(began);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        // What a stop answers after a start that failed is not the start's.
        static_cast<void>(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    };
    if (armed) {
        co_await life([&](const engine_start& began) -> seastar::future<> {
            const auto& error = began.failure.error();
            require(
              began.state == engine_state::stopped && began.unavailable == 0
                && error
                && runtime::file_detail(*error)
                     == runtime::file_failure_detail::device_io,
              "a start whose read of the WAL failed in a tail it read in one "
              "pass set a data device aside for it, or did not fail with it");
            co_return;
        });
    }
    co_await life([&](const engine_start& began) -> seastar::future<> {
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.unavailable == 0
            && began.recovered == 1 && began.materialized == batches,
          "a start with the WAL's reads answering again did not write A "
          "back and serve");
        co_return;
    });
}

// A restart whose shard holds more prepared segments than the process that
// wrote its owner's catalog (a larger appends budget does that), over a
// catalog of sealed segments filling every place and row the shard has for
// them and more. Here they are on the second data device, gone at the
// start: no checkpoint of the process passes their marks, as with a WAL
// held below the head. The catalog's rows are within one restart's bound,
// and the shard keeps them so: it admits no prepared segment while those
// rows hold the catalog's room, so that no later start is refused for a
// catalog longer than it reads.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> sealed_rows_beyond_places(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec, 3> devices,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    using engine_type = local_engine<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await made_one_store(files, owner, devices, budget, work, drive);
    auto config = engines::configuration();
    config.table.maximum_prepared = 2;
    config.table.maximum_deleting = 1;
    // One place among the sealed beside twice the writable, the prepared
    // and the removals.
    config.table.maximum_restart_catalog = static_cast<std::uint32_t>(
      config.table.listed_unsealed() + 1);
    const auto make = [&] {
        return take(
          engine_type::make(
            {files,
             owner,
             std::span<const local_device_spec>{devices},
             devices[0],
             0,
             budget,
             budget,
             reserve,
             budget},
            config));
    };
    {
        lifecycle::told heard;
        auto engine = make();
        runtime::first_failure failed;
        try {
            const auto began = co_await drive.lifecycle(engine->start(
              timer, timer.deadlines(), {}, {heard.sink(), {}, {}}, 0));
            take(began.failure.outcome());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(engine->stop()));
        take(failed.outcome());
    }
    // As many sealed rows as the catalog holds beside the prepared and the
    // removal its last process kept none of: the place among the sealed and
    // the four rows a restart takes in, and two more.
    const std::uint32_t listed = config.table.maximum_restart_catalog - 1;
    std::vector<recovery_catalog_entry> catalog;
    for (std::uint32_t generation = 1; generation <= listed; ++generation) {
        auto entry = placed_on(devices, 2, generation);
        entry.sealed = take(local_publication_generation::make(1));
        catalog.push_back(entry);
    }
    const auto away = take(
      runtime::file_path::make(std::string{devices[2].root.value()} + "-away"));
    take(
      co_await drive.lifecycle(files.rename(
        devices[2].root, away, runtime::file_rename_policy::no_replace)));
    lifecycle::told heard;
    auto engine = make();
    runtime::first_failure failed;
    try {
        const auto began = co_await drive.lifecycle(engine->start(
          timer,
          timer.deadlines(),
          std::span<const recovery_catalog_entry>{catalog},
          {heard.sink(), {}, {}},
          0));
        take(began.failure.outcome());
        require(
          began.state == engine_state::ready && began.unavailable == listed
            && began.unheld == 0,
          "a start with its sealed rows on a lost device was not ready, or "
          "left some of them holding nothing");
        shared_out<Clock>(*engine);
        auto& table = *engine->table();
        // A prepare would add a row to the owner's catalog, which holds as
        // many as one restart lists but for the removal's place.
        seastar::abort_source given_up;
        auto prepared = table.prepare(
          lifecycle::creation(devices[1], listed + 1), work, &given_up);
        co_await lifecycle::pass<Clock>(drive, timer, 20);
        const bool admitted = prepared.available();
        given_up.request_abort();
        static_cast<void>(co_await drive.lifecycle(std::move(prepared)));
        require(
          !admitted,
          "a shard admitted a prepared segment while sealed rows its start "
          "could not mark held its owner's catalog at its bound");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(engine->stop()));
    take(
      co_await drive.lifecycle(files.rename(
        away, devices[2].root, runtime::file_rename_policy::no_replace)));
    take(failed.outcome());
}

} // namespace kwaque::storage::testing::engine_fixture_contract
