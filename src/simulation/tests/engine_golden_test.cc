#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/tests/engine_history_fixture.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/storage/tests/engine_fixture_contract.h"
#include "src/storage/tests/engine_history.h"
#include "src/storage/tests/engine_history_contract.h"
#include "src/storage/tests/engine_ledger.h"
#include "src/storage/tests/local_store_contract.h"

#include <seastar/core/future.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstdint>
#include <ios>
#include <memory>
#include <sstream>
#include <utility>
#include <vector>

// What the engine stores, as goldens on the simulated file system: the store
// a fixed history leaves, as one number, and the engine started on a store
// image it never wrote. Every build and processor runs these.
namespace {
using namespace kwaque;
using namespace kwaque::simulation;
using namespace kwaque::storage;
using namespace kwaque::storage::testing::store_contract;
using namespace kwaque::simulation::testing::local_store_fixture;
using simulation::testing::engine_history_fixture::image;
using simulation::testing::engine_history_fixture::stored_file;
using simulation::testing::engine_history_fixture::stored_files;
using verdict = storage::testing::engine_ledger::verdict;

// The checked-in store image on three devices of its own beside the
// fixture's store, and the engine started on it.
seastar::future<> on_the_image(bool sealed) {
    namespace image = storage::testing::engine_fixture_contract;
    co_await with_reserved_store(
      [sealed](
        auto& files,
        auto&,
        auto&,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) -> seastar::future<> {
          const std::array roots{
            take(runtime::file_path::make("/kwaque/w")),
            take(runtime::file_path::make("/kwaque/a")),
            take(runtime::file_path::make("/kwaque/b"))};
          for (const auto& root : roots)
              take(co_await drive.lifecycle(files.create_directories(root)));
          const auto devices = image::devices(
            roots, {{{1, 2}, {1, 3}, {1, 4}}});
          ownership_input owner{devices};
          co_await image::started_on_the_image<simulation::monotonic_clock>(
            files, owner, devices, budget, reserve, drive, timer, sealed);
      });
}
// The image with one data device lost, then back.
SEASTAR_TEST_CASE(engine_fixture_fake_lost_device_set_aside) {
    namespace image = storage::testing::engine_fixture_contract;
    co_await with_reserved_store(
      [](
        auto& files,
        auto&,
        auto&,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) -> seastar::future<> {
          const std::array roots{
            take(runtime::file_path::make("/kwaque/w")),
            take(runtime::file_path::make("/kwaque/a")),
            take(runtime::file_path::make("/kwaque/b"))};
          for (const auto& root : roots)
              take(co_await drive.lifecycle(files.create_directories(root)));
          const auto devices = image::devices(
            roots, {{{1, 2}, {1, 3}, {1, 4}}});
          ownership_input owner{devices};
          co_await image::lost_device_set_aside<simulation::monotonic_clock>(
            files, owner, devices, budget, reserve, drive, timer);
      });
}
// Three devices of their own beside the fixture's store, as the image is
// laid out on, and `body` run on them: with `long_run`, room in the trace
// for the events of several lives.
// `failed_flush` is what a flush the faults fail does to what it covered.
template<typename Body>
seastar::future<> on_three_devices(
  Body body,
  bool long_run = false,
  std::vector<fault_rule> faults = {},
  fake_failed_flush failed_flush = fake_failed_flush::retain) {
    namespace image = storage::testing::engine_fixture_contract;
    co_await with_store<true>(
      [&body](
        auto& files,
        auto&,
        auto&,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) -> seastar::future<> {
          const std::array roots{
            take(runtime::file_path::make("/kwaque/w")),
            take(runtime::file_path::make("/kwaque/a")),
            take(runtime::file_path::make("/kwaque/b"))};
          for (const auto& root : roots)
              take(co_await drive.lifecycle(files.create_directories(root)));
          // Their names survive a crash, as the fixture's store's does.
          take(
            fake_file_test_access::sync_directory(
              files, take(fake_file_test_access::resolve(files, "/kwaque"))));
          const auto devices = image::devices(
            roots, {{{1, 2}, {1, 3}, {1, 4}}});
          ownership_input owner{devices};
          co_await body(files, owner, devices, budget, reserve, drive, timer);
      },
      {.faults = std::move(faults),
       .long_run = long_run,
       .failed_flush = failed_flush});
}
// The file a contract asks about before the flush it sets to fail, and the
// flushes the fake had been asked for of it then, found by a run with
// nothing set to fail. Creation order is deterministic, so a later
// environment makes the file the same object, and its next flush is the one
// to fail.
struct flush_target final {
    std::uint64_t object{0}, flushes{0};
    // The operation counted and failed: flushes, or another.
    runtime::builtin_fault_point point{
      runtime::builtin_fault_point::file_flush};
    auto finder(fake_file_system& files) {
        return [this, &files](const runtime::file_path& path) {
            const auto found = take(
              fake_file_test_access::lookup(
                files,
                take(fake_file_test_access::resolve(files, path.value()))));
            object = found.value();
            flushes = take(
              fake_file_test_access::occurrences(files, found, point));
            return false;
        };
    }
    // The fault the next run is given: that next operation fails before
    // its effect, with `detail`.
    [[nodiscard]] std::vector<fault_rule>
    fails(runtime::file_failure_detail detail) const {
        const auto next = take(runtime::fault_occurrence::make(flushes + 1));
        return {take(
          fault_rule::make(
            take(fault_rule_id::make(1)),
            point,
            runtime::fault_object_key::from_u64(object),
            next,
            next,
            fault_selector::once(),
            take(
              runtime::fault_decision::make_file_failure(
                runtime::fault_action::file_failure_before_effect, detail))))};
    }
};
// The same image after a crash lost segment A's blocks, and the engine
// started on it twice.
seastar::future<> materialized_on_the_image() {
    namespace image = storage::testing::engine_fixture_contract;
    co_await with_reserved_store(
      [](
        auto& files,
        auto&,
        auto&,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) -> seastar::future<> {
          const std::array roots{
            take(runtime::file_path::make("/kwaque/w")),
            take(runtime::file_path::make("/kwaque/a")),
            take(runtime::file_path::make("/kwaque/b"))};
          for (const auto& root : roots)
              take(co_await drive.lifecycle(files.create_directories(root)));
          const auto devices = image::devices(
            roots, {{{1, 2}, {1, 3}, {1, 4}}});
          ownership_input owner{devices};
          co_await image::materialized_on_the_image<
            simulation::monotonic_clock>(
            files, owner, devices, budget, reserve, drive, timer);
      });
}
} // namespace

// The store that history leaves is the same store on every build: every
// name and every byte of it, as one number written down here. A debug and
// an optimized build, either allocator, a shuffled task order and another
// processor all reach it. A change to anything this history stores changes
// it, and is then a change made on purpose with this number beside it. What
// it stores is the tests' configuration's: its WAL holds no spare file and
// no control reserve, and its one life has no crash, so it holds no seal
// decision, recovered seal or temporary; those are pinned by the cases that
// make them, not by this number. No compressor runs in the history, so none
// of these bytes is one's output.
// When the number differs, the files, sizes and page digests that follow it
// are set beside the same listing from a build that holds the number, which
// it prints at Boost's message level (BOOST_TEST_LOG_LEVEL=message).
SEASTAR_TEST_CASE(engine_history_fake_the_store_is_the_same_on_every_build) {
    std::uint64_t left = 0;
    std::vector<stored_file> stored;
    simulation::testing::engine_history_fixture::around looked;
    looked.over = [&left, &stored](fake_file_system& files) {
        left = image(files);
        stored = stored_files(files);
    };
    const auto report
      = co_await simulation::testing::engine_history_fixture::run(
        storage::testing::whole_life_history(), {}, std::move(looked));
    BOOST_REQUIRE_MESSAGE(
      report.verdict == verdict::holds,
      "the uncut history: verdict " << static_cast<unsigned>(report.verdict)
                                    << " about " << report.about);
    std::ostringstream listing;
    for (const auto& file : stored) {
        listing << '\n' << file.path << ' ' << file.size << std::hex;
        for (const auto page : file.page_digests)
            listing << ' ' << page;
        listing << std::dec;
    }
    BOOST_TEST_MESSAGE("the store's files:" << listing.str());
    BOOST_CHECK_MESSAGE(
      left == UINT64_C(0x388d5782d14418a5),
      "the store's digest is 0x" << std::hex << left << std::dec
                                 << "; its files:" << listing.str());
}

// The engine starts on a store image it never wrote: every record, the WAL
// and both segments are the checked-in files, on three devices.
SEASTAR_TEST_CASE(engine_fixture_fake_started_on_the_image) {
    co_await on_the_image(false);
}

// The same image with its first segment sealed: a reader is given the two
// requests the image holds, byte for byte.
SEASTAR_TEST_CASE(engine_fixture_fake_sealed_segment_read_from_the_image) {
    co_await on_the_image(true);
}

// The same image after a crash lost segment A's blocks while the WAL kept
// their PREPAREs: the start writes them back before it publishes A.
SEASTAR_TEST_CASE(engine_fixture_fake_lost_blocks_written_from_the_wal) {
    co_await materialized_on_the_image();
}

// The image with segment A's device lost: removals look only at the device
// the start read.
SEASTAR_TEST_CASE(engine_fixture_fake_removal_beside_lost_device) {
    co_await on_three_devices([](auto&&... shared) {
        return storage::testing::engine_fixture_contract::
          removal_beside_lost_device<simulation::monotonic_clock>(shared...);
    });
}

// The image with segment B's device lost, and the WAL held at its retained
// limit by B's PREPARE.
SEASTAR_TEST_CASE(engine_fixture_fake_pressure_names_lost_device) {
    co_await on_three_devices([](auto&&... shared) {
        return storage::testing::engine_fixture_contract::
          pressure_names_lost_device<simulation::monotonic_clock>(shared...);
    });
}

// A store on the image's three devices whose second data device is lost
// with a seal decision that reads the WAL, then back.
SEASTAR_TEST_CASE(engine_fixture_fake_lost_device_keeps_decision) {
    co_await on_three_devices(
      [](auto&&... shared) {
          return storage::testing::engine_fixture_contract::
            lost_device_keeps_decision<simulation::monotonic_clock>(shared...);
      },
      true);
}

// The image whose start meets one read of a data device failing for its
// device: a run with nothing set to fail finds the file, and for the walk
// how many reads the start made of it before its merge began to scan the
// WAL's records (the first read of the WAL that does not begin at its start:
// what reads the WAL before it reads only its head); the next run fails the
// read after those. With `point` another operation on the file fails, its
// first, with `detail`.
namespace {
seastar::future<> read_failed_at_start(
  storage::testing::engine_fixture_contract::failed_read which,
  runtime::builtin_fault_point point = runtime::builtin_fault_point::file_read,
  runtime::file_failure_detail detail
  = runtime::file_failure_detail::device_io) {
    namespace image = storage::testing::engine_fixture_contract;
    struct seen final {
        std::uint64_t target{0}, wal{0}, before{0};
        bool wal_read{false};
    };
    const auto found = std::make_shared<seen>();
    for (const bool armed : {false, true}) {
        std::vector<fault_rule> faults;
        if (armed)
            faults.push_back(fails_at(
              1,
              point,
              found->target,
              which == image::failed_read::walk ? found->before + 1 : 1,
              detail));
        co_await on_three_devices(
          [found, which, armed](
            auto& files,
            auto& owner,
            auto& devices,
            auto& budget,
            auto& reserve,
            auto drive,
            auto& timer) -> seastar::future<> {
              co_await image::read_failure_sets_device_aside<
                simulation::monotonic_clock>(
                files,
                owner,
                devices,
                budget,
                reserve,
                drive,
                timer,
                which,
                [&files, found, armed](
                  const runtime::file_path& target,
                  const runtime::file_path& wal) {
                    if (armed) return true;
                    found->target = object_at(files, target);
                    found->wal = object_at(files, wal);
                    fake_file_test_access::observe_reads(
                      files,
                      [found](
                        fake_object_id id,
                        std::uint64_t at,
                        std::size_t) noexcept {
                          if (found->wal_read) return;
                          if (id.value() == found->wal && at != 0)
                              found->wal_read = true;
                          if (id.value() == found->target) ++found->before;
                      });
                    return false;
                });
              fake_file_test_access::observe_reads(files, {});
          },
          true,
          std::move(faults));
        BOOST_REQUIRE_MESSAGE(
          found->wal_read, "the start the faults are found by read no WAL");
    }
}
} // namespace

// The image after a crash lost the blocks of segment A, whose start meets
// one read of the WAL failing for its device while it writes the run of
// segment A back from it: a run with nothing set to fail counts the WAL's
// reads until the start first writes the data file of segment A, which only
// the recovering publications' pass does, writing what it has just read; the
// next run fails the last of them.
namespace {
seastar::future<> wal_read_failed_at_start() {
    namespace image = storage::testing::engine_fixture_contract;
    struct seen final {
        std::uint64_t wal{0}, data{0}, reads{0}, nth{0};
    };
    const auto found = std::make_shared<seen>();
    for (const bool armed : {false, true}) {
        std::vector<fault_rule> faults;
        if (armed)
            faults.push_back(fails_at(
              1,
              runtime::builtin_fault_point::file_read,
              found->wal,
              found->nth,
              runtime::file_failure_detail::device_io));
        co_await on_three_devices(
          [found, armed](
            auto& files,
            auto& owner,
            auto& devices,
            auto& budget,
            auto& reserve,
            auto drive,
            auto& timer) -> seastar::future<> {
              co_await image::wal_read_failure_fails_start<
                simulation::monotonic_clock>(
                files,
                owner,
                devices,
                budget,
                reserve,
                drive,
                timer,
                [&files, found, armed](
                  const runtime::file_path& wal,
                  const runtime::file_path& data) {
                    if (armed) return true;
                    found->wal = object_at(files, wal);
                    found->data = object_at(files, data);
                    fake_file_test_access::observe_reads(
                      files,
                      [found](
                        fake_object_id id,
                        std::uint64_t,
                        std::size_t) noexcept {
                          if (id.value() == found->wal) ++found->reads;
                      });
                    fake_file_test_access::observe_writes(
                      files,
                      [found](
                        fake_object_id id,
                        std::uint64_t,
                        std::size_t) noexcept {
                          if (id.value() == found->data && found->nth == 0)
                              found->nth = found->reads;
                      });
                    return false;
                });
              fake_file_test_access::observe_reads(files, {});
              fake_file_test_access::observe_writes(files, {});
          },
          true,
          std::move(faults));
        BOOST_REQUIRE_MESSAGE(
          found->nth != 0,
          "the start the fault is found by wrote nothing of segment A");
    }
}
} // namespace

// The same failure while the start reads a long tail again
// from the WAL in one pass over its span: a run with nothing set to fail
// counts the WAL's reads, from the store's first life on, until the start
// first writes the data file of segment A, which only the recovering
// publications' pass does, writing what that pass has just read; the next
// run fails the last of them.
namespace {
seastar::future<> streamed_wal_read_failed_at_start() {
    namespace image = storage::testing::engine_fixture_contract;
    struct seen final {
        std::uint64_t wal{0}, data{0}, nth{0};
        // Reads of each object, by its number.
        std::vector<std::uint64_t> reads = std::vector<std::uint64_t>(4096);
    };
    const auto found = std::make_shared<seen>();
    for (const bool armed : {false, true}) {
        std::vector<fault_rule> faults;
        if (armed)
            faults.push_back(fails_at(
              1,
              runtime::builtin_fault_point::file_read,
              found->wal,
              found->nth,
              runtime::file_failure_detail::device_io));
        co_await on_three_devices(
          [found, armed](
            auto& files,
            auto& owner,
            auto& devices,
            auto& budget,
            auto& reserve,
            auto drive,
            auto& timer) -> seastar::future<> {
              if (!armed) {
                  fake_file_test_access::observe_reads(
                    files,
                    [found](
                      fake_object_id id, std::uint64_t, std::size_t) noexcept {
                        if (id.value() < found->reads.size())
                            ++found->reads[id.value()];
                    });
                  fake_file_test_access::observe_writes(
                    files,
                    [found](
                      fake_object_id id, std::uint64_t, std::size_t) noexcept {
                        if (
                          found->data != 0 && id.value() == found->data
                          && found->nth == 0)
                            found->nth = found->reads[found->wal];
                    });
              }
              co_await image::streamed_wal_read_failure_fails_start<
                simulation::monotonic_clock>(
                files,
                owner,
                devices,
                budget,
                reserve,
                drive,
                timer,
                crash_and_stop(files, drive),
                [&files, found, armed](
                  const runtime::file_path& wal,
                  const runtime::file_path& data) {
                    if (armed) return true;
                    found->wal = object_at(files, wal);
                    found->data = object_at(files, data);
                    return false;
                });
              fake_file_test_access::observe_reads(files, {});
              fake_file_test_access::observe_writes(files, {});
          },
          true,
          std::move(faults));
        BOOST_REQUIRE_MESSAGE(
          found->nth != 0 && found->wal < found->reads.size(),
          "the start the fault is found by wrote nothing of segment A");
    }
}
} // namespace

SEASTAR_TEST_CASE(engine_fixture_fake_streamed_wal_read_failure_fails_start) {
    co_await streamed_wal_read_failed_at_start();
}

// A restart with more prepared places than the last process over a catalog
// of sealed rows beyond the shard's places, on a device gone at the start.
SEASTAR_TEST_CASE(engine_fixture_fake_sealed_rows_beyond_places) {
    co_await on_three_devices([](auto&&... shared) {
        return storage::testing::engine_fixture_contract::
          sealed_rows_beyond_places<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(engine_fixture_fake_wal_read_failure_fails_start) {
    co_await wal_read_failed_at_start();
}

SEASTAR_TEST_CASE(engine_fixture_fake_read_failure_of_publication_sets_aside) {
    co_await read_failed_at_start(
      storage::testing::engine_fixture_contract::failed_read::publication);
}

SEASTAR_TEST_CASE(engine_fixture_fake_read_failure_of_walk_sets_aside) {
    co_await read_failed_at_start(
      storage::testing::engine_fixture_contract::failed_read::walk);
}

SEASTAR_TEST_CASE(engine_fixture_fake_read_failure_keeps_sealed_reads) {
    co_await read_failed_at_start(
      storage::testing::engine_fixture_contract::failed_read::
        sealed_publication);
}

// A stat of the publication that answers what the file layer cannot name,
// as a file of a kind no file has does: an I/O failure of its device.
SEASTAR_TEST_CASE(engine_fixture_fake_unnamed_stat_sets_aside) {
    co_await read_failed_at_start(
      storage::testing::engine_fixture_contract::failed_read::publication,
      runtime::builtin_fault_point::file_stat,
      runtime::file_failure_detail::unknown);
}

// A store on the image's three devices whose second data device fails a
// flush of what a start writes there itself: the seal of a decision it
// carries out (`deciding`), or the fresh flush before a recovering
// publication. A run with nothing failing finds the segment's data file and
// its flushes first. Each crash leaves the devices down while the shard
// stops, so the stop writes nothing. The failed flush does to what it
// covered what `mode` says. With `refused`, the device refuses the first
// write the start makes there for want of permission instead.
namespace {
seastar::future<> data_device_failed_at_start(
  bool deciding,
  fake_failed_flush mode = fake_failed_flush::retain,
  bool refused = false) {
    flush_target found;
    if (refused) found.point = runtime::builtin_fault_point::file_write;
    const auto detail = refused ? runtime::file_failure_detail::permission
                                : runtime::file_failure_detail::device_io;
    for (const bool armed : {false, true})
        co_await on_three_devices(
          [&found, deciding, armed](
            auto& files,
            auto& owner,
            auto& devices,
            auto& budget,
            auto& reserve,
            auto drive,
            auto& timer) -> seastar::future<> {
              const auto crash = crash_and_stop(files, drive);
              const auto finder = found.finder(files);
              co_await storage::testing::engine_fixture_contract::
                data_device_failed_at_start<simulation::monotonic_clock>(
                  files,
                  owner,
                  devices,
                  budget,
                  reserve,
                  drive,
                  timer,
                  deciding,
                  [armed, &finder](const runtime::file_path& path) {
                      return armed || finder(path);
                  },
                  crash);
          },
          true,
          armed ? found.fails(detail) : std::vector<fault_rule>{},
          mode);
}
} // namespace

SEASTAR_TEST_CASE(
  engine_fixture_fake_data_device_failed_carrying_out_retained) {
    co_await data_device_failed_at_start(true);
}

SEASTAR_TEST_CASE(engine_fixture_fake_data_device_failed_publishing_recovered) {
    co_await data_device_failed_at_start(false);
}

SEASTAR_TEST_CASE(
  engine_fixture_fake_data_device_failed_carrying_out_reverted) {
    co_await data_device_failed_at_start(true, fake_failed_flush::revert);
}

SEASTAR_TEST_CASE(
  engine_fixture_fake_data_device_failed_carrying_out_forgotten) {
    co_await data_device_failed_at_start(true, fake_failed_flush::forget_file);
}

SEASTAR_TEST_CASE(
  engine_fixture_fake_data_device_failed_carrying_out_forgotten_device) {
    co_await data_device_failed_at_start(
      true, fake_failed_flush::forget_device);
}

SEASTAR_TEST_CASE(engine_fixture_fake_data_device_refused_carrying_out) {
    co_await data_device_failed_at_start(true, fake_failed_flush::retain, true);
}
