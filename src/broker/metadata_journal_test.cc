#include "src/base/units.h"
#include "src/broker/native_store_test_support.h"
#include "src/raft/tests/journal_contract.h"
#include "src/raft/tests/journal_harness.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/production/file.h"
#include "src/runtime/testing/test_directory.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/thread.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <memory>
#include <vector>

// The journal's contract on the production file system.
namespace {
using namespace kwaque;
using namespace kwaque::raft::testing;
namespace contract = kwaque::raft::testing::journal_contract;
using native_shard = shard_journal<
  runtime::production::file_system,
  broker::testing::draining_driver>;

template<typename Case>
seastar::future<> on_journal(Case of, bool restarts = true) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [&of, restarts](seastar::tmp_dir& directory) -> seastar::future<> {
            co_await broker::testing::with_native_classes(
              std::array{directory.get_path() / "store"},
              broker::testing::one_device,
              [&of, restarts](
                auto& files,
                auto&,
                const auto& devices,
                resource::resource_manager& manager,
                auto drive,
                auto& timer) -> seastar::future<> {
                  co_await seastar::async([&] {
                      native_shard shard{
                        files,
                        devices[0].root,
                        devices[0].shard_owner(0).value(),
                        manager,
                        runtime::deadlines_handle{timer.deadlines()},
                        drive,
                        small_journal(),
                        // The device's own answer to every restart.
                        {.free_files = 3, .restarts = restarts}};
                      of(shard);
                      must(shard.close());
                      // What the device holds decodes whole, write by write.
                      BOOST_CHECK_GT(shard.scan().size(), 1U);
                  });
              });
        }));
}
} // namespace

SEASTAR_TEST_CASE(metadata_journal_native_terms_and_bounds) {
    return on_journal(
      [](native_shard& shard) { contract::terms_and_bounds(shard); });
}
SEASTAR_TEST_CASE(metadata_journal_native_entries_in_ranges) {
    return on_journal(
      [](native_shard& shard) { contract::entries_in_ranges(shard); });
}
SEASTAR_TEST_CASE(metadata_journal_native_overwrites) {
    return on_journal([](native_shard& shard) { contract::overwrites(shard); });
}
SEASTAR_TEST_CASE(metadata_journal_native_configurations_by_index) {
    return on_journal(
      [](native_shard& shard) { contract::configurations_by_index(shard); });
}
SEASTAR_TEST_CASE(metadata_journal_native_installed_snapshots) {
    return on_journal(
      [](native_shard& shard) { contract::installed_snapshots(shard); });
}
SEASTAR_TEST_CASE(metadata_journal_native_entries_that_stay) {
    return on_journal(
      [](native_shard& shard) { contract::entries_that_stay(shard); });
}
SEASTAR_TEST_CASE(metadata_journal_native_carried_logs) {
    return on_journal(
      [](native_shard& shard) { contract::carried_logs(shard); });
}
SEASTAR_TEST_CASE(metadata_journal_native_refused_changes) {
    return on_journal(
      [](native_shard& shard) { contract::refused_changes(shard); });
}
SEASTAR_TEST_CASE(metadata_journal_native_clean_then_create) {
    return on_journal(
      [](native_shard& shard) { contract::clean_then_create(shard); });
}
SEASTAR_TEST_CASE(metadata_journal_native_many_entries) {
    return on_journal(
      [](native_shard& shard) { contract::many_entries(shard); });
}
SEASTAR_TEST_CASE(metadata_journal_native_random_logs) {
    return on_journal(
      [](native_shard& shard) { contract::random_logs(shard, 4, 300); }, false);
}
SEASTAR_TEST_CASE(metadata_journal_native_random_logs_and_restarts) {
    return on_journal(
      [](native_shard& shard) { contract::random_logs(shard, 5, 30); });
}
// Proposals of many groups offered together, on a device that answers when it
// likes.
SEASTAR_TEST_CASE(metadata_journal_native_proposals_share_writes) {
    return on_journal([](native_shard& shard) {
        std::vector<raft::group_log_ptr> groups;
        for (std::uint32_t number = 0; number != 32; ++number)
            groups.push_back(shard.create(number));
        const auto before = shard.log->statistics();
        for (std::uint64_t round = 0; round != 8; ++round) {
            std::vector<std::unique_ptr<staged_batch>> batches;
            std::vector<seastar::future<runtime::result<void>>> reports;
            for (const auto& group : groups) {
                auto& of = *batches.emplace_back(
                  std::make_unique<staged_batch>());
                of.append(group, std::nullopt, {command(1, round, 200)});
                reports.push_back(of.batch.reported());
                must(shard.log->propose(of.batch, raft::journal_lane::ordinary)
                       .get());
            }
            for (auto& report : reports)
                must(report.get());
        }
        const auto after = shard.log->statistics();
        BOOST_CHECK_EQUAL(after.entries, before.entries + 8 * 32);
        BOOST_CHECK_LE(after.writes, before.writes + 8 * 32);
        for (const auto& group : groups)
            BOOST_CHECK_EQUAL(group->last_index().value(), 9U);
    });
}
