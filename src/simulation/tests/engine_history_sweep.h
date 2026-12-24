#pragma once

#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/tests/engine_history_fixture.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"
#include "src/storage/tests/engine_history.h"
#include "src/storage/tests/engine_history_contract.h"
#include "src/storage/tests/engine_ledger.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_store_contract.h"

#include <seastar/core/future.hh>

#include <boost/test/unit_test.hpp>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <string>
#include <vector>

// What the history tests that cut a history share: one run of a history over a
// store of its own, the fixed histories and where what they test begins, and a
// sweep of a history's cuts.
namespace kwaque::simulation::testing::engine_history_sweep {
namespace histories = storage::testing::engine_history_contract;
using engine_history_fixture::image;
using storage::local_bucket_kind;
using storage::local_device_spec;
using storage::local_paths;
using storage::testing::engine_history;
using storage::testing::store_contract::take;
using verdict = storage::testing::engine_ledger::verdict;

// What one run saw at its crashes: the names pending as each was taken, and
// the image each left; and the image the whole run left.
struct seen final {
    std::vector<std::size_t> pending;
    std::vector<std::uint64_t> images;
    std::uint64_t last{0};
};
// A file whose end a device lost: the first segment's data file, or the
// WAL head, and the bytes left of it.
struct cut_back final {
    enum class file : std::uint8_t { segment, wal };
    file which{file::segment};
    std::uint64_t bytes{0};
};
// The one WAL file a store holds that never rotated.
inline canonical_fake_path
wal_head(fake_file_system& files, const local_device_spec& spec) {
    const auto buckets = take(
      take(local_paths::make(spec.root)).buckets(0, local_bucket_kind::wal));
    const auto under = take(
      fake_file_test_access::resolve(files, buckets.value()));
    std::optional<canonical_fake_path> found;
    for (const auto& bucket : take(fake_file_test_access::list(files, under))) {
        const auto directory = buckets.value() + "/" + bucket.name;
        const auto held = take(
          fake_file_test_access::resolve(files, directory));
        for (const auto& entry :
             take(fake_file_test_access::list(files, held))) {
            if (!entry.name.ends_with(".wal")) continue;
            BOOST_REQUIRE(!found);
            found = take(
              fake_file_test_access::resolve(
                files, directory + "/" + entry.name));
        }
    }
    BOOST_REQUIRE(found);
    return *found;
}
// One run of a history over a store of its own. Each file of `cut` is cut back
// before each start that follows a crash, as a device that lost what was
// written past its bytes would leave it.
inline seastar::future<histories::history_report> run_one(
  const engine_history& history,
  histories::history_cuts cuts,
  seen* crashes = nullptr,
  std::vector<cut_back> cut = {},
  histories::history_settings settings = {}) {
    simulation::testing::engine_history_fixture::around looked;
    looked.crashing = [crashes](fake_file_system& files, std::uint32_t) {
        if (crashes)
            crashes->pending.push_back(
              fake_file_test_access::pending_namespace_groups(files));
    };
    looked.starting =
      [crashes, cut](
        fake_file_system& files, const local_device_spec& spec, std::uint32_t) {
          if (crashes) crashes->images.push_back(image(files));
          for (const auto& back : cut) {
              const auto held
                = back.which == cut_back::file::wal
                    ? wal_head(files, spec)
                    : take(
                        fake_file_test_access::resolve(
                          files,
                          storage::testing::local_append_contract::segment_path(
                            spec, 1)
                            .value()));
              BOOST_REQUIRE_GT(
                take(fake_file_test_access::visible_size(files, held)),
                back.bytes);
              take(fake_file_test_access::truncate(files, held, back.bytes));
          }
      };
    looked.over = [crashes](fake_file_system& files) {
        if (crashes) crashes->last = image(files);
    };
    co_return co_await simulation::testing::engine_history_fixture::run(
      history, cuts, std::move(looked), false, std::move(settings));
}
inline void
holds(const histories::history_report& report, const std::string& what) {
    BOOST_REQUIRE_MESSAGE(
      report.verdict == verdict::holds,
      what << ": verdict " << static_cast<unsigned>(report.verdict) << " about "
           << report.about);
}

// A history and where what it tests begins: the operations before `from`
// only set it up, and no crash is taken in them.
struct tested final {
    engine_history history;
    std::size_t from;
};
// Two segments, then a group of requests over both.
inline tested appended() { return {storage::testing::appended_history(), 2}; }
// One segment's small, large and small request, each in its own place.
inline tested placed() { return {storage::testing::placed_history(), 1}; }
// A segment with requests, then another that follows it while it seals,
// and a checkpoint.
inline tested rolled() { return {storage::testing::rolled_history(), 3}; }
// A segment with requests, then its seal, a checkpoint and its removal.
inline tested removed() { return {storage::testing::removed_history(), 3}; }

// Every cut is taken, and a history is cut from its first operation, only
// when that is asked for: it takes many times what a sample does.
inline bool whole_sweeps() {
    return std::getenv("KWAQUE_FULL_SWEEPS") != nullptr;
}

// One cut of a sweep: where it was taken, what the crash left, and what the
// start after it changed, sealed and removed.
struct taken final {
    std::uint64_t cut;
    std::size_t pending;
    std::uint64_t image;
    std::uint64_t after;
    std::uint32_t sealed;
    std::uint32_t temporaries;
};
// A history's first life cut after its device's changes, each cut a store of
// its own: every cut when the whole is asked for, otherwise `sample` of them.
inline seastar::future<std::vector<taken>> sweep(
  const engine_history& history,
  std::size_t from,
  std::uint64_t sample,
  bool leading = false) {
    histories::history_cuts cuts;
    cuts.from = whole_sweeps() ? 0 : from;
    const auto uncut = co_await run_one(history, cuts);
    holds(uncut, "the uncut history");
    BOOST_REQUIRE(!uncut.reached[0]);
    const bool every = whole_sweeps() || leading;
    const auto last = whole_sweeps() || !leading
                        ? uncut.changes[0]
                        : std::min(uncut.changes[0], sample - 1);
    const auto apart = every
                         ? 1
                         : std::max<std::uint64_t>(1, (last + sample) / sample);
    std::vector<taken> all;
    for (std::uint64_t cut = 0; cut <= last; cut += apart) {
        seen one;
        cuts.at[0] = cut;
        const auto report = co_await run_one(history, cuts, &one);
        holds(report, "cut " + std::to_string(cut));
        // A run that took fewer changes than the uncut one ends the sweep.
        if (!report.reached[0]) break;
        BOOST_REQUIRE(
          report.lives == 2 && one.pending.size() == 1
          && one.images.size() == 1);
        all.push_back(
          {cut,
           one.pending[0],
           one.images[0],
           report.changes[1],
           report.recovered_sealed,
           report.temporaries});
    }
    co_return all;
}
} // namespace kwaque::simulation::testing::engine_history_sweep
