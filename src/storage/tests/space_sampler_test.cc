#include "src/base/error.h"
#include "src/base/units.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/production/clocks.h"
#include "src/runtime/production/timer.h"
#include "src/runtime/testing/contracts/native_shard_timer.h"
#include "src/runtime/time.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_types.h"
#include "src/storage/space_sampler.h"
#include "src/storage/tests/seeded_stream.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <vector>

namespace {
using namespace kwaque;
using namespace kwaque::storage;
using clock_type = runtime::production::monotonic_clock;
using runtime::testing::native_deadlines;

template<typename Id>
Id id(std::uint8_t value) {
    std::array<std::uint8_t, 16> bytes{};
    bytes.fill(value);
    return Id::make(bytes).value();
}
local_device_spec whole_store() {
    return {
      runtime::file_path::make("/c").value(),
      local_store_context::make(
        id<model::cluster_id>(1),
        id<model::broker_id>(2),
        id<device_store_id>(9),
        local_store_shard)
        .value(),
      {1,
       storage_alignment::make(byte_count{4096}).value(),
       3,
       local_device_role::all},
      {10, 9}};
}

// Three shards' device tables and what each owes, on one thread, with a
// filesystem whose numbers the test sets. `between` runs once a pass, after
// the first call of one kind and before the first of the other: between the
// question and the reading, whichever comes first.
struct shards final {
    shards() {
        for (auto& table : tables)
            table = device_table::make(devices, {}).value();
    }
    [[nodiscard]] std::unique_ptr<space_sampler>
    sampler(space_sampler_config config = {}) {
        return space_sampler::make(
                 {pools,
                  3,
                  [this](const runtime::file_path&) {
                      ++reads;
                      step(1);
                      using output
                        = runtime::result<runtime::file_system_space>;
                      if (throwing != 0) {
                          --throwing;
                          throw std::runtime_error("a filesystem read threw");
                      }
                      if (!readable)
                          return seastar::make_ready_future<output>(
                            runtime::failure(
                              storage::detail::path_error(errc::io_failure)));
                      return seastar::make_ready_future<output>(
                        runtime::file_system_space::make(
                          capacity,
                          available,
                          available,
                          read_only,
                          inodes,
                          free_inodes)
                          .value());
                  },
                  [this](std::uint32_t shard) {
                      step(2);
                      using output = runtime::result<space_sampler::owed_bytes>;
                      if (shard == deaf)
                          return seastar::make_ready_future<output>(
                            runtime::failure(
                              storage::detail::path_error(errc::unavailable)));
                      tables[shard]->await_shares();
                      space_sampler::owed_bytes owed{};
                      owed[0] = owes[shard];
                      return seastar::make_ready_future<output>(owed);
                  },
                  [this](
                    std::uint32_t shard, space_sampler::pool_shares given) {
                      tables[shard]->sampled(given, clock_type::now());
                      first = 0;
                      return seastar::make_ready_future<>();
                  },
                  [this](const runtime::first_failure& why) noexcept {
                      ++internal;
                      reported = why;
                  }},
                 config)
          .value();
    }
    // A provider of `kind` was called: the first call of the other kind in a
    // pass runs `between` first.
    void step(int kind) {
        if (first == 0) {
            first = kind;
        } else if (first != kind && first != -1) {
            first = -1;
            if (between) between();
        }
    }
    [[nodiscard]] byte_count share(std::uint32_t shard) const {
        return tables[shard]->share(device);
    }
    [[nodiscard]] device_state state(std::uint32_t shard) const {
        return *tables[shard]->state(device, clock_type::now());
    }

    std::vector<local_device_spec> devices{whole_store()};
    std::array<runtime::file_path, 1> pools{
      runtime::file_path::make("/c").value()};
    device_store_id device{id<device_store_id>(9)};
    std::array<std::unique_ptr<device_table>, 3> tables;
    std::array<byte_count, 3> owes{};
    byte_count capacity{100_GiB};
    byte_count available{50_GiB};
    std::uint64_t inodes{0}, free_inodes{0};
    bool readable{true}, read_only{false};
    std::optional<std::uint32_t> deaf;
    std::uint32_t reads{0};
    // Filesystem reads still to throw; internal failures told, and the last.
    std::uint32_t throwing{0}, internal{0};
    runtime::first_failure reported;
    int first{0};
    std::function<void()> between;
};
} // namespace

// Each shard is handed an even part of what the filesystem has after its
// floor and after what every shard still owes. A shard promises only inside
// its part, so what the shards promise together never passes what is there.
SEASTAR_TEST_CASE(space_sampler_shares_under_several_shards) {
    shards store;
    store.owes = {byte_count{4_GiB}, byte_count{2_GiB}, byte_count{}};
    auto sampler = store.sampler();
    co_await sampler->sample();
    // 50 available, 1 the floor, 6 owed: 43 to divide by three.
    const auto first = sampler->last(0);
    BOOST_REQUIRE(first.sampled);
    BOOST_CHECK_EQUAL(first.owed.value(), 6_GiB);
    BOOST_CHECK_EQUAL(first.divided.floor.value(), 1_GiB);
    BOOST_CHECK_EQUAL(first.divided.headroom.value(), 43_GiB);
    for (std::uint32_t shard = 0; shard != 3; ++shard) {
        BOOST_CHECK_EQUAL(store.share(shard).value(), 43_GiB / 3);
        BOOST_CHECK(store.state(shard) == device_state::healthy);
    }
    // One shard promises a segment: it comes off that shard's part alone,
    // and off everyone's at the next sample.
    BOOST_REQUIRE(store.tables[0]
                    ->choose(byte_count{10_GiB}, clock_type::now())
                    .has_value());
    store.tables[0]->placed(store.device, byte_count{10_GiB});
    store.owes[0] = byte_count{14_GiB};
    BOOST_CHECK_EQUAL(store.share(0).value(), 43_GiB / 3 - 10_GiB);
    BOOST_CHECK_EQUAL(store.share(1).value(), 43_GiB / 3);
    BOOST_CHECK(!store.tables[0]
                   ->choose(byte_count{10_GiB}, clock_type::now())
                   .has_value());
    co_await sampler->sample();
    for (std::uint32_t shard = 0; shard != 3; ++shard)
        BOOST_CHECK_EQUAL(store.share(shard).value(), 33_GiB / 3);
    // What the shards may promise and what they owe stay inside what the
    // filesystem has after its floor.
    BOOST_CHECK_LE(3 * (33_GiB / 3) + 16_GiB, 50_GiB - 1_GiB);

    // Another program takes the space: it shows at the next sample, and
    // nothing new is promised.
    store.available = byte_count{12_GiB};
    co_await sampler->sample();
    for (std::uint32_t shard = 0; shard != 3; ++shard) {
        BOOST_CHECK_EQUAL(store.share(shard).value(), 0U);
        BOOST_CHECK(store.state(shard) == device_state::low);
    }
    // It returns when there is room again.
    store.available = byte_count{50_GiB};
    co_await sampler->sample();
    for (std::uint32_t shard = 0; shard != 3; ++shard)
        BOOST_CHECK(store.state(shard) == device_state::healthy);
    BOOST_CHECK_EQUAL(sampler->samples(), 4U);
}

// A filesystem that cannot be read, or a shard that cannot be asked what it
// owes, leaves every shard with no share: the last good number is not used,
// and the sampling goes on.
SEASTAR_TEST_CASE(space_sampler_failed_sample_gives_no_shares) {
    shards store;
    auto sampler = store.sampler();
    co_await sampler->sample();
    BOOST_REQUIRE(store.share(0).value() != 0);
    store.readable = false;
    co_await sampler->sample();
    BOOST_CHECK(!sampler->last(0).sampled);
    for (std::uint32_t shard = 0; shard != 3; ++shard) {
        BOOST_CHECK_EQUAL(store.share(shard).value(), 0U);
        BOOST_CHECK(store.state(shard) == device_state::stale);
    }
    store.readable = true;
    co_await sampler->sample();
    BOOST_CHECK(store.state(1) == device_state::healthy);
    // One shard does not answer: what it owes is unknown, so nothing is
    // promised by anyone.
    store.deaf = 1;
    co_await sampler->sample();
    BOOST_CHECK(!sampler->last(0).sampled);
    BOOST_CHECK_EQUAL(store.share(0).value(), 0U);
    BOOST_CHECK(store.state(0) == device_state::stale);
    BOOST_CHECK(store.state(2) == device_state::stale);
    store.deaf.reset();
    co_await sampler->sample();
    BOOST_CHECK(store.state(0) == device_state::healthy);
    // A filesystem that turned read-only fails its devices on every shard.
    store.read_only = true;
    co_await sampler->sample();
    for (std::uint32_t shard = 0; shard != 3; ++shard)
        BOOST_CHECK(store.state(shard) == device_state::failed);
    BOOST_CHECK(!sampler->failure().failed());
}

// Started, it samples every period from the shard's deadlines until it is
// stopped: no sleep is made. A pass that throws is followed by a sample at the
// next period, and the count of failed passes starts again.
SEASTAR_TEST_CASE(space_sampler_samples_every_period) {
    shards store;
    space_sampler_config config;
    config.period_nanoseconds = 10'000'000;
    auto sampler = store.sampler(config);
    runtime::production::timer timer;
    native_deadlines deadlines{native_deadlines::default_touches_per_task};
    std::exception_ptr failed;
    try {
        store.throwing = 2;
        BOOST_REQUIRE(
          sampler->start(runtime::deadlines_handle{deadlines}).has_value());
        BOOST_CHECK(
          !sampler->start(runtime::deadlines_handle{deadlines}).has_value());
        seastar::abort_source never;
        for (unsigned waits = 0; waits != 500 && sampler->samples() < 5;
             ++waits)
            static_cast<void>(co_await timer.sleep_until(
              clock_type::now()
                .checked_add(runtime::monotonic_duration{10'000'000})
                .value(),
              never));
        BOOST_CHECK_GE(sampler->samples(), 5U);
        BOOST_CHECK_EQUAL(store.throwing, 0U);
        BOOST_CHECK_EQUAL(sampler->failed_passes(), 0U);
        BOOST_CHECK_EQUAL(store.internal, 0U);
        BOOST_CHECK(store.state(0) == device_state::healthy);
    } catch (...) {
        failed = std::current_exception();
    }
    co_await sampler->stop();
    const auto after = sampler->samples();
    BOOST_CHECK_EQUAL(deadlines.size(), 0U);
    static_cast<void>(co_await timer.stop());
    BOOST_CHECK_EQUAL(sampler->samples(), after);
    if (failed) std::rethrow_exception(failed);
}

// A pass that throws is counted, its shards handed nothing sampled, and the
// next pass samples again; three in a row tell the internal failure, once,
// whatever follows.
SEASTAR_TEST_CASE(space_sampler_three_failed_passes_report_internal) {
    shards store;
    auto sampler = store.sampler();
    co_await sampler->sample();
    BOOST_REQUIRE(store.state(0) == device_state::healthy);
    store.throwing = 1;
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(sampler->failed_passes(), 1U);
    BOOST_CHECK(sampler->failure().failed());
    BOOST_CHECK(store.state(0) == device_state::stale);
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(sampler->failed_passes(), 0U);
    BOOST_CHECK(store.state(0) == device_state::healthy);
    store.throwing = 2;
    co_await sampler->sample();
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(store.internal, 0U);
    store.throwing = 2;
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(sampler->failed_passes(), 3U);
    BOOST_CHECK_EQUAL(store.internal, 1U);
    BOOST_CHECK(store.reported.failed());
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(store.internal, 1U);
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(sampler->failed_passes(), 0U);
    BOOST_CHECK_EQUAL(store.internal, 1U);
    BOOST_CHECK(store.state(0) == device_state::healthy);
}

// Free inodes below a hundredth of the filesystem's mark its pool low on
// every shard, with bytes to spare; a filesystem that reports no inodes is
// never short of them.
SEASTAR_TEST_CASE(space_sampler_inodes_below_the_floor_are_low) {
    shards store;
    auto sampler = store.sampler();
    store.inodes = 1'000'000;
    store.free_inodes = 9'999;
    co_await sampler->sample();
    BOOST_CHECK(sampler->last(0).inodes_short);
    for (std::uint32_t shard = 0; shard != 3; ++shard) {
        BOOST_CHECK(store.share(shard).value() != 0);
        BOOST_CHECK(store.state(shard) == device_state::low);
    }
    store.free_inodes = 10'000;
    co_await sampler->sample();
    BOOST_CHECK(!sampler->last(0).inodes_short);
    BOOST_CHECK(store.state(0) == device_state::healthy);
    store.inodes = 0;
    store.free_inodes = 0;
    co_await sampler->sample();
    BOOST_CHECK(store.state(1) == device_state::healthy);
}

// A history of creations, writes and samples on three shards, with a write
// or a creation between each pass's question and its reading. After every
// step, what the shards still owe and may still promise together stays
// inside what the filesystem has past its floor, so nothing is promised
// twice, also for what files grew by during a sample; and a creation inside
// a sample's window is placed whenever the shard's last share covers it. The
// one excess is what a shard placed in a window beyond its new part, until
// the next sample counts it among what that shard owes.
SEASTAR_TEST_CASE(space_sampler_history_promises_nothing_twice) {
    for (std::uint32_t seed = 1; seed <= 32; ++seed) {
        BOOST_TEST_CONTEXT("seed " << seed) {
            shards store;
            space_sampler_config config;
            config.floor_minimum = byte_count{1_GiB};
            auto sampler = store.sampler(config);
            storage::testing::seeded_stream stream{seed};
            struct segment final {
                std::uint32_t shard;
                std::uint64_t bound, written;
            };
            std::vector<segment> segments;
            std::uint64_t used = store.capacity.value() / 2;
            // Placed in the current sample's window, and what the last
            // sample's windows placed beyond their shards' new parts.
            std::array<std::uint64_t, 3> windowed{};
            std::uint64_t excess = 0;
            // Each shard's share when the pass began, less what it placed in
            // the window since: what the window must still let it place.
            std::array<std::uint64_t, 3> last{};
            const auto refresh = [&] {
                store.available = byte_count{store.capacity.value() - used};
                store.owes = {};
                for (const auto& held : segments)
                    store.owes[held.shard] = byte_count{
                      store.owes[held.shard].value() + held.bound
                      - held.written};
            };
            const auto create = [&](bool inside) {
                const auto shard = static_cast<std::uint32_t>(
                  stream.next() % 3);
                const auto bound = 1_GiB + stream.next() % (4 * 1_GiB);
                const auto share = inside ? last[shard]
                                          : store.share(shard).value();
                // A pool that went low takes nothing until a sample shows
                // room for what it refused; one that is healthy takes what
                // its share covers.
                const bool healthy = store.state(shard)
                                     == device_state::healthy;
                const auto chosen = store.tables[shard]->choose(
                  byte_count{bound}, clock_type::now());
                if (inside && healthy && bound <= share)
                    BOOST_REQUIRE_MESSAGE(
                      chosen.has_value(),
                      "a creation in a sample's window was refused room "
                      "its last share holds");
                if (!chosen) return;
                store.tables[shard]->placed(*chosen, byte_count{bound});
                if (inside) {
                    windowed[shard] += bound;
                    last[shard] -= bound;
                }
                segments.push_back({shard, bound, 0});
                refresh();
            };
            const auto write = [&] {
                if (segments.empty()) return;
                auto& held = segments[stream.next() % segments.size()];
                const auto grows = std::min<std::uint64_t>(
                  held.bound - held.written, stream.next() % (2 * 1_GiB));
                held.written += grows;
                used += grows;
                refresh();
            };
            const auto check = [&] {
                const auto floor
                  = divide_space(store.capacity, store.available, {}, 3, config)
                      .floor.value();
                std::uint64_t promised = 0;
                for (std::uint32_t shard = 0; shard != 3; ++shard)
                    promised += store.owes[shard].value()
                                + store.share(shard).value();
                BOOST_REQUIRE_MESSAGE(
                  promised + floor <= store.available.value() + excess,
                  "the shards owe and may promise "
                    << promised << " bytes past a floor of " << floor
                    << " with " << store.available.value() << " available");
            };
            // Around each pass: the shares it began with, and what its
            // windows placed beyond their shards' new parts.
            const auto begin_pass = [&] {
                windowed = {};
                for (std::uint32_t shard = 0; shard != 3; ++shard)
                    last[shard] = store.share(shard).value();
            };
            const auto end_pass = [&] {
                const auto part = sampler->last(0).divided.share.value();
                excess = 0;
                for (const auto placed : windowed)
                    excess += placed > part ? placed - part : 0;
            };
            store.between = [&] {
                if (stream.next() % 2 == 0) write();
                if (stream.next() % 2 == 0) create(true);
            };
            refresh();
            begin_pass();
            co_await sampler->sample();
            end_pass();
            for (std::uint32_t round = 0; round != 64; ++round) {
                switch (stream.next() % 3) {
                case 0:
                    create(false);
                    break;
                case 1:
                    write();
                    break;
                default:
                    begin_pass();
                    co_await sampler->sample();
                    end_pass();
                    break;
                }
                check();
            }
        }
    }
}
