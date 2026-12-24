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
#include "src/runtime/waiting.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_types.h"
#include "src/storage/space_sampler.h"
#include "src/storage/tests/seeded_stream.h"
#include "src/storage/tests/uniform_shares.h"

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
using storage::testing::uniform_shares;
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
      {10, 9},
      storage_alignment::make(byte_count{4096}).value()};
}

// Three shards' device tables and what each owes, on one thread. `between`
// runs once a pass: between the question and the reading.
struct shards final {
    shards() {
        for (auto& table : tables)
            table = device_table::make(devices, {}).value();
    }
    [[nodiscard]] std::unique_ptr<space_sampler>
    sampler(space_sampler_config config = {}) {
        return space_sampler::make(
                 {.pools = pools,
                  .filesystems = filesystems,
                  .shards = 3,
                  .space =
                    [this](std::size_t) {
                        ++reads;
                        step(1);
                        using output = space_sampler::space_read;
                        if (throwing != 0) {
                            --throwing;
                            throw std::runtime_error("a filesystem read threw");
                        }
                        if (nothing)
                            return seastar::make_ready_future<output>(
                              std::nullopt);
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
                  .owed =
                    [this](std::uint32_t shard) {
                        step(2);
                        using output
                          = runtime::result<space_sampler::owed_bytes>;
                        if (shard == deaf)
                            return seastar::make_ready_future<output>(
                              runtime::failure(
                                storage::detail::path_error(
                                  errc::unavailable)));
                        ++asks[shard];
                        tables[shard]->await_shares();
                        space_sampler::owed_bytes owed{};
                        owed[0] = owes[shard];
                        return seastar::make_ready_future<output>(owed);
                    },
                  .hand =
                    [this](
                      std::uint32_t shard, space_sampler::pool_shares given) {
                        ++hands[shard];
                        tables[shard]->sampled(given, clock_type::now());
                        first = 0;
                        return seastar::make_ready_future<>();
                    },
                  .failed =
                    [this](const runtime::first_failure& why) noexcept {
                        ++internal;
                        reported = why;
                    }},
                 config)
          .value();
    }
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
    std::array<std::uint64_t, 1> filesystems{10};
    std::array<std::uint32_t, 3> asks{}, hands{};
    device_store_id device{id<device_store_id>(9)};
    std::array<std::unique_ptr<device_table>, 3> tables;
    std::array<byte_count, 3> owes{};
    byte_count capacity{100_GiB};
    byte_count available{50_GiB};
    std::uint64_t inodes{0}, free_inodes{0};
    bool readable{true}, read_only{false};
    // No device is left to read the pool for.
    bool nothing{false};
    std::optional<std::uint32_t> deaf;
    std::uint32_t reads{0};
    // Filesystem reads still to throw; internal failures told, and the last.
    std::uint32_t throwing{0}, internal{0};
    runtime::first_failure reported;
    int first{0};
    std::function<void()> between;
};
} // namespace

// A shard promises only inside its part, so what the shards promise
// together never passes what is there.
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
    BOOST_CHECK_LE(3 * (33_GiB / 3) + 16_GiB, 50_GiB - 1_GiB);

    store.available = byte_count{12_GiB};
    co_await sampler->sample();
    for (std::uint32_t shard = 0; shard != 3; ++shard) {
        BOOST_CHECK_EQUAL(store.share(shard).value(), 0U);
        BOOST_CHECK(store.state(shard) == device_state::low);
    }
    store.available = byte_count{50_GiB};
    co_await sampler->sample();
    for (std::uint32_t shard = 0; shard != 3; ++shard)
        BOOST_CHECK(store.state(shard) == device_state::healthy);
    BOOST_CHECK_EQUAL(sampler->samples(), 4U);
}

// The last good number is not used, and the sampling goes on.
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
    // What one shard owes is unknown, so nothing is promised by anyone.
    store.deaf = 1;
    co_await sampler->sample();
    BOOST_CHECK(!sampler->last(0).sampled);
    BOOST_CHECK_EQUAL(store.share(0).value(), 0U);
    BOOST_CHECK(store.state(0) == device_state::stale);
    BOOST_CHECK(store.state(2) == device_state::stale);
    store.deaf.reset();
    co_await sampler->sample();
    BOOST_CHECK(store.state(0) == device_state::healthy);
    store.read_only = true;
    co_await sampler->sample();
    for (std::uint32_t shard = 0; shard != 3; ++shard)
        BOOST_CHECK(store.state(shard) == device_state::failed);
    BOOST_CHECK(!sampler->failure().failed());
}

// Started, it samples every period from the shard's deadlines until it is
// stopped: no sleep is made.
SEASTAR_TEST_CASE(space_sampler_samples_every_period) {
    shards store;
    space_sampler_config config;
    config.period_nanoseconds = 10'000'000;
    auto sampler = store.sampler(config);
    runtime::production::timer timer;
    native_deadlines deadlines{native_deadlines::default_touches_per_task};
    std::exception_ptr failed;
    try {
        BOOST_REQUIRE(
          (co_await sampler->start(runtime::deadlines_handle{deadlines}))
            .has_value());
        // The first pass was made before start() returned.
        BOOST_CHECK_EQUAL(sampler->samples(), 1U);
        BOOST_CHECK(store.state(0) == device_state::healthy);
        BOOST_CHECK(
          !(co_await sampler->start(runtime::deadlines_handle{deadlines}))
             .has_value());
        store.throwing = 2;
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

// A filesystem that reports no inodes is never short of them.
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

// After every step what the shards still owe and may still promise together
// stays inside what the filesystem has. What every shard places between its
// answer and its shares is promised twice for that pass, and stays within the
// floor: a creation past its shard's part of the floor waits for the shares,
// where serving each shard its whole last share would pass the floor.
SEASTAR_TEST_CASE(space_sampler_history_promises_nothing_twice) {
    bool served_past_the_floor = false;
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
            // What each shard placed in this pass's window, and what it would
            // have placed served from its whole last share; and what the
            // window's placements pass the new shares by.
            std::array<std::uint64_t, 3> windowed{}, served{};
            std::uint64_t excess = 0;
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
                const auto bound = 64_MiB + stream.next() % 512_MiB;
                const auto chosen = store.tables[shard]->choose(
                  byte_count{bound}, clock_type::now());
                if (!chosen) return;
                if (inside) served[shard] += bound;
                if (!store.tables[shard]->fits_window(
                      *chosen, byte_count{bound})) {
                    BOOST_REQUIRE_MESSAGE(
                      inside, "a creation outside a window did not fit it");
                    // It waits for the shares.
                    return;
                }
                store.tables[shard]->placed(*chosen, byte_count{bound});
                if (inside) windowed[shard] += bound;
                segments.push_back({shard, bound, 0});
                refresh();
            };
            // A writable segment's next step, a promise of its own.
            const auto step = [&](bool inside) {
                const auto shard = static_cast<std::uint32_t>(
                  stream.next() % 3);
                const auto bytes = 1_MiB + stream.next() % 64_MiB;
                if (inside) served[shard] += bytes;
                if (!store.tables[shard]->extend(
                      store.device, byte_count{bytes}))
                    return;
                if (inside) windowed[shard] += bytes;
                segments.push_back({shard, bytes, 0});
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
                    << " with " << store.available.value() << " available and "
                    << excess << " placed past "
                    << "the shares in the last window");
            };
            const auto begin_pass = [&] {
                windowed = {};
                served = {};
            };
            const auto end_pass = [&] {
                const auto floor = sampler->last(0).divided.floor.value();
                const auto part = sampler->last(0).divided.share.value();
                std::uint64_t placed = 0, whole = 0;
                excess = 0;
                for (std::uint32_t shard = 0; shard != 3; ++shard) {
                    placed += windowed[shard];
                    whole += served[shard];
                    excess += windowed[shard] > part ? windowed[shard] - part
                                                     : 0;
                }
                BOOST_REQUIRE_MESSAGE(
                  placed <= floor,
                  "the shards placed " << placed << " bytes in one window "
                                       << "past a floor of " << floor);
                served_past_the_floor = served_past_the_floor || whole > floor;
            };
            store.between = [&] {
                if (stream.next() % 2 == 0) write();
                for (unsigned tries = 0; tries != 8; ++tries) {
                    const auto pick = stream.next() % 3;
                    if (pick == 0) create(true);
                    if (pick == 1) step(true);
                }
            };
            refresh();
            begin_pass();
            co_await sampler->sample();
            end_pass();
            for (std::uint32_t round = 0; round != 64; ++round) {
                switch (stream.next() % 3) {
                case 0:
                    if (stream.next() % 2 == 0)
                        create(false);
                    else
                        step(false);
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
    BOOST_CHECK_MESSAGE(
      served_past_the_floor,
      "no window asked for more than the floor: the bound went untested");
}

// The first pass is made before start() returns, and what it left
// unsampled is told by last(); a first pass that threw refuses the start,
// and nothing samples after it.
SEASTAR_TEST_CASE(space_sampler_first_pass_is_made_before_the_start_returns) {
    shards store;
    auto sampler = store.sampler();
    native_deadlines deadlines{native_deadlines::default_touches_per_task};
    store.readable = false;
    BOOST_REQUIRE(
      (co_await sampler->start(runtime::deadlines_handle{deadlines}))
        .has_value());
    BOOST_CHECK_EQUAL(sampler->samples(), 1U);
    BOOST_CHECK(!sampler->last(0).sampled);
    BOOST_CHECK_EQUAL(sampler->sample_failures(), 1U);
    co_await sampler->stop();
    shards thrown;
    thrown.throwing = 1;
    auto other = thrown.sampler();
    BOOST_CHECK(!(co_await other->start(runtime::deadlines_handle{deadlines}))
                   .has_value());
    BOOST_CHECK_EQUAL(other->samples(), 1U);
    co_await other->stop();
    // Judged by its first pass alone, whatever passes before it did: one that
    // threw refuses no start whose pass does not, and as many as are counted
    // hide none that does.
    shards earlier;
    auto third = earlier.sampler();
    earlier.throwing = 1;
    co_await third->sample();
    BOOST_CHECK((co_await third->start(runtime::deadlines_handle{deadlines}))
                  .has_value());
    co_await third->stop();
    shards always;
    auto fourth = always.sampler();
    const auto most = space_sampler_config{}.failed_passes;
    always.throwing = most + 1;
    for (std::uint32_t pass = 0; pass != most; ++pass)
        co_await fourth->sample();
    BOOST_CHECK(!(co_await fourth->start(runtime::deadlines_handle{deadlines}))
                   .has_value());
    co_await fourth->stop();
    BOOST_CHECK_EQUAL(deadlines.size(), 0U);
}

// Every failed answer and read is counted; a filesystem that reports no
// capacity is unsampled, never promised, and one with no device left to read
// it for is unsampled and counts nothing. What it last held is the last read
// that succeeded, whatever failed after it.
SEASTAR_TEST_CASE(space_sampler_counts_what_failed_and_samples_no_empty_pool) {
    shards store;
    auto sampler = store.sampler();
    BOOST_CHECK_EQUAL(sampler->last_read(0).capacity.value(), 0U);
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(sampler->sample_failures(), 0U);
    const auto held = sampler->last_read(0);
    BOOST_CHECK(held.capacity == store.capacity);
    BOOST_CHECK(held.available == store.available);
    store.deaf = 0;
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(sampler->sample_failures(), 1U);
    store.deaf.reset();
    store.readable = false;
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(sampler->sample_failures(), 2U);
    store.readable = true;
    store.capacity = byte_count{};
    store.available = byte_count{};
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(sampler->sample_failures(), 3U);
    BOOST_CHECK(!sampler->last(0).sampled);
    BOOST_CHECK(sampler->last_read(0).capacity == held.capacity);
    BOOST_CHECK(sampler->last_read(0).available == held.available);
    for (std::uint32_t shard = 0; shard != 3; ++shard)
        BOOST_CHECK(store.state(shard) == device_state::stale);
    BOOST_CHECK(!sampler->failure().failed());
    // A pool with no device left to read it for is unsampled and counts
    // nothing, however many passes go by.
    store.capacity = held.capacity;
    store.available = held.available;
    store.nothing = true;
    co_await sampler->sample();
    co_await sampler->sample();
    BOOST_CHECK_EQUAL(sampler->sample_failures(), 3U);
    BOOST_CHECK(!sampler->last(0).sampled);
    BOOST_CHECK(sampler->last_read(0).capacity == held.capacity);
}

// A pool is in alert while what is neither promised nor in use, or its free
// inodes, is under the part the configuration keeps.
SEASTAR_TEST_CASE(space_sampler_alerts_under_its_parts) {
    shards store;
    auto sampler = store.sampler();
    co_await sampler->sample();
    const auto first = sampler->last(0);
    BOOST_CHECK(!first.alert);
    // 3 GiB neither promised nor in use, under 5 % of 100 GiB: alert.
    store.available = byte_count{5_GiB};
    store.owes = {byte_count{2_GiB}, {}, {}};
    co_await sampler->sample();
    const auto alerted = sampler->last(0);
    BOOST_CHECK(alerted.alert);
    BOOST_CHECK(in_alert(
      byte_count{100_GiB}, byte_count{5_GiB}, byte_count{2_GiB}, 0, 0, {}));
    BOOST_CHECK(!in_alert(
      byte_count{100_GiB}, byte_count{8_GiB}, byte_count{2_GiB}, 0, 0, {}));
    // At least 2 GiB on a small filesystem, and 5 % of the inodes.
    BOOST_CHECK(
      in_alert(byte_count{10_GiB}, byte_count{2_GiB}, byte_count{1}, 0, 0, {}));
    BOOST_CHECK(
      in_alert(byte_count{100_GiB}, byte_count{50_GiB}, {}, 1000, 49, {}));
    BOOST_CHECK(
      !in_alert(byte_count{100_GiB}, byte_count{50_GiB}, {}, 1000, 50, {}));
    store.available = byte_count{50_GiB};
    store.owes = {};
    co_await sampler->sample();
    const auto cleared = sampler->last(0);
    BOOST_CHECK(!cleared.alert);
}

// One pass sends each shard one ask and one hand, at 64 shards.
SEASTAR_TEST_CASE(space_sampler_one_pass_asks_and_hands_each_shard_once) {
    constexpr std::uint32_t shards_count = 64;
    std::array<std::uint32_t, shards_count> asks{}, hands{};
    const std::array<runtime::file_path, 2> pools{
      runtime::file_path::make("/a").value(),
      runtime::file_path::make("/b").value()};
    const std::array<std::uint64_t, 2> filesystems{10, 20};
    std::array<std::uint64_t, 2> handed_filesystems{};
    std::uint32_t reads = 0;
    auto sampler
      = space_sampler::make(
          {.pools = pools,
           .filesystems = filesystems,
           .shards = shards_count,
           .space =
             [&reads](std::size_t) {
                 ++reads;
                 return seastar::make_ready_future<space_sampler::space_read>(
                   runtime::file_system_space::make(
                     byte_count{100_GiB},
                     byte_count{50_GiB},
                     byte_count{50_GiB},
                     false,
                     0,
                     0)
                     .value());
             },
           .owed =
             [&asks](std::uint32_t shard) {
                 ++asks[shard];
                 return seastar::make_ready_future<
                   runtime::result<space_sampler::owed_bytes>>(
                   space_sampler::owed_bytes{});
             },
           .hand =
             [&](std::uint32_t shard, space_sampler::pool_shares given) {
                 ++hands[shard];
                 handed_filesystems = {
                   given[0].filesystem, given[1].filesystem};
                 BOOST_CHECK_EQUAL(
                   given[0].window.value(), 1_GiB / shards_count);
                 return seastar::make_ready_future<>();
             },
           .failed = [](const runtime::first_failure&) noexcept {}},
          {})
          .value();
    co_await sampler->sample();
    co_await sampler->sample();
    for (std::uint32_t shard = 0; shard != shards_count; ++shard) {
        BOOST_CHECK_EQUAL(asks[shard], 2U);
        BOOST_CHECK_EQUAL(hands[shard], 2U);
    }
    BOOST_CHECK_EQUAL(reads, 4U);
    BOOST_CHECK_EQUAL(handed_filesystems[0], 10U);
    BOOST_CHECK_EQUAL(handed_filesystems[1], 20U);
}

// A creation past its window waits for the shares the shard answered for, and
// is told when they come, or when the table releases its waiters.
SEASTAR_TEST_CASE(space_sampler_window_waits_end_with_the_shares) {
    shards store;
    auto sampler = store.sampler();
    co_await sampler->sample();
    auto& table = *store.tables[0];
    table.await_shares();
    BOOST_REQUIRE(!table.fits_window(store.device, byte_count{1_TiB}));
    runtime::waiter<void> waiting;
    auto told = table.await_window(waiting, nullptr);
    BOOST_CHECK(!told.available());
    const auto shares = uniform_shares(table, byte_count{1_GiB});
    table.sampled(shares, clock_type::now());
    BOOST_REQUIRE(told.available());
    const auto came = co_await std::move(told);
    BOOST_CHECK(came.has_value());
    // Released: a creation that waited fails closed.
    table.await_shares();
    runtime::waiter<void> second;
    auto released = table.await_window(second, nullptr);
    BOOST_CHECK(!released.available());
    table.release_waiters();
    BOOST_REQUIRE(released.available());
    const auto ended = co_await std::move(released);
    BOOST_REQUIRE(!ended.has_value());
    BOOST_CHECK(ended.error().code() == errc::closed);
    // Once released, every wait answers closed at once: a creation that
    // waited stops, and none waits again.
    runtime::waiter<void> third;
    const auto again = co_await table.await_window(third, nullptr);
    BOOST_REQUIRE(!again.has_value());
    BOOST_CHECK(again.error().code() == errc::closed);
}
