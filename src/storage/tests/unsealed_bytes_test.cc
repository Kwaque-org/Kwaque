#include "src/base/units.h"
#include "src/storage/unsealed_bytes.h"

#include <seastar/core/memory.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/alloc_failure_injector.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <cstdint>
#include <deque>
#include <vector>

// A shard's unsealed bytes at the scales a shard runs at, with the policy
// alone: each segment a share, each group a write, each tell a roll whose
// seal takes a while, the told segment taking no more appends and its
// successor taking them. What a segment table does with the same calls is
// checked through the table by its own contract.
namespace {
using namespace kwaque;
using namespace kwaque::storage;

constexpr std::uint64_t mib = 1_MiB;

// A segment of the shard: its share, whether it was told, and the shard's
// appended bytes when it was.
struct segment final {
    unsealed_share share;
    bool told{false};
    std::uint64_t told_at{0};
    std::uint64_t told_bytes{0};
};

// One shard: writable segments in a ring, each taking appends while untold;
// a told one is followed by a fresh successor in its place, and is sealed,
// leaving the sums, once the shard has appended `seal_bytes` more.
class shard final {
public:
    shard(
      std::size_t writable,
      std::uint64_t target,
      std::uint64_t floor,
      std::uint64_t seal_bytes)
      : bytes_(byte_count{target}, byte_count{floor})
      , seal_bytes_(seal_bytes) {
        for (std::size_t i = 0; i != writable; ++i)
            add();
    }

    // A group of `bytes` to the writable segment at `at`.
    void append(std::size_t at, std::uint64_t bytes) {
        auto& to = *live_[at];
        appended_ += bytes;
        if (bytes_.wrote(to.share, bytes)) tell();
        seal_due();
    }
    // A segment already holding `bytes`, counted as `untold` says: an idle
    // writable one, or one a restart found unsealed.
    segment& holding(std::uint64_t bytes, bool untold) {
        auto& made = all_.emplace_back();
        made.share.bytes = bytes;
        if (bytes_.count(made.share, true, untold)) tell();
        return made;
    }

    [[nodiscard]] const unsealed_bytes& bytes() const noexcept {
        return bytes_;
    }
    [[nodiscard]] std::size_t writable() const noexcept { return live_.size(); }
    [[nodiscard]] std::uint64_t appended() const noexcept { return appended_; }
    [[nodiscard]] const std::vector<std::uint64_t>& told() const noexcept {
        return told_;
    }
    // The bytes the shard appended since the oldest seal still running was
    // asked for.
    [[nodiscard]] std::uint64_t appended_while_sealing() const noexcept {
        return sealing_.empty() ? 0 : appended_ - sealing_.front()->told_at;
    }
    [[nodiscard]] std::uint32_t told_twice() const noexcept { return twice_; }
    [[nodiscard]] const segment& live(std::size_t at) const noexcept {
        return *live_[at];
    }
    // Whether a segment may be told: untold and at least the floor.
    [[nodiscard]] bool tellable() {
        return bytes_.largest(all_, [](const segment& one) {
            return &one.share;
        }) != nullptr;
    }

private:
    segment& fresh() {
        auto& made = all_.emplace_back();
        if (bytes_.count(made.share, true, true)) tell();
        return made;
    }
    void add() { live_.push_back(&fresh()); }
    // The table's turn: the largest that may be told, one pass each, until
    // the untold bytes are at the target or none may be.
    void tell() {
        while (bytes_.over()) {
            auto* chosen = bytes_.largest(
              all_, [](const segment& one) -> const unsealed_share* {
                  return &one.share;
              });
            if (!chosen) return;
            if (chosen->told) ++twice_;
            chosen->told = true;
            chosen->told_at = appended_;
            chosen->told_bytes = chosen->share.bytes;
            told_.push_back(chosen->share.bytes);
            static_cast<void>(bytes_.count(chosen->share, true, false));
            sealing_.push_back(chosen);
            // Its successor takes its appends from now on.
            const auto at = std::find(live_.begin(), live_.end(), chosen);
            if (at != live_.end()) {
                auto& next = all_.emplace_back();
                static_cast<void>(bytes_.count(next.share, true, true));
                *at = &next;
            }
        }
    }
    void seal_due() {
        while (!sealing_.empty()
               && appended_ - sealing_.front()->told_at >= seal_bytes_) {
            static_cast<void>(
              bytes_.count(sealing_.front()->share, false, false));
            sealing_.pop_front();
        }
    }

    unsealed_bytes bytes_;
    std::uint64_t seal_bytes_;
    std::deque<segment> all_;
    std::vector<segment*> live_;
    std::deque<segment*> sealing_;
    std::vector<std::uint64_t> told_;
    std::uint64_t appended_{0};
    std::uint32_t twice_{0};
};
} // namespace

// 64 segments taking appends evenly against a 4 GiB target: the untold
// bytes pass the target by no more than one group while a segment that may
// be told holds the floor, and by no more than the writable segments at the
// floor otherwise (64 of 128 MiB is 8 GiB: until segments reach it, none
// may be told); and all of them pass the larger of the two by no more than
// one group and what the shard appended while the seals it asked for ran.
// Each segment is told once, none below the floor.
SEASTAR_THREAD_TEST_CASE(unsealed_bytes_track_the_target) {
    constexpr std::uint64_t group = mib;
    constexpr std::uint64_t target = 4_GiB;
    const auto floor = minimum_restart_roll_bytes.value();
    const auto most = std::max(target, 64 * floor) + group;
    shard one{64, target, floor, 256 * mib};
    for (std::uint64_t i = 0; i != 64 * 1024; ++i) {
        one.append(i % one.writable(), group);
        BOOST_REQUIRE(
          one.bytes().untold() <= target + group || !one.tellable());
        BOOST_REQUIRE_LE(one.bytes().untold(), most);
        BOOST_REQUIRE_LE(
          one.bytes().total(), most + one.appended_while_sealing());
    }
    BOOST_REQUIRE(!one.told().empty());
    BOOST_CHECK_EQUAL(one.told_twice(), 0U);
    for (const auto told : one.told())
        BOOST_REQUIRE_GE(told, minimum_restart_roll_bytes.value());
}

// 1,024 segments taking appends evenly against a 160 MiB target, a shard's
// share at 64 shards: no segment is told below 128 MiB, and the shard rolls
// for its target at most once for each 128 MiB it appends. With no floor
// the largest would be told at about twice the target over the writable
// segments, a third of a MiB.
SEASTAR_THREAD_TEST_CASE(unsealed_bytes_never_roll_below_the_floor) {
    constexpr std::uint64_t group = mib;
    constexpr std::uint64_t target = 160 * mib;
    const auto floor = minimum_restart_roll_bytes.value();
    shard one{1024, target, floor, 128 * mib};
    for (std::uint64_t i = 0; i != 512 * 1024; ++i) {
        one.append(i % one.writable(), group);
        if (!one.told().empty()) BOOST_REQUIRE_GE(one.told().back(), floor);
    }
    BOOST_REQUIRE(!one.told().empty());
    BOOST_CHECK_LE(one.told().size(), one.appended() / floor + 1);
    BOOST_CHECK_EQUAL(one.told_twice(), 0U);
}

// 64 idle segments above the floor, largest first, and one small one
// taking appends: each time the untold bytes pass the target the largest
// idle one is told, so they are told largest first, and never the small
// one, where telling only the segment that writes would tell the small one
// alone.
SEASTAR_THREAD_TEST_CASE(unsealed_bytes_tell_idle_segments_largest_first) {
    constexpr std::uint64_t target = 4_GiB;
    shard one{1, target, minimum_restart_roll_bytes.value(), 1_GiB};
    for (std::uint64_t i = 0; i != 64; ++i)
        one.holding((192 - i) * mib, true);
    const auto first = one.told();
    BOOST_REQUIRE(!first.empty());
    BOOST_CHECK(std::is_sorted(first.rbegin(), first.rend()));
    BOOST_CHECK_EQUAL(first.front(), 192 * mib);
    BOOST_CHECK_LE(one.bytes().untold(), target);
    // 112.5 MiB, below the floor: past what the idle ones left under the
    // target (106 MiB, from the same sizes restated by hand).
    for (std::uint64_t i = 0; i != 1800; ++i)
        one.append(0, 64_KiB);
    const auto all = one.told();
    BOOST_REQUIRE_GT(all.size(), first.size());
    BOOST_CHECK(std::is_sorted(all.rbegin(), all.rend()));
    for (const auto told : all)
        BOOST_REQUIRE_GE(told, minimum_restart_roll_bytes.value());
    BOOST_CHECK(!one.live(0).told);
    BOOST_CHECK_EQUAL(one.told_twice(), 0U);
}

// A restart whose recovered segments hold the whole target tells no
// segment that takes appends until those alone pass the target: what was
// recovered counts as told.
SEASTAR_THREAD_TEST_CASE(unsealed_bytes_count_recovered_as_told) {
    constexpr std::uint64_t target = 1_GiB;
    shard one{4, target, minimum_restart_roll_bytes.value(), 64 * mib};
    for (int i = 0; i != 8; ++i)
        one.holding(256 * mib, false);
    BOOST_REQUIRE_EQUAL(one.bytes().total(), 2_GiB);
    BOOST_REQUIRE_EQUAL(one.bytes().untold(), 0U);
    std::uint64_t i = 0;
    while (one.told().empty()) {
        BOOST_REQUIRE_LE(one.bytes().untold(), target + mib);
        one.append(i++ % one.writable(), mib);
    }
    BOOST_CHECK_GT(one.appended(), target);
}

// What a segment's writer tells allocates nothing, with every allocation
// set to fail where the build can make it fail.
SEASTAR_THREAD_TEST_CASE(unsealed_bytes_written_allocates_nothing) {
    unsealed_bytes bytes{byte_count{64 * mib}, byte_count{mib}};
    std::vector<unsealed_share> shares(16);
    for (auto& share : shares)
        static_cast<void>(bytes.count(share, true, true));
    const auto before = seastar::memory::stats().mallocs();
#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
    seastar::memory::local_failure_injector().fail_after(0);
#endif
    std::uint64_t asked = 0;
    for (std::uint32_t i = 0; i != 1'000'000; ++i)
        if (bytes.wrote(shares[i % shares.size()], 4_KiB)) ++asked;
#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
    seastar::memory::local_failure_injector().cancel();
#endif
    BOOST_CHECK_EQUAL(seastar::memory::stats().mallocs(), before);
    BOOST_CHECK_GT(asked, 0U);
}
