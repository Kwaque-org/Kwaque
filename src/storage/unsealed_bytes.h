#pragma once

#include "src/base/units.h"

#include <cstdint>
#include <iterator>

namespace kwaque::storage {

// The bytes a crash restart's recovered seals walk are those of every
// segment left unsealed: each is read from its data start to its recovered
// boundary. A shard keeps them near a target by telling the largest of its
// segments that take appends to roll once they pass it, never one smaller
// than this: the size the catalog and the manifest arithmetic count a
// segment at, so that no restart roll makes a segment smaller.
inline constexpr byte_count minimum_restart_roll_bytes{128_MiB};
// The target of one shard that is given none: the default of a whole broker
// as one shard. A broker divides its own among its shards.
inline constexpr byte_count default_unsealed_target{10_GiB};

// One segment's part of its shard's unsealed bytes: what its file holds past
// its data start, whether the shard counts it, and whether it is among the
// untold, those of segments that take appends and were not told to roll for
// them.
struct unsealed_share final {
    std::uint64_t bytes{0};
    bool counted{false}, untold{false};
};

// A shard's unsealed bytes, the untold part of them, and its target. Each
// segment's share is told what its writer wrote and whether it counts; the
// shard asks which share to tell when the untold bytes pass the target.
// Nothing here allocates, suspends or throws.
class unsealed_bytes final {
public:
    unsealed_bytes(byte_count target, byte_count floor) noexcept
      : target_(target.value())
      , floor_(floor.value()) {}

    [[nodiscard]] std::uint64_t total() const noexcept { return total_; }
    [[nodiscard]] std::uint64_t untold() const noexcept { return untold_; }
    [[nodiscard]] std::uint64_t target() const noexcept { return target_; }
    [[nodiscard]] std::uint64_t floor() const noexcept { return floor_; }
    // The untold bytes passed the target: a share should be told.
    [[nodiscard]] bool over() const noexcept { return untold_ > target_; }

    // `share`'s writer wrote `bytes` more past where its file's bytes
    // ended. True when whoever keeps the shares should tell the largest that
    // may be told: the untold bytes passed the target with these, or are
    // past it and `share` reached the floor with these. Past the target
    // with no share that may be told, nothing is asked again until one may.
    bool wrote(unsealed_share& share, std::uint64_t bytes) noexcept {
        const bool was = over();
        const bool below = share.bytes < floor_;
        share.bytes += bytes;
        if (share.counted) total_ += bytes;
        if (!share.untold) return false;
        untold_ += bytes;
        return over() && (!was || (below && share.bytes >= floor_));
    }
    // What `share` counts in from now on. A share that stops being counted
    // leaves both sums; its bytes stay its own. True when that took the
    // untold bytes past the target.
    bool count(unsealed_share& share, bool counted, bool untold) noexcept {
        const bool was = over();
        untold = counted && untold;
        if (share.counted != counted) {
            if (counted)
                total_ += share.bytes;
            else
                total_ -= share.bytes;
            share.counted = counted;
        }
        if (share.untold != untold) {
            if (untold)
                untold_ += share.bytes;
            else
                untold_ -= share.bytes;
            share.untold = untold;
        }
        return !was && over();
    }
    // Whether `share` may be told to roll for the walk: untold, and holding
    // at least the floor.
    [[nodiscard]] bool tellable(const unsealed_share& share) const noexcept {
        return share.untold && share.bytes >= floor_;
    }
    // Of the shares `of` gives for each element of `range`, the largest
    // tellable one's element, the first of them in the range's order among
    // equals; none when no share is tellable. One pass, nothing allocated.
    template<typename Range, typename Of>
    [[nodiscard]] auto largest(Range& range, Of of) const noexcept
      -> decltype(&*std::begin(range)) {
        decltype(&*std::begin(range)) chosen = nullptr;
        std::uint64_t most = 0;
        for (auto& element : range) {
            const unsealed_share* share = of(element);
            if (!share || !tellable(*share)) continue;
            if (!chosen || share->bytes > most) {
                chosen = &element;
                most = share->bytes;
            }
        }
        return chosen;
    }

private:
    std::uint64_t target_, floor_;
    std::uint64_t total_{0}, untold_{0};
};

} // namespace kwaque::storage
