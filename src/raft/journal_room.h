#pragma once

#include "src/base/units.h"

#include <cstdint>

namespace kwaque::raft {

// Where the batches accepted and not yet written will lie at worst, each as if
// alone in its write, one after another. A block stays free for the seal of
// every file they leave.
//
// The writer keeps to it because it puts whole batches in a write, pads once
// where this pads each, and leaves a file only when the next batch does not fit
// it: left for a whole cohort, the room its first batches were counted in would
// be lost.
class journal_room final {
public:
    // Of files still to be begun: where the first batch of one starts at the
    // latest, and its records and seal end at the earliest.
    struct next_file final {
        std::uint64_t begun, end;
    };
    // `unit` is the files' alignment. The records and the seal of the file that
    // `position` is in end at `end`.
    constexpr journal_room(
      std::uint64_t unit,
      std::uint64_t position,
      std::uint64_t end,
      next_file next) noexcept
      : unit_(unit)
      , end_(end)
      , position_(position)
      , next_(next) {}

    [[nodiscard]] constexpr std::uint64_t
    padded(std::uint64_t bytes) const noexcept {
        return (bytes + unit_ - 1) / unit_ * unit_;
    }
    // What a write from the present position may take.
    [[nodiscard]] constexpr std::uint64_t left() const noexcept {
        return position_ + unit_ < end_ ? end_ - unit_ - position_ : 0;
    }
    [[nodiscard]] constexpr bool fits(std::uint64_t bytes) const noexcept {
        return padded(bytes) <= left();
    }
    constexpr void place(std::uint64_t bytes) noexcept {
        if (!fits(bytes)) {
            ++files_;
            position_ = next_.begun;
            end_ = next_.end;
        }
        position_ += padded(bytes);
    }
    // The files begun for the batches placed.
    [[nodiscard]] constexpr std::uint32_t files() const noexcept {
        return files_;
    }
    [[nodiscard]] constexpr std::uint64_t position() const noexcept {
        return position_;
    }

private:
    std::uint64_t unit_, end_, position_;
    next_file next_;
    std::uint32_t files_{0};
};

} // namespace kwaque::raft
