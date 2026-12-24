#pragma once

#include "src/runtime/error.h"
#include "src/storage/local_types.h"

#include <array>
#include <cstdint>
#include <optional>

namespace kwaque::storage {

// The most WAL files a shard can hold, which is also the highest limit that
// can be configured, the fewest that can (a head and one file to rotate
// into), and the limit it has unless configured otherwise.
inline constexpr std::uint32_t maximum_retained_wal_files = 64;
inline constexpr std::uint32_t minimum_retained_wal_files = 2;
inline constexpr std::uint32_t default_retained_wal_files = 8;

// From the oldest file not yet removed to the head. A file whose removal
// failed still counts.
struct wal_retention final {
    std::uint32_t files{0};
    std::uint32_t limit{default_retained_wal_files};
    // A rotation would add a file past the limit.
    [[nodiscard]] bool full() const noexcept { return files >= most(); }
    [[nodiscard]] std::uint32_t most() const noexcept { return limit; }
    bool operator==(const wal_retention&) const noexcept = default;
};

// Oldest first, never read back from the device. A file leaves from the
// oldest end, and only once it is gone: a file whose removal failed stays as
// debt.
class retained_wal final {
public:
    [[nodiscard]] std::uint32_t files() const noexcept { return count_; }
    [[nodiscard]] bool empty() const noexcept { return count_ == 0; }
    [[nodiscard]] bool full() const noexcept { return count_ == ring_.size(); }
    [[nodiscard]] std::optional<model::wal_incarnation_id>
    oldest() const noexcept {
        if (count_ == 0) return std::nullopt;
        return ring_[first_];
    }
    [[nodiscard]] std::optional<model::wal_incarnation_id>
    newest() const noexcept {
        if (count_ == 0) return std::nullopt;
        return ring_[(first_ + count_ - 1) % ring_.size()];
    }
    [[nodiscard]] bool
    holds(const model::wal_incarnation_id& file) const noexcept {
        for (std::uint32_t i = 0; i != count_; ++i)
            if (ring_[(first_ + i) % ring_.size()] == file) return true;
        return false;
    }
    // Every file before the one `cutoff` names. That file is kept, and so is
    // the head.
    [[nodiscard]] std::uint32_t
    below(const local_wal_cursor& cutoff) const noexcept;

    // Incarnations only grow along a chain; anything else is refused, and so is
    // a full table.
    [[nodiscard]] runtime::result<void>
    extend(model::wal_incarnation_id file) noexcept;
    // The newest never leaves this way.
    void drop_oldest() noexcept;

private:
    std::array<model::wal_incarnation_id, maximum_retained_wal_files> ring_{};
    std::uint32_t first_{0}, count_{0};
};

} // namespace kwaque::storage
