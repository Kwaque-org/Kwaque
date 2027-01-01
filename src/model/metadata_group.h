#pragma once

#include "src/base/units.h"

#include <compare>
#include <cstdint>

namespace kwaque::model {
namespace detail {
struct log_index_tag;
struct log_term_tag;
} // namespace detail

// The most vnodes a cluster's ring has.
inline constexpr std::uint32_t ring_size_max = 4096;

// A replicated metadata group: a vnode of the cluster's ring, or the catalog of
// a shard.
enum class group_kind : std::uint16_t { vnode = 1, shard_catalog = 2 };
struct group_id final {
    group_kind kind;
    // The vnode's place in the ring, or the shard.
    std::uint32_t number;
    auto operator<=>(const group_id&) const = default;
};
[[nodiscard]] constexpr bool is_valid(const group_id& group) noexcept {
    return group.kind == group_kind::vnode
             ? group.number < ring_size_max
             : group.kind == group_kind::shard_catalog;
}

// The entries of a group's log count from index 1 in terms from 1; index 0
// stands before the first.
using log_index = kwaque::detail::strong_count<detail::log_index_tag>;
using log_term = kwaque::detail::strong_count<detail::log_term_tag>;

} // namespace kwaque::model
