#pragma once

#include <compare>
#include <cstdint>

namespace kwaque::model {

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

} // namespace kwaque::model
