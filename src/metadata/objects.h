#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/error.h"
#include "src/model/identity.h"
#include "src/runtime/time.h"

#include <compare>
#include <cstdint>
#include <optional>
#include <variant>

namespace kwaque::metadata {

// The most vnodes a cluster's ring has.
inline constexpr std::uint32_t ring_size_max = 4096;

// A replicated group: a vnode of the cluster's ring, or a shard's catalog.
enum class group_kind : std::uint16_t { vnode = 1, catalog = 2 };
struct group_key final {
    group_kind kind;
    // The vnode's place in the ring, or the shard.
    std::uint32_t number;
    auto operator<=>(const group_key&) const = default;
};

// What a group's first command makes it, and nothing changes after.
struct vnode_identity final {
    model::cluster_id cluster;
    std::uint32_t ring_size{0};
    // Vnode 0's alone.
    std::optional<model::tenant_id> default_tenant;
    bool operator==(const vnode_identity&) const = default;
};
struct catalog_identity final {
    model::cluster_id cluster;
    model::broker_id broker;
    std::uint32_t shard_count{0};
    bool operator==(const catalog_identity&) const = default;
};
using group_identity = std::variant<vnode_identity, catalog_identity>;
// Whether the group can be what `identity` says.
[[nodiscard]] bool
is_valid(const group_key&, const group_identity& identity) noexcept;

// A group's own state, beside the objects it holds.
struct group_state final {
    group_identity identity;
    // Of the group's newest command.
    runtime::wall_time last_proposed_at;
    bool operator==(const group_state&) const = default;
};

// Its encoding in a snapshot.
inline constexpr byte_count group_state_bytes{64};
[[nodiscard]] codec::result<bytes::fragmented_buffer>
encode_group_state(const group_key&, const group_state&);
[[nodiscard]] codec::result<group_state> decode_group_state(
  const group_key&, const bytes::fragmented_buffer& encoded) noexcept;

} // namespace kwaque::metadata
