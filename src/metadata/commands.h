#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/error.h"
#include "src/metadata/objects.h"
#include "src/model/identity.h"
#include "src/runtime/time.h"

#include <cstdint>
#include <variant>

namespace kwaque::metadata {

enum class command_kind : std::uint16_t {
    vnode_bootstrap = 1,
    catalog_bootstrap = 2
};
// What a command's one sharding key is of.
enum class key_kind : std::uint16_t {
    name = 1,
    topic,
    range,
    producer,
    catalog,
    group
};

// Makes the group, before every other command of it.
struct vnode_bootstrap final {
    std::uint32_t vnode{0};
    vnode_identity identity;
    bool operator==(const vnode_bootstrap&) const = default;
};
struct catalog_bootstrap final {
    std::uint32_t shard{0};
    catalog_identity identity;
    bool operator==(const catalog_bootstrap&) const = default;
};

// An entry of a group's log. What it does depends on it and on the group's
// state alone, so it carries whatever a clock, chance or the configuration
// decided.
struct command final {
    model::command_id id;
    // Above that of the command before it in its group.
    runtime::wall_time proposed_at;
    std::variant<vnode_bootstrap, catalog_bootstrap> body;
    bool operator==(const command&) const = default;
};

inline constexpr byte_count command_header_bytes{32};
[[nodiscard]] codec::result<bytes::fragmented_buffer>
encode_command(const command&);
// One of a kind or a version this build does not know is unsupported_format.
[[nodiscard]] codec::result<command>
decode_command(const bytes::fragmented_buffer& encoded) noexcept;

// Writes `at` into a command nothing else shares, whose proposer cannot know
// it: it is decided as the command takes its place in the log.
[[nodiscard]] bool stamp_command(
  bytes::fragmented_buffer& encoded, runtime::wall_time at) noexcept;

} // namespace kwaque::metadata
