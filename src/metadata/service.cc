#include "src/metadata/service.h"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <vector>

namespace kwaque::metadata {

std::optional<vnode_routes> vnode_routes::make(
  std::uint32_t ring_size, std::span<const std::vector<std::uint32_t>> held) {
    constexpr auto none = std::numeric_limits<std::uint16_t>::max();
    if (held.size() >= none) return std::nullopt;
    std::vector<std::uint16_t> shards(ring_size, none);
    std::size_t found = 0;
    for (std::size_t shard = 0; shard != held.size(); ++shard)
        for (const auto vnode : held[shard]) {
            if (vnode >= ring_size || shards[vnode] != none)
                return std::nullopt;
            shards[vnode] = static_cast<std::uint16_t>(shard);
            ++found;
        }
    if (found != ring_size) return std::nullopt;
    return vnode_routes{std::move(shards)};
}

} // namespace kwaque::metadata
