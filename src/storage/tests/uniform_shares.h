#pragma once

#include "src/base/units.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_store_config.h"

#include <array>
#include <cstddef>

namespace kwaque::storage::testing {

// The same share for each of `table`'s pools, each matched to its pool by
// filesystem: what a sample that found `each` everywhere hands the shard.
[[nodiscard]] inline std::array<device_pool_share, maximum_local_devices>
uniform_shares(
  const device_table& table, byte_count each, bool inodes_short = false) {
    std::array<device_pool_share, maximum_local_devices> shares{};
    for (std::size_t pool = 0; pool != table.pools(); ++pool) {
        shares[pool].sampled = true;
        shares[pool].share = each;
        shares[pool].inodes_short = inodes_short;
        shares[pool].filesystem = table.filesystem(pool).value_or(0);
    }
    return shares;
}

} // namespace kwaque::storage::testing
