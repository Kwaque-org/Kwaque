#pragma once

#include <seastar/core/shard_id.hh>

namespace kwaque::runtime {

namespace detail {

// How far Kwaque's shard identity is from Seastar's on this thread. Only the
// deterministic simulation writes it.
inline constinit thread_local seastar::shard_id virtual_shard_offset = 0;

} // namespace detail

// The shard Kwaque code runs on: Seastar's, or the virtual shard the
// simulation is running.
[[nodiscard]] inline seastar::shard_id current_shard() noexcept {
    return seastar::this_shard_id() + detail::virtual_shard_offset;
}

} // namespace kwaque::runtime
