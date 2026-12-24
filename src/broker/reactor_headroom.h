#pragma once

#include "src/base/units.h"
#include "src/resource/resource_config.h"

#include <seastar/core/memory.hh>

#include <bit>
#include <cstdint>

namespace kwaque::broker {

// Seastar's allocator describes each page of a shard with a 32-byte
// descriptor, one past the last page included, in one array of the shard's
// own pages, which its buddy allocator serves as a power-of-two span of
// pages; the shard's total memory counts it.
inline constexpr std::uint64_t allocator_page_descriptor_bytes = 32;
[[nodiscard]] constexpr std::uint64_t
page_array_bytes(std::uint64_t total) noexcept {
    constexpr std::uint64_t page = seastar::memory::page_size;
    const auto array = (allocator_page_descriptor_bytes * (total / page + 1)
                        + page - 1)
                       / page;
    return std::bit_ceil(array) * page;
}
// What no workload class of a shard of `total` bytes may promise: 16 MiB for
// the reactor's and services' state, bounded task and waiter state and the
// storage objects a shard holds outside its budgets, and the allocator's
// page array. Memory a system allocator reports is the configured
// diagnostic figure, with no page array in it.
[[nodiscard]] constexpr byte_count reactor_headroom(byte_count total) noexcept {
    const auto fixed = resource::resource_config::default_reactor_headroom();
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    static_cast<void>(total);
    return fixed;
#else
    return byte_count{fixed.value() + page_array_bytes(total.value())};
#endif
}

} // namespace kwaque::broker
