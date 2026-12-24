#pragma once

#include "src/base/metric_schema.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace kwaque::storage {

// What a shard's storage allocates once and no budget charges: its engine,
// its device table, its storage metrics and their registration in the
// storage metric group. The reactor's headroom holds it
// (storage_shard_object_bytes()); each object's size is asserted where the
// object is defined.
inline constexpr std::size_t engine_object_bytes = 4_KiB;
inline constexpr std::size_t device_table_object_bytes = 4_KiB;
inline constexpr std::size_t storage_metrics_object_bytes = 2_KiB;
// The most registering one family of the storage group, and one series of
// it, allocates: the registration, its identity, labels and map nodes.
inline constexpr std::size_t storage_metric_family_bytes = 1_KiB;
inline constexpr std::size_t storage_metric_series_bytes = 4_KiB;

// The storage group's compile-time metric budget.
[[nodiscard]] consteval metric_group_budget storage_metric_budget() noexcept {
    for (const auto& budget : metric_group_budgets)
        if (budget.group == std::string_view{"storage"}) return budget;
    return {};
}
static_assert(storage_metric_budget().families != 0);

// The bytes the reactor's headroom holds for one shard's storage objects,
// each object charged as the allocator serves it.
[[nodiscard]] constexpr std::uint64_t storage_shard_object_bytes() noexcept {
    constexpr auto group = storage_metric_budget();
    return bytes::charge(byte_count{engine_object_bytes}).value()
           + bytes::charge(byte_count{device_table_object_bytes}).value()
           + bytes::charge(byte_count{storage_metrics_object_bytes}).value()
           + group.families * storage_metric_family_bytes
           + group.series * storage_metric_series_bytes;
}

} // namespace kwaque::storage
