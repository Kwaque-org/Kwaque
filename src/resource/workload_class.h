#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

namespace kwaque::resource {

// Calls between shards that a call of the metadata class waits for, each kind
// in a service group of its own: no call may wait for one of its own group. In
// the order in which one's handler may wait for the next.
enum class service_lane : std::uint8_t {
    // What a client asks for that adds to the metadata.
    metadata_growth,
    // A command that the broker takes by itself and that adds to the metadata,
    // and any other.
    metadata_step_growth,
    metadata_step,
    // What a request needs done on other shards.
    metadata_install,
};
inline constexpr std::size_t service_lane_count = 4;
// Of each, for all of a shard's peers: as many for what clients ask as their
// other requests have, and more for the broker's own, since hundreds of ranges
// of one shard may have something to say at once.
[[nodiscard]] constexpr unsigned
service_lane_requests(service_lane of) noexcept {
    return of == service_lane::metadata_growth ? 512 : 5'000;
}

enum class workload_class : std::uint8_t {
    foreground_protocol,
    consensus_critical,
    replication,
    metadata,
    repair,
    compaction,
    offload,
    maintenance,
};

inline constexpr std::size_t workload_class_count = 8;
inline constexpr std::array<workload_class, workload_class_count>
  all_workload_classes{
    workload_class::foreground_protocol,
    workload_class::consensus_critical,
    workload_class::replication,
    workload_class::metadata,
    workload_class::repair,
    workload_class::compaction,
    workload_class::offload,
    workload_class::maintenance,
};

struct workload_descriptor final {
    workload_class classification;
    std::string_view metric_name;
    std::uint32_t scheduling_shares;
    unsigned max_nonlocal_requests;
    std::uint32_t memory_weight;

    bool operator==(const workload_descriptor&) const = default;
};

[[nodiscard]] constexpr std::size_t
workload_index(workload_class classification) noexcept {
    return static_cast<std::size_t>(classification);
}

[[nodiscard]] std::string_view
to_string(workload_class classification) noexcept;
[[nodiscard]] const workload_descriptor&
descriptor_for(workload_class classification);
[[nodiscard]] std::span<const workload_descriptor>
workload_descriptors() noexcept;

} // namespace kwaque::resource
