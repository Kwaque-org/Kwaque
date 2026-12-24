#pragma once

#include "src/base/build_info.h"
#include "src/base/metric_schema.h"
#include "src/base/units.h"

#include <seastar/core/metrics_api.hh>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>

namespace kwaque::admin {

inline constexpr std::uint64_t admin_reservation_bytes = 6_MiB;
inline constexpr std::size_t connections_per_shard = 4;
inline constexpr std::size_t request_line_bytes = 2_KiB;
inline constexpr std::size_t header_bytes = 8_KiB;
inline constexpr std::size_t header_count = 32;
inline constexpr std::chrono::seconds header_timeout{5};
inline constexpr std::chrono::seconds exchange_timeout{15};
// Snapshot caps count only enabled series, so they do not grow with the shard
// count.
inline constexpr std::size_t metrics_snapshot_families = 256;
inline constexpr std::size_t metrics_snapshot_series = 1024;
static_assert(metric_shard_families_cap * 4U == metrics_snapshot_families * 3U);
static_assert(metric_shard_series_cap * 4U == metrics_snapshot_series * 3U);
// What a bounded snapshot of one shard is charged (Seastar's copy_values), at
// most: a string twice its size and terminator and 64, and a deque its object,
// 128, and a 4 KiB block with its map for each block its elements begin, at
// this build's sizes of the elements copy_values copies.
[[nodiscard]] constexpr std::size_t
snapshot_string_bytes(std::size_t size) noexcept {
    return 2 * (size + 1) + 64;
}
template<typename Element>
[[nodiscard]] constexpr std::size_t
snapshot_deque_bytes(std::size_t count) noexcept {
    return sizeof(std::deque<Element>) + 128
           + (count / (4096 / sizeof(Element)) + 1) * (4096 + 128);
}
namespace snapshot_detail {
using series_metadata = seastar::metrics::impl::metric_series_metadata;
using series_function = seastar::metrics::impl::metric_function;
using series_value = seastar::metrics::impl::metric_value;
using family_metadata = seastar::metrics::impl::metric_family_metadata;
// A family's two entries in the snapshot's vectors of families.
inline constexpr std::size_t family_entries_bytes
  = 2 * (sizeof(family_metadata) + sizeof(std::deque<series_function>));
// A family's metadata strings at their longest: its type, its group and name,
// and its help.
inline constexpr std::size_t family_strings_bytes
  = snapshot_string_bytes(0) + snapshot_string_bytes(64 + 1 + 64)
    + snapshot_string_bytes(160);
} // namespace snapshot_detail

// The snapshot's own vectors: 512 bytes of metadata, and 512 bytes and the
// families' deque of values at the family cap.
inline constexpr std::size_t metrics_snapshot_registry_metadata_bytes = 512;
inline constexpr std::size_t metrics_snapshot_registry_value_bytes
  = 512
    + snapshot_deque_bytes<seastar::metrics::impl::value_vector>(
      metrics_snapshot_families);
// A family of the budgets, whose series fit one block: its two cached deques
// of series metadata and callbacks, its strings and aggregated label, and its
// entries in the snapshot's vectors; its values' deque, a block.
inline constexpr std::size_t metrics_snapshot_family_metadata_bytes = 10_KiB;
inline constexpr std::size_t metrics_snapshot_family_value_bytes = 4608;
static_assert(
  metrics_snapshot_family_metadata_bytes
  >= snapshot_deque_bytes<snapshot_detail::series_metadata>(0)
       + snapshot_deque_bytes<snapshot_detail::series_function>(0)
       + snapshot_detail::family_strings_bytes + snapshot_string_bytes(5) + 64
       + snapshot_detail::family_entries_bytes);
static_assert(
  metrics_snapshot_family_value_bytes
  >= snapshot_deque_bytes<snapshot_detail::series_value>(0));
// A series of the budgets: its cached identity, its group and name and two
// labels.
inline constexpr std::size_t metrics_snapshot_series_metadata_bytes = 1536;
// A kept I/O-queue family: a series for each queue and group in each of its
// deques.
inline constexpr std::size_t metrics_snapshot_io_queue_family_metadata_bytes
  = snapshot_deque_bytes<snapshot_detail::series_metadata>(
      metric_io_queue_family_series)
    + snapshot_deque_bytes<snapshot_detail::series_function>(
      metric_io_queue_family_series)
    + snapshot_detail::family_strings_bytes
    + snapshot_detail::family_entries_bytes;
inline constexpr std::size_t metrics_snapshot_io_queue_family_value_bytes
  = snapshot_deque_bytes<snapshot_detail::series_value>(
    metric_io_queue_family_series);
// A kept I/O-queue series: its cached identity, group and name of at most 16
// bytes (436); four labels and their keys (830); the shard's and the I/O
// group's numbers, below 1,024, and a scheduling group's name, at most 39
// bytes (292: Seastar's `main` and `atexit`, the admin's, and `kwaque_` and a
// workload class's name of at most 32); the mount point's label, twice its
// bytes and 66. Within 40 bytes.
inline constexpr std::size_t metrics_snapshot_io_queue_series_metadata_bytes
  = 1664 + 2 * metric_io_queue_mountpoint_bytes;
// The build information's one series: its cached identity, group `build` and
// name `info` (406); five labels and their keys (1,040); the shard's number
// (74); its version, revision, build mode and dirtiness, each twice its bytes
// and 66, at their bounds (build_info.h). Within 8 bytes. Its family's strings
// are a budget family's.
inline constexpr std::size_t metrics_snapshot_build_info_series_metadata_bytes
  = 1792 + 2 * build_info::maximum_label_bytes;
// The bytes a snapshot may hold: enough for every family and series the
// metric budgets let a broker shard register (metric_schema.h), the I/O
// queue's and the build information's at their bounds, so the scrape of a
// shard within its budgets is never refused for its bytes.
inline constexpr std::size_t metrics_snapshot_metadata_bytes
  = metrics_snapshot_registry_metadata_bytes
    + (metric_shard_families_cap - metric_io_queue_families)
        * metrics_snapshot_family_metadata_bytes
    + metric_io_queue_families * metrics_snapshot_io_queue_family_metadata_bytes
    + (metric_shard_series_cap - metric_io_queue_series
       - metric_build_info_series)
        * metrics_snapshot_series_metadata_bytes
    + metric_io_queue_series * metrics_snapshot_io_queue_series_metadata_bytes
    + metric_build_info_series
        * metrics_snapshot_build_info_series_metadata_bytes;
inline constexpr std::size_t metrics_snapshot_bytes
  = metrics_snapshot_registry_value_bytes
    + (metric_shard_families_cap - metric_io_queue_families)
        * metrics_snapshot_family_value_bytes
    + metric_io_queue_families * metrics_snapshot_io_queue_family_value_bytes;
// The admin's memory a shard: the snapshot's bytes, 1 MiB of connection,
// formatter and fan-out workspace, and 1 MiB of listener, registry and group
// allowance.
static_assert(
  metrics_snapshot_metadata_bytes + metrics_snapshot_bytes + 2_MiB
  <= admin_reservation_bytes);
// What one shard's part of an unaggregated text exposition takes at most, for
// everything the metric budgets let it register: a family's help and type
// lines, each with the prefixed group and name; a series' line, its name, two
// labels and value; an I/O-queue series' line, its name, four labels, the
// mount point's at its bound, and value; the build information's line, its
// name, five labels at their bounds and value. It is streamed, not retained,
// so the response cap scales with the shard count.
inline constexpr std::size_t metrics_family_response_bytes = 512;
inline constexpr std::size_t metrics_series_response_bytes = 256;
inline constexpr std::size_t metrics_io_queue_series_response_bytes
  = 160 + metric_io_queue_mountpoint_bytes;
inline constexpr std::size_t metrics_build_info_series_response_bytes
  = 96 + build_info::maximum_label_bytes;
inline constexpr std::size_t metrics_response_bytes_per_shard
  = metric_shard_families_cap * metrics_family_response_bytes
    + (metric_shard_series_cap - metric_io_queue_series
       - metric_build_info_series)
        * metrics_series_response_bytes
    + metric_io_queue_series * metrics_io_queue_series_response_bytes
    + metric_build_info_series * metrics_build_info_series_response_bytes;
// A scrape queues for each source shard's snapshot slot for at most the
// lifetime its connection is allowed.
inline constexpr std::chrono::milliseconds metrics_snapshot_wait
  = exchange_timeout;
// A scrape submits only one cross-shard collection at a time.
inline constexpr std::size_t max_scrape_shards = 1024;
inline constexpr float scheduling_shares = 100.0F;

[[nodiscard]] constexpr std::size_t
metrics_response_bytes(unsigned shard_count) noexcept {
    return metrics_response_bytes_per_shard * shard_count;
}

} // namespace kwaque::admin
