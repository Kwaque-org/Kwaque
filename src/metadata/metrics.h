#pragma once

#include "src/runtime/shard_affinity.h"

#include <seastar/core/metrics_registration.hh>
#include <seastar/util/noncopyable_function.hh>

#include <cstdint>
#include <optional>
#include <utility>

namespace kwaque::metadata {

// Of a shard's journal, its groups' snapshots and its commands since its start,
// and of what its state is now.
struct metric_values final {
    // The commit writes, with the carries and the markers that give files back;
    // the zeroing of files, footers and what begins a file are not among them.
    std::uint64_t writes{0}, records{0}, bytes{0}, write_microseconds{0};
    std::uint64_t files{0}, damaged_spans{0};
    std::uint64_t snapshots{0}, snapshot_bytes{0};
    // Of one shard; nothing on the others.
    std::uint64_t served_seconds{0};
    std::uint64_t commands{0}, commands_refused{0}, commands_exhausted{0},
      commands_timed_out{0}, command_microseconds{0};
    std::uint64_t topics{0}, ranges{0}, segments{0}, producers{0};
    std::uint64_t state_bytes{0}, state_limit_bytes{0};
    // Of all shards, on the one that counts it; nothing on the others.
    std::uint64_t state_reserved_bytes{0}, state_unreserved_bytes{0};
};

// A shard's metadata metrics, one series a family, read at each scrape. What
// the reader reads outlives it.
class shard_metrics final : public runtime::shard_affine {
public:
    using reader = seastar::noncopyable_function<metric_values() noexcept>;
    using counter = seastar::noncopyable_function<std::uint64_t() noexcept>;

    // `waiting` counts the proposals that wait, which takes a walk over them.
    shard_metrics(reader read, counter waiting) noexcept
      : read_(std::move(read))
      , waiting_(std::move(waiting)) {}
    shard_metrics(const shard_metrics&) = delete;
    shard_metrics& operator=(const shard_metrics&) = delete;
    shard_metrics(shard_metrics&&) = delete;
    shard_metrics& operator=(shard_metrics&&) = delete;
    ~shard_metrics() = default;

    void start();

private:
    reader read_;
    counter waiting_;
    std::optional<seastar::metrics::metric_groups> metrics_;
};

} // namespace kwaque::metadata
