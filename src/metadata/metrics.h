#pragma once

#include "src/runtime/shard_affinity.h"

#include <seastar/core/metrics_registration.hh>
#include <seastar/util/noncopyable_function.hh>

#include <cstdint>
#include <optional>
#include <utility>

namespace kwaque::metadata {

// Of a shard's journal and its groups' snapshots since its start.
struct journal_metric_values final {
    // The commit writes, with the carries and the markers that give files back;
    // the zeroing of files, footers and what begins a file are not among them.
    std::uint64_t writes{0}, records{0}, bytes{0}, write_microseconds{0};
    std::uint64_t files{0}, damaged_spans{0};
    std::uint64_t snapshots{0}, snapshot_bytes{0};
};

// A shard's metadata metrics, one series a family, read at each scrape. What
// the reader reads outlives it.
class journal_metrics final : public runtime::shard_affine {
public:
    using reader
      = seastar::noncopyable_function<journal_metric_values() noexcept>;
    using counter = seastar::noncopyable_function<std::uint64_t() noexcept>;

    // `waiting` counts the proposals that wait, which takes a walk over them.
    journal_metrics(reader read, counter waiting) noexcept
      : read_(std::move(read))
      , waiting_(std::move(waiting)) {}
    journal_metrics(const journal_metrics&) = delete;
    journal_metrics& operator=(const journal_metrics&) = delete;
    journal_metrics(journal_metrics&&) = delete;
    journal_metrics& operator=(journal_metrics&&) = delete;
    ~journal_metrics() = default;

    void start();

private:
    reader read_;
    counter waiting_;
    std::optional<seastar::metrics::metric_groups> metrics_;
};

} // namespace kwaque::metadata
