#ifndef KWAQUE_SRC_STORAGE_METRICS_H_
#define KWAQUE_SRC_STORAGE_METRICS_H_

#include "src/base/metric_schema.h"
#include "src/runtime/shard_affinity.h"
#include "src/storage/placement_statistics.h"
#include "src/storage/shard_objects.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/metrics_registration.hh>
#include <seastar/util/noncopyable_function.hh>

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>

namespace kwaque::storage {
inline constexpr std::size_t metric_devices = metric_device_label_values.size();
// What the shard's storage keeps of its space beside its devices' shares,
// read at each scrape: what its WAL is owed, what its start has yet to finish,
// and the WAL's renames, and files and directories to make, refused for space
// with nothing changed, each retried.
struct space_metric_values final {
    std::uint64_t shortfall{0};
    std::uint64_t start_remaining{0};
    std::uint64_t renames_refused{0};
};
// One device's filesystem as its last reading found it.
struct device_reading final {
    std::uint64_t available{0};
    std::uint64_t capacity{0};
};
// What the shard's append owner placed, held and synced, read at each
// scrape.
using placement_reader
  = seastar::noncopyable_function<local_append_statistics() noexcept>;
// What the shard's segment table counts of every segment it made runs for:
// see segment_table::tail_device_reads(). Read at each scrape.
using tail_reads_reader
  = seastar::noncopyable_function<std::uint64_t() noexcept>;
using space_reader
  = seastar::noncopyable_function<space_metric_values() noexcept>;
// One configured device's value, by its index in the configured list: the
// shard's share there, the device's state across the broker
// (metric_device_state) or its filesystem's last reading.
using share_reader
  = seastar::noncopyable_function<std::uint64_t(std::size_t) noexcept>;
using device_state_reader
  = seastar::noncopyable_function<std::int64_t(std::size_t) noexcept>;
using device_reading_reader
  = seastar::noncopyable_function<device_reading(std::size_t) noexcept>;
// The samples the space sampler could not take.
using sample_failures_reader
  = seastar::noncopyable_function<std::uint64_t() noexcept>;

// The readers a registration reads, each registering its families only when
// given: the space families on every shard, and the devices' on the one shard
// that keeps the broker-wide view, since the shard label is summed. A device
// family has a series for each of the `devices` configured devices, each read
// at its scrape by its index.
struct storage_metric_readers final {
    std::size_t devices{0};
    placement_reader placement;
    tail_reads_reader tail_reads;
    share_reader share;
    space_reader space;
    device_state_reader device_state;
    device_reading_reader device_reading;
    sample_failures_reader sample_failures;
};

// One registration per shard: no path, object identity or unbounded device
// labels; a device is its index in the configured list. The budgets outlive
// this object; its destructor unregisters all callbacks before destroying
// captures.
class storage_metrics final : public runtime::shard_affine {
public:
    static constexpr std::size_t maximum_budgets = 8;

    // Throws invalid_argument for no budget, more than maximum_budgets, one
    // given twice or of another shard, and more devices than a label has.
    explicit storage_metrics(
      std::span<const workload_budget* const> budgets,
      storage_metric_readers readers);
    storage_metrics(const storage_metrics&) = delete;
    storage_metrics& operator=(const storage_metrics&) = delete;
    ~storage_metrics() { stop(); }
    void start();
    void stop() noexcept;
    [[nodiscard]] bool registered() const noexcept {
        assert_current();
        return metrics_.has_value();
    }

private:
    template<typename Read>
    std::uint64_t sum(Read read) const {
        assert_current();
        std::uint64_t value = 0;
        for (std::size_t i = 0; i < count_; ++i)
            value += read(*budgets_[i]);
        return value;
    }
    [[nodiscard]] local_append_statistics placed_now() const {
        assert_current();
        return readers_.placement();
    }
    std::array<const workload_budget*, maximum_budgets> budgets_{};
    std::size_t count_{0};
    storage_metric_readers readers_;
    std::optional<seastar::metrics::metric_groups> metrics_;
};
static_assert(sizeof(storage_metrics) <= storage_metrics_object_bytes);
} // namespace kwaque::storage
#endif // KWAQUE_SRC_STORAGE_METRICS_H_
