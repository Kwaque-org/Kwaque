// A scrape of the broker-wide device families on shard 0, at eight devices
// told by many shards: the state, the available and capacity bytes of each
// device and the sampler's failures, read as the metrics endpoint reads them,
// one series after another.
#include "src/base/units.h"
#include "src/broker/device_states.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/time.h"
#include "src/storage/space_sampler.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/testing/perf_tests.hh>

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using broker::broker_device_view;

constexpr std::size_t devices = 8;

// Shard 0's view of eight devices on one filesystem, each shard's answer told
// and judged once, read by a sampler that sampled once.
template<unsigned Shards>
struct told_by_shards {
    told_by_shards() {
        for (std::size_t i = 0; i != devices; ++i)
            stored.push_back(
              {.configured = static_cast<std::uint32_t>(i),
               .root
               = runtime::file_path::make("/d" + std::to_string(i)).value(),
               .filesystem = 10});
        const std::array<std::uint64_t, 1> pools{10};
        view = std::make_unique<broker_device_view>(
          Shards,
          stored,
          std::span<const broker_device_view::unread>{},
          pools,
          broker::device_event_sink{},
          runtime::monotonic_duration{});
        const std::array paths{runtime::file_path::make("/d0").value()};
        sampler
          = storage::space_sampler::make(
              {.pools = paths,
               .filesystems = pools,
               .shards = Shards,
               .space =
                 [](std::size_t) {
                     return seastar::make_ready_future<
                       storage::space_sampler::space_read>(
                       runtime::file_system_space::make(
                         byte_count{100_GiB},
                         byte_count{50_GiB},
                         byte_count{50_GiB},
                         false,
                         0,
                         0)
                         .value());
                 },
               .owed =
                 [](std::uint32_t) {
                     return seastar::make_ready_future<
                       runtime::result<storage::space_sampler::owed_bytes>>(
                       storage::space_sampler::owed_bytes{});
                 },
               .hand =
                 [](std::uint32_t, storage::space_sampler::pool_shares) {
                     return seastar::make_ready_future<>();
                 },
               .failed = [](const runtime::first_failure&) noexcept {}},
              {})
              .value();
        sampler->sample().get();
        view->sampled_by(sampler.get());
        broker::told_devices told;
        told.flags[3] = broker::told_bit(broker::told_flag::low);
        for (unsigned shard = 0; shard != Shards; ++shard)
            view->shard_told(shard, told);
        view->judge(runtime::monotonic_time{1});
    }
    ~told_by_shards() { view->sampled_by(nullptr); }

    // One scrape of the 25 device series, each read by its own call.
    std::uint64_t scrape() const {
        std::uint64_t sum = 0;
        for (std::size_t i = 0; i != devices; ++i)
            sum += static_cast<std::uint64_t>(view->state(i));
        for (std::size_t i = 0; i != devices; ++i)
            sum += view->reading(i).available;
        for (std::size_t i = 0; i != devices; ++i)
            sum += view->reading(i).capacity;
        return sum + view->sample_failures();
    }

    std::vector<broker_device_view::device> stored;
    std::unique_ptr<broker_device_view> view;
    std::unique_ptr<storage::space_sampler> sampler;
};

using shards_64 = told_by_shards<64>;
using shards_256 = told_by_shards<256>;

} // namespace

PERF_TEST_F(shards_64, scrape_eight_devices) {
    perf_tests::do_not_optimize(scrape());
}

PERF_TEST_F(shards_256, scrape_eight_devices) {
    perf_tests::do_not_optimize(scrape());
}
