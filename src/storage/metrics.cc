#include "src/storage/metrics.h"

#include "src/base/metric_schema.h"

#include <seastar/core/metrics.hh>

#include <cstddef>
#include <stdexcept>
#include <utility>
#include <vector>

namespace kwaque::storage {
storage_metrics::storage_metrics(
  std::span<const workload_budget* const> budgets,
  storage_metric_readers readers)
  : readers_(std::move(readers)) {
    if (budgets.empty() || budgets.size() > budgets_.size())
        throw std::invalid_argument("invalid storage metric budget count");
    if (readers_.devices > metric_devices)
        throw std::invalid_argument("more storage devices than labels");
    for (const auto* budget : budgets) {
        if (budget == nullptr || budget->owner() != owner())
            throw std::invalid_argument("invalid storage metric budget");
        for (std::size_t i = 0; i < count_; ++i)
            if (budgets_[i] == budget)
                throw std::invalid_argument("duplicate storage metric budget");
        budgets_[count_++] = budget;
    }
}
void storage_metrics::stop() noexcept {
    assert_current();
    metrics_.reset();
}
void storage_metrics::start() {
    assert_current();
    if (metrics_)
        throw std::logic_error("storage metrics are already registered");
    namespace metrics = seastar::metrics;
    try {
        metrics_.emplace();
        std::vector<metrics::metric_definition> definitions;
        const auto devices = readers_.devices;
        definitions.reserve(
          3 + (readers_.placement ? 19 : 0) + (readers_.tail_reads ? 1 : 0)
          + (readers_.share ? devices : 0) + (readers_.space ? 3 : 0)
          + (readers_.device_state ? devices : 0)
          + (readers_.device_reading ? 2 * devices : 0)
          + (readers_.sample_failures ? 1 : 0));
        const std::vector<metrics::label> aggregate{metrics::shard_label};
        const auto gauge = [&](metric_id id, auto read) {
            const auto& descriptor = *descriptor_for(id);
            definitions.emplace_back(
              metrics::make_gauge(
                seastar::sstring{descriptor.name},
                [this, read] { return sum(read); },
                metrics::description(seastar::sstring{descriptor.help}))
                .aggregate(aggregate));
        };
        gauge(metric_id::storage_reserved_tasks, [](const auto& budget) {
            return budget.snapshot().tasks;
        });
        gauge(metric_id::storage_reserved_bytes, [](const auto& budget) {
            return budget.snapshot().bytes;
        });
        gauge(metric_id::storage_reserved_handles, [](const auto& budget) {
            return budget.snapshot().handles;
        });
        if (readers_.placement) {
            const auto placed = [&](metric_id id, auto read) {
                const auto& descriptor = *descriptor_for(id);
                const seastar::sstring name{descriptor.name};
                const auto help = metrics::description(
                  seastar::sstring{descriptor.help});
                if (descriptor.kind == metric_value_kind::counter)
                    definitions.emplace_back(
                      metrics::make_counter(
                        name, [this, read] { return read(placed_now()); }, help)
                        .aggregate(aggregate));
                else
                    definitions.emplace_back(
                      metrics::make_gauge(
                        name, [this, read] { return read(placed_now()); }, help)
                        .aggregate(aggregate));
            };
            constexpr auto wal = static_cast<std::size_t>(
              local_append_placement::wal);
            constexpr auto segment = static_cast<std::size_t>(
              local_append_placement::segment);
            placed(
              metric_id::storage_wal_placed_portions_total,
              [](const auto& placed) { return placed.portions[wal]; });
            placed(
              metric_id::storage_segment_placed_portions_total,
              [](const auto& placed) { return placed.portions[segment]; });
            placed(
              metric_id::storage_wal_placed_bytes_total,
              [](const auto& placed) { return placed.portion_bytes[wal]; });
            placed(
              metric_id::storage_segment_placed_bytes_total,
              [](const auto& placed) { return placed.portion_bytes[segment]; });
            placed(
              metric_id::storage_held_portions_total,
              [](const auto& placed) { return placed.held_portions; });
            placed(
              metric_id::storage_held_portion_bytes_total,
              [](const auto& placed) { return placed.held_portion_bytes; });
            const auto runs = [&](metric_id id, segment_run_close why) {
                placed(id, [why](const auto& placed) {
                    return placed.runs[static_cast<std::size_t>(why)];
                });
            };
            runs(
              metric_id::storage_runs_filled_total, segment_run_close::filled);
            runs(
              metric_id::storage_runs_wanted_total, segment_run_close::wanted);
            runs(
              metric_id::storage_runs_limited_total,
              segment_run_close::limited);
            runs(
              metric_id::storage_runs_synced_total, segment_run_close::synced);
            runs(
              metric_id::storage_runs_pressed_total,
              segment_run_close::pressed);
            placed(
              metric_id::storage_segment_barriers_total,
              [](const auto& placed) { return placed.barriers; });
            placed(
              metric_id::storage_segment_syncs_total,
              [](const auto& placed) { return placed.syncs; });
            placed(
              metric_id::storage_sync_rounds_total,
              [](const auto& placed) { return placed.sync_rounds; });
            placed(
              metric_id::storage_round_syncs_total,
              [](const auto& placed) { return placed.round_syncs; });
            placed(metric_id::storage_held_bytes, [](const auto& placed) {
                return placed.held_bytes;
            });
            placed(metric_id::storage_held_runs, [](const auto& placed) {
                return placed.held_runs;
            });
            placed(metric_id::storage_unsynced_bytes, [](const auto& placed) {
                return placed.unsynced_bytes;
            });
            placed(
              metric_id::storage_unsynced_wal_files,
              [](const auto& placed) { return placed.unsynced_files; });
        }
        if (readers_.tail_reads) {
            const auto& descriptor = *descriptor_for(
              metric_id::storage_tail_device_reads_total);
            definitions.emplace_back(
              metrics::make_counter(
                seastar::sstring{descriptor.name},
                [this] {
                    assert_current();
                    return readers_.tail_reads();
                },
                metrics::description(seastar::sstring{descriptor.help}))
                .aggregate(aggregate));
        }
        // One series a configured device, each read at its scrape by its
        // index.
        const metrics::label device{seastar::sstring{metric_device_label}};
        const auto per_device = [&](metric_id id, auto read) {
            const auto& descriptor = *descriptor_for(id);
            for (std::size_t index = 0; index != devices; ++index)
                definitions.emplace_back(
                  metrics::make_gauge(
                    seastar::sstring{descriptor.name},
                    [this, read, index] {
                        assert_current();
                        return read(index);
                    },
                    metrics::description(seastar::sstring{descriptor.help}),
                    {device(
                      seastar::sstring{metric_device_label_values[index]})})
                    .aggregate(aggregate));
        };
        const auto single = [&](metric_id id, auto read) {
            const auto& descriptor = *descriptor_for(id);
            auto value = [this, read] {
                assert_current();
                return read();
            };
            auto help = metrics::description(seastar::sstring{descriptor.help});
            if (descriptor.kind == metric_value_kind::counter)
                definitions.emplace_back(
                  metrics::make_counter(
                    seastar::sstring{descriptor.name}, std::move(value), help)
                    .aggregate(aggregate));
            else
                definitions.emplace_back(
                  metrics::make_gauge(
                    seastar::sstring{descriptor.name}, std::move(value), help)
                    .aggregate(aggregate));
        };
        if (readers_.share)
            per_device(metric_id::storage_device_share_bytes, [this](auto i) {
                return readers_.share(i);
            });
        if (readers_.space) {
            single(metric_id::storage_space_shortfall_bytes, [this] {
                return readers_.space().shortfall;
            });
            single(metric_id::storage_start_remaining_entries, [this] {
                return readers_.space().start_remaining;
            });
            single(metric_id::storage_wal_renames_refused_total, [this] {
                return readers_.space().renames_refused;
            });
        }
        if (readers_.device_state)
            per_device(metric_id::storage_device_state, [this](auto i) {
                return readers_.device_state(i);
            });
        if (readers_.device_reading) {
            per_device(
              metric_id::storage_device_available_bytes,
              [this](auto i) { return readers_.device_reading(i).available; });
            per_device(
              metric_id::storage_device_capacity_bytes,
              [this](auto i) { return readers_.device_reading(i).capacity; });
        }
        if (readers_.sample_failures)
            single(metric_id::storage_space_sample_failures_total, [this] {
                return readers_.sample_failures();
            });
        metrics_->add_group(
          seastar::sstring{
            descriptor_for(metric_id::storage_reserved_tasks)->group},
          definitions);
    } catch (...) {
        metrics_.reset();
        throw;
    }
}
} // namespace kwaque::storage
