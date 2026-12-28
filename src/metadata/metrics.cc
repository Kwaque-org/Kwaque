#include "src/metadata/metrics.h"

#include "src/base/metric_schema.h"

#include <seastar/core/metrics.hh>
#include <seastar/core/sstring.hh>

#include <cstdint>
#include <stdexcept>
#include <utility>
#include <vector>

namespace kwaque::metadata {

void journal_metrics::start() {
    assert_current();
    if (metrics_)
        throw std::logic_error("metadata metrics are already registered");
    namespace metrics = seastar::metrics;
    const std::vector<metrics::label> aggregate{metrics::shard_label};
    std::vector<metrics::metric_definition> definitions;
    definitions.reserve(9);
    const auto add = [&](metric_id id, auto value) {
        const auto& descriptor = *descriptor_for(id);
        const seastar::sstring name{descriptor.name};
        const auto help = metrics::description(
          seastar::sstring{descriptor.help});
        if (descriptor.kind == metric_value_kind::counter)
            definitions.emplace_back(
              metrics::make_counter(name, std::move(value), help)
                .aggregate(aggregate));
        else
            definitions.emplace_back(
              metrics::make_gauge(name, std::move(value), help)
                .aggregate(aggregate));
    };
    using of = journal_metric_values;
    const auto read = [this](std::uint64_t of::* value) {
        return [this, value] { return read_().*value; };
    };
    using enum metric_id;
    add(metadata_journal_writes_total, read(&of::writes));
    add(metadata_journal_records_total, read(&of::records));
    add(metadata_journal_bytes_total, read(&of::bytes));
    add(
      metadata_journal_write_microseconds_total, read(&of::write_microseconds));
    add(metadata_journal_waiting_proposals, [this] { return waiting_(); });
    add(metadata_journal_files, read(&of::files));
    add(metadata_journal_damaged_spans, read(&of::damaged_spans));
    add(metadata_snapshots_total, read(&of::snapshots));
    add(metadata_snapshot_bytes_total, read(&of::snapshot_bytes));
    metrics_.emplace();
    metrics_->add_group(
      seastar::sstring{descriptor_for(metadata_journal_writes_total)->group},
      definitions);
}

} // namespace kwaque::metadata
