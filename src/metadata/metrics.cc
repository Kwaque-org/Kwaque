#include "src/metadata/metrics.h"

#include "src/base/metric_schema.h"

#include <seastar/core/metrics.hh>
#include <seastar/core/sstring.hh>

#include <cstdint>
#include <stdexcept>
#include <utility>
#include <vector>

namespace kwaque::metadata {

void shard_metrics::start() {
    assert_current();
    if (metrics_)
        throw std::logic_error("metadata metrics are already registered");
    namespace metrics = seastar::metrics;
    const std::vector<metrics::label> aggregate{metrics::shard_label};
    std::vector<metrics::metric_definition> definitions;
    definitions.reserve(23);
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
    using of = metric_values;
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
    add(metadata_served_seconds, read(&of::served_seconds));
    add(metadata_commands_total, read(&of::commands));
    add(metadata_commands_refused_total, read(&of::commands_refused));
    add(metadata_commands_exhausted_total, read(&of::commands_exhausted));
    add(metadata_command_microseconds_total, read(&of::command_microseconds));
    add(metadata_topics, read(&of::topics));
    add(metadata_ranges, read(&of::ranges));
    add(metadata_segments, read(&of::segments));
    add(metadata_producers, read(&of::producers));
    add(metadata_state_bytes, read(&of::state_bytes));
    add(metadata_state_limit_bytes, read(&of::state_limit_bytes));
    add(metadata_state_reserved_bytes, read(&of::state_reserved_bytes));
    add(metadata_state_unreserved_bytes, read(&of::state_unreserved_bytes));
    add(metadata_commands_timed_out_total, read(&of::commands_timed_out));
    metrics_.emplace();
    metrics_->add_group(
      seastar::sstring{descriptor_for(metadata_journal_writes_total)->group},
      definitions);
}

} // namespace kwaque::metadata
