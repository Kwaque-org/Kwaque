#include "src/metadata/objects_range.h"

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/error.h"
#include "src/codec/format_registry.h"
#include "src/codec/wire.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_table.h"
#include "src/metadata/objects_wire.h"
#include "src/metadata/state_account.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/keyspace.h"
#include "src/model/metadata_group.h"
#include "src/model/range_descriptor.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/runtime/time.h"

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
constexpr std::uint16_t range_field = 75;
constexpr codec::field_context context{
  static_cast<std::uint16_t>(codec::format_family::metadata_snapshot)};

constexpr std::size_t range_fixed_bytes = 272;
constexpr std::size_t segment_bytes = 64;
constexpr std::size_t record_fixed_bytes = 120;

template<typename Counter>
Counter counter(codec::wire_reader& in) noexcept {
    const auto value = Counter::make(in.number<std::uint64_t>());
    in.require(value.has_value(), sizeof(std::uint64_t));
    return value.value_or(Counter{});
}
model::served_time time(codec::wire_reader& in) noexcept {
    return model::served_time{in.number<std::uint64_t>()};
}
template<typename Id>
Id maybe(codec::wire_reader& in) noexcept {
    return in.maybe<Id>().value_or(Id{});
}

std::size_t record_bytes(const retention_record& of) noexcept {
    return record_fixed_bytes + detail::text_bytes(of.reason.size())
           + detail::text_bytes(of.by.size());
}

bool holds(const range_segment& active, const range& of) noexcept {
    using enum model::policy_field;
    const auto depth = model::bounds_of(retry_depth);
    return active.maximum_data != byte_count{}
           && active.maximum_data.value()
                <= model::bounds_of(model::policy_field::segment_bytes).most
           && active.maximum_lifetime != runtime::monotonic_duration{}
           && active.maximum_lifetime.nanoseconds()
                <= model::bounds_of(segment_lifetime).most
           && !active.segment.is_nil() && active.opened.value() != 0
           && active.generation.is_valid()
           && active.generation.value() + 1 == of.next_generation.value()
           && active.origin == of.end && active.retry_depth >= depth.least
           && active.retry_depth <= depth.most;
}
bool holds(const retention_record& of) noexcept {
    const bool expired = of.action == retention_action::expired;
    return of.action >= retention_action::expired
           && of.action <= retention_action::lost
           && (of.by_time || of.by_bytes) == expired && of.first.value() != 0
           && of.first <= of.last && of.since.is_valid() && of.since <= of.until
           && of.from <= of.to && of.version.is_valid() && !of.command.is_nil()
           && of.reason.size() <= reason_bytes_max
           && of.by.size() <= operator_bytes_max
           && (!expired || (of.reason.empty() && of.by.empty()));
}
// What it tells of had left the range by then.
bool holds(const retention_record& record, const range& of) noexcept {
    const bool lost = record.action == retention_action::lost;
    return record.to <= (lost ? of.end : of.begin)
           && record.version <= of.policy_version
           && (record.segments != 0 || record.action == retention_action::trimmed);
}
} // namespace
bool is_valid(const std::vector<retention_record>& records) noexcept {
    if (records.size() > retention_records_max) return false;
    for (auto at = records.begin(); at != records.end(); ++at) {
        const bool follows = at == records.begin()
                             || std::prev(at)->last < at->last;
        if (
          !holds(*at) || !follows
          || std::any_of(records.begin(), at, [&](const auto& before) {
                 return is_kept_with(before, *at);
             }))
            return false;
    }
    return true;
}
namespace {
bool holds(const range& of) noexcept {
    const bool ended = of.state == model::range_state::sealed
                       || of.state == model::range_state::deleting;
    const model::range_descriptor said{
      .range = of.id,
      .topic = of.topic,
      .interval = of.interval,
      .state = of.state,
      .routing_epoch = of.routing_epoch,
      .generation = of.generation,
      .parents = of.parents,
      .children = of.children,
      .created_at = of.created_at,
      .sealed_at = of.sealed_at.is_valid() ? std::optional{of.sealed_at}
                                           : std::nullopt,
      .sealed_end = ended
                      ? std::optional{model::range_logical_end{of.end.value()}}
                      : std::nullopt};
    return model::is_valid(said) && of.epoch.is_valid()
           && of.policy_version.is_valid() && of.next_generation.is_valid()
           && of.released_generation < of.next_generation
           && (!of.deletion_asked || of.state == model::range_state::sealing)
           // One that is sealing waits for the segment that it has.
           && (!of.active || !ended)
           && (of.active || of.state != model::range_state::sealing)
           && of.closed_segments <= range_segments_max - (of.active ? 1U : 0U)
           && (of.begin <= of.end || of.active)
           // One that goes is past its start whole, and is gone with the last
           // of its segments.
           && (of.state != model::range_state::deleting || (of.begin == of.end && of.closed_segments != 0))
           && (!of.active || holds(*of.active, of)) && is_valid(of.records)
           && std::ranges::all_of(
             of.records, [&](const auto& record) { return holds(record, of); });
}
} // namespace

bool is_kept_with(
  const retention_record& one, const retention_record& other) noexcept {
    return one.action == other.action && one.version == other.version
           && one.reason == other.reason && one.by == other.by;
}
void keep_record(range& of, retention_record&& made) {
    auto& records = of.records;
    const auto before = std::ranges::find_if(
      records, [&](const auto& one) { return is_kept_with(one, made); });
    if (before != records.end()) {
        made.by_time |= before->by_time;
        made.by_bytes |= before->by_bytes;
        made.segments += before->segments;
        made.bytes = byte_count{made.bytes.value() + before->bytes.value()};
        made.first = before->first;
        made.since = before->since;
        made.from = std::min(made.from, before->from);
        made.to = std::max(made.to, before->to);
        records.erase(before);
    } else if (records.size() == retention_records_max) {
        records.erase(records.begin());
    }
    records.push_back(std::move(made));
}

bool is_valid(const range& of) noexcept {
    const auto& rows = of.segments;
    if (!holds(of) || rows.size() != of.closed_segments) return false;
    if (rows.empty()) return of.begin >= of.end;
    if (
      rows[0].begin > of.begin || rows[0].generation <= of.released_generation
      || rows.back().end != of.end
      || rows.back().generation >= of.next_generation
      || (of.active && rows.back().generation >= of.active->generation))
        return false;
    for (std::uint32_t at = 0; at != rows.size(); ++at) {
        const auto& row = rows[at];
        if (
          !is_valid(row)
          || (at != 0
              && (row.begin != rows[at - 1].end
                  || row.generation <= rows[at - 1].generation
                  || row.ended_at <= rows[at - 1].ended_at)))
            return false;
    }
    return true;
}

byte_count encoded_bytes(const range& of) noexcept {
    return byte_count{std::accumulate(
      of.records.begin(),
      of.records.end(),
      std::uint64_t{range_fixed_bytes + (of.active ? segment_bytes : 0)},
      [](std::uint64_t sum, const retention_record& record) {
          return sum + record_bytes(record);
      })};
}
byte_count listed_bytes(const range& of) noexcept {
    if (of.closed_segments == 0) return {};
    return byte_count{
      manifest_run_bytes.value()
      + of.closed_segments * closed_segment_bytes.value()};
}
namespace {
// Of the list, which doubles as it grows.
std::uint64_t records_list_charge(std::size_t records) noexcept {
    return records == 0
             ? 0
             : bytes::charge(
                 byte_count{std::bit_ceil(records) * sizeof(retention_record)})
                 .value();
}
std::uint64_t records_charge(const range& of) noexcept {
    return std::accumulate(
      of.records.begin(),
      of.records.end(),
      records_list_charge(of.records.size()),
      [](std::uint64_t sum, const retention_record& record) {
          return sum + detail::text_charge(record.reason.size()).value()
                 + detail::text_charge(record.by.size()).value();
      });
}
} // namespace
byte_count allocated_bytes(const range& of) noexcept {
    return byte_count{
      records_charge(of)
      + manifest::charge(of.closed_segments + (of.active ? 1U : 0U)).value()};
}
range shared_copy(range& of) {
    auto shared = of.segments.shared();
    // Out of the way, so that they are not copied.
    auto own = std::exchange(of.segments, {});
    try {
        auto made = of;
        made.segments = std::move(shared);
        of.segments = std::move(own);
        return made;
    } catch (...) {
        of.segments = std::move(own);
        throw;
    }
}
byte_count copied_bytes(const range& of) noexcept {
    return byte_count{
      records_charge(of) + of.segments.unshared_bytes().value()};
}
byte_count records_charge_max() noexcept {
    return byte_count{
      records_list_charge(retention_records_max)
      + retention_records_max
          * (detail::text_charge(reason_bytes_max).value()
             + detail::text_charge(operator_bytes_max).value())};
}
byte_count one_record_more(
  const range& of,
  std::size_t reason_bytes,
  std::size_t operator_bytes) noexcept {
    return byte_count{
      records_list_charge(retention_records_max)
      - records_list_charge(of.records.size())
      + detail::text_charge(reason_bytes).value()
      + detail::text_charge(operator_bytes).value()};
}

std::uint32_t segments_planned(const model::topic_policy& of) noexcept {
    constexpr std::uint64_t week = 604'800'000'000'000;
    const auto& policy = of.values();
    const auto kept = std::min(policy.retention_time.nanoseconds(), week);
    // Lifetimes are drawn up to a twentieth shorter.
    const auto shortest = policy.segment_lifetime.nanoseconds() * 19;
    return static_cast<std::uint32_t>(std::min<std::uint64_t>(
      (kept * 20 + shortest - 1) / shortest + 2, range_segments_max));
}

planned_load segments_charge(std::uint32_t closed) noexcept {
    // What the shard that has the segment keeps of it.
    constexpr std::uint64_t placed = 480;
    return {
      .own = manifest::charge(closed).value(),
      .shared = closed
                * (bytes::charge(byte_count{placed}).value()
                   + detail::table_place_charge<model::segment_id>().value())};
}
bool takes_appends(const range& of) noexcept {
    return of.state == model::range_state::active
           || of.state == model::range_state::sealing;
}
planned_load planned_for(const range& of) noexcept {
    // The one that it has is among them, since it is to be closed.
    const auto held = of.closed_segments + (of.active ? 1U : 0U);
    return segments_charge(
      takes_appends(of) ? std::max(segments_planned(of.policy), held) : held);
}

generation_state
state_of(const range& of, model::segment_generation which) noexcept {
    if (!which.is_valid() || which >= of.next_generation)
        return generation_state::unknown;
    if (of.active && of.active->generation == which)
        return generation_state::active;
    if (of.segments.find(which)) return generation_state::closed;
    return which <= of.released_generation ? generation_state::collected
                                           : generation_state::discarded;
}
std::uint32_t fixed_segments(const range& of) noexcept {
    const auto& rows = of.segments;
    if (rows.empty() || !of.active) return rows.size();
    const auto& last = rows.back();
    const bool may_fall = last.state == closed_state::closing
                          && !last.reasons.found()
                          && last.generation.value() + 1
                               == of.active->generation.value();
    return rows.size() - (may_fall ? 1U : 0U);
}

void write(codec::wire_writer& out, const range& of) noexcept {
    out.id(of.id)
      .id(of.topic)
      .number(of.interval.prefix())
      .number(of.interval.depth())
      .number(static_cast<std::uint8_t>(of.state))
      .number(static_cast<std::uint8_t>(of.deletion_asked ? 1 : 0))
      .number(static_cast<std::uint8_t>(of.active ? 1 : 0))
      .number(of.closed_segments)
      .number(of.generation.value())
      .number(of.routing_epoch.value())
      .number(of.epoch.value())
      .number(of.policy_version.value());
    detail::write_policy(out, of.policy);
    out.id(of.parents[0])
      .id(of.parents[1])
      .id(of.children[0])
      .id(of.children[1])
      .number(of.created_at.nanoseconds())
      .number(of.sealed_at.nanoseconds())
      .number(of.begin.value())
      .number(of.end.value())
      .number(of.next_generation.value())
      .number(of.released_generation.value())
      .number(of.last_append.unix_nanoseconds())
      .number(static_cast<std::uint8_t>(of.records.size()))
      .zeros(7);
    if (of.active)
        out.id(of.active->segment)
          .number(of.active->generation.value())
          .number(of.active->origin.value())
          .number(of.active->opened.value())
          .number(of.active->maximum_data.value())
          .number(of.active->maximum_lifetime.nanoseconds())
          .number(of.active->retry_depth)
          .zeros(7);
    for (const auto& record : of.records) {
        const auto rules = (record.by_time ? 1U : 0U)
                           | (record.by_bytes ? 2U : 0U);
        out.number(static_cast<std::uint16_t>(record.action))
          .number(static_cast<std::uint16_t>(rules))
          .number(record.segments)
          .number(record.first.value())
          .number(record.last.value())
          .number(record.since.nanoseconds())
          .number(record.until.nanoseconds())
          .number(record.from.value())
          .number(record.to.value())
          .number(record.bytes.value())
          .number(record.version.value())
          .number(record.retention_time.nanoseconds())
          .number(record.retention_bytes.value())
          .number(record.retry_window.nanoseconds())
          .id(record.command)
          .zeros(8);
        detail::write_text(out, record.reason);
        detail::write_text(out, record.by);
    }
}

codec::result<range> read_range(std::span<const char> object) {
    const auto refused = codec::failure(
      codec::error{errc::malformed_data, context.family, range_field});
    if (object.size() < range_fixed_bytes) return refused;
    codec::wire_reader in{object, context, range_field};
    const auto id = in.id<model::range_id>();
    const auto topic = in.id<model::topic_id>();
    const auto prefix = in.number<std::uint64_t>();
    const auto interval = model::keyspace_interval::make(
      prefix, in.number<std::uint8_t>());
    const auto state = static_cast<model::range_state>(
      in.number<std::uint8_t>());
    const auto asked = in.number<std::uint8_t>();
    const auto active = in.number<std::uint8_t>();
    const auto closed = in.number<std::uint32_t>();
    const auto generation = counter<model::range_generation>(in);
    const auto routing = counter<model::range_routing_epoch>(in);
    const auto epoch = counter<model::range_epoch>(in);
    const auto version = counter<model::policy_version>(in);
    const auto policy = detail::read_policy(in);
    if (!in.outcome() || !interval || !policy || asked > 1 || active > 1)
        return refused;
    range made{
      .id = id,
      .topic = topic,
      .interval = *interval,
      .state = state,
      .deletion_asked = asked == 1,
      .closed_segments = closed,
      .segments = {},
      .generation = generation,
      .routing_epoch = routing,
      .epoch = epoch,
      .policy_version = version,
      .policy = *policy};
    for (auto* list : {&made.parents, &made.children})
        for (auto& each : *list)
            each = maybe<model::range_id>(in);
    made.created_at = time(in);
    made.sealed_at = time(in);
    made.begin = decltype(made.begin){in.number<std::uint64_t>()};
    made.end = decltype(made.end){in.number<std::uint64_t>()};
    made.next_generation = counter<model::segment_generation>(in);
    made.released_generation = model::segment_generation::make(
                                 in.number<std::uint64_t>())
                                 .value_or(model::segment_generation{});
    made.last_append = runtime::wall_time{in.number<std::int64_t>()};
    const std::size_t records = in.number<std::uint8_t>();
    in.zeros(7);
    if (
      !in.outcome() || records > retention_records_max
      || object.size() - in.size()
           < active * segment_bytes + records * record_fixed_bytes)
        return refused;
    if (active == 1) {
        auto& segment = made.active.emplace();
        segment.segment = in.id<model::segment_id>();
        segment.generation = counter<model::segment_generation>(in);
        segment.origin = decltype(segment.origin){in.number<std::uint64_t>()};
        segment.opened = model::log_index{in.number<std::uint64_t>()};
        segment.maximum_data = byte_count{in.number<std::uint64_t>()};
        segment.maximum_lifetime = runtime::monotonic_duration{
          in.number<std::uint64_t>()};
        segment.retry_depth = in.number<std::uint8_t>();
        in.zeros(7);
    }
    // As it would have grown.
    if (records != 0) made.records.reserve(std::bit_ceil(records));
    for (std::size_t i = 0; i != records; ++i) {
        if (object.size() - in.size() < record_fixed_bytes) return refused;
        retention_record record{};
        record.action = static_cast<retention_action>(
          in.number<std::uint16_t>());
        const auto rules = in.number<std::uint16_t>();
        in.require(rules < 4, sizeof(std::uint16_t));
        record.by_time = (rules & 1U) != 0;
        record.by_bytes = (rules & 2U) != 0;
        record.segments = in.number<std::uint32_t>();
        record.first = model::log_index{in.number<std::uint64_t>()};
        record.last = model::log_index{in.number<std::uint64_t>()};
        record.since = time(in);
        record.until = time(in);
        record.from = decltype(record.from){in.number<std::uint64_t>()};
        record.to = decltype(record.to){in.number<std::uint64_t>()};
        record.bytes = byte_count{in.number<std::uint64_t>()};
        record.version = counter<model::policy_version>(in);
        record.retention_time = runtime::monotonic_duration{
          in.number<std::uint64_t>()};
        record.retention_bytes = byte_count{in.number<std::uint64_t>()};
        record.retry_window = runtime::monotonic_duration{
          in.number<std::uint64_t>()};
        record.command = in.id<model::command_id>();
        in.zeros(8);
        const auto reason = detail::read_text(
          in, object.size(), reason_bytes_max);
        if (!reason) return refused;
        const auto by = detail::read_text(
          in, object.size(), operator_bytes_max);
        if (!by) return refused;
        record.reason = *reason;
        record.by = *by;
        made.records.push_back(std::move(record));
    }
    if (!in.outcome() || in.size() != object.size() || !holds(made))
        return refused;
    return made;
}

} // namespace kwaque::metadata
