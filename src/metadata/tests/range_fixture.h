#pragma once

#include "src/base/units.h"
#include "src/codec/digest.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/position.h"
#include "src/runtime/time.h"

#include <algorithm>
#include <cstdint>

namespace kwaque::metadata::testing {

// The commands that whoever writes to a range would propose, by how the range
// stands.

inline model::segment_generation generation(std::uint64_t value) {
    return model::segment_generation::make(value).value();
}
inline model::range_logical_end offset(std::uint64_t value) {
    return model::range_logical_end{value};
}
inline segment_limits limits() {
    return {
      .maximum_data = byte_count{1'000'000},
      .maximum_lifetime = runtime::monotonic_duration{60'000'000'000},
      .retry_depth = 8};
}
// Of a segment with a record at each of its offsets.
inline segment_facts facts_of(std::uint64_t begin, std::uint64_t end) {
    if (begin == end) return {};
    codec::content_digest content{};
    content[0] = static_cast<unsigned char>(begin);
    content[1] = static_cast<unsigned char>(end);
    return {
      .records = end - begin,
      .data = byte_count{10 * (end - begin)},
      .content = codec::segment_content_digest{content},
      .first_append = runtime::wall_time{static_cast<std::int64_t>(begin + 1)},
      .max_append = runtime::wall_time{static_cast<std::int64_t>(end + 1)},
      .max_record = runtime::wall_time{static_cast<std::int64_t>(end)}};
}

inline open_segment opening(const range& of, const model::segment_id& segment) {
    return {
      .range = of.id,
      .segment = segment,
      .generation = of.next_generation,
      .origin = of.end,
      .limits = limits(),
      .reason = open_reason::first};
}
// So many offsets on from where its active segment began.
inline begin_roll
rolling(const range& of, std::uint64_t offsets, const model::segment_id& next) {
    return {
      .range = of.id,
      .active = of.active->segment,
      .active_generation = of.active->generation,
      .cut = offset(of.active->origin.value() + offsets),
      .successor = next,
      .successor_generation = of.next_generation,
      .limits = limits(),
      .reasons = end_reasons{end_reason::size}};
}
inline fail_roll failing_active(const range& of, std::uint64_t offsets) {
    return {
      .range = of.id,
      .segment = of.active->segment,
      .successor = {},
      .end = offset(of.active->origin.value() + offsets),
      .failure = segment_failure::io};
}
// The one whose roll made the active one, ending at `end`.
inline fail_roll failing_rolled(const range& of, model::range_logical_end end) {
    return {
      .range = of.id,
      .segment = of.segments.back().segment,
      .successor = of.active->segment,
      .end = end,
      .failure = segment_failure::device};
}
inline seal_segment sealing(const range& of, const closed_segment& row) {
    return {
      .range = of.id,
      .segment = row.segment,
      .generation = row.generation,
      .begin = row.begin,
      .end = row.end,
      .facts = facts_of(row.begin.value(), row.end.value()),
      .reasons = {}};
}
inline seal_segment sealing_active(const range& of, std::uint64_t offsets) {
    const auto begin = of.active->origin.value();
    return {
      .range = of.id,
      .segment = of.active->segment,
      .generation = of.active->generation,
      .begin = offset(begin),
      .end = offset(begin + offsets),
      .facts = facts_of(begin, begin + offsets),
      .reasons = end_reasons{end_reason::stop}};
}

// What a sweep, the removal of files or somebody might say to it.
inline command_body kept_to(const range& of, draws& from) {
    const auto rows = of.segments.size();
    const auto what = from.below(8);
    if (what == 0 || rows == 0) {
        if (what > 4 && of.active)
            return declare_lost{
              of.id, {}, {{of.active->origin, of.active->segment}}};
        return trim_range{
          of.id,
          offset(of.begin.value() + from.below(8)),
          {.reason = std::string(from.below(3), 'r'), .by = "by"}};
    }
    // Mostly of the oldest.
    const auto place = static_cast<std::uint32_t>(from.below(rows));
    const auto one = from.below(3) == 0 ? place : std::min(place, 2U);
    if (what < 4) return expire_segments{of.id, of.segments[one].end};
    if (what < 7) return segments_deleted{of.id, of.segments[one].end};
    declare_lost lost{of.id, {.reason = "gone", .by = {}}, {}};
    for (auto i = one; i != std::min(one + 2, rows); ++i)
        lost.segments.push_back({of.segments[i].begin, of.segments[i].segment});
    if (of.active && lost.segments.size() < 2)
        lost.segments.push_back({of.active->origin, of.active->segment});
    return lost;
}

// Something that a writer or a start might say to it next, mostly of its last
// segments.
inline command_body
said_to(const range& of, draws& from, const model::segment_id& fresh) {
    const auto what = from.below(40);
    if (what >= 32) return kept_to(of, from);
    if (what == 0) return seal_range{of.id};
    if (!of.active) {
        if (of.segments.empty() || what < 20) return opening(of, fresh);
        return sealing(of, of.segments.back());
    }
    if (what < 14) return rolling(of, from.below(6), fresh);
    if (what < 26 && !of.segments.empty())
        return sealing(
          of,
          of.segments[static_cast<std::uint32_t>(
            of.segments.size() - 1
            - from.below(std::min(of.segments.size(), 4U)))]);
    if (what < 28 && fixed_segments(of) != of.segments.size()) {
        const auto& last = of.segments.back();
        return failing_rolled(
          of,
          offset(
            last.begin.value()
            + from.below(last.end.value() - last.begin.value() + 1)));
    }
    if (what < 30) return failing_active(of, from.below(3));
    return sealing_active(of, from.below(3));
}

} // namespace kwaque::metadata::testing
