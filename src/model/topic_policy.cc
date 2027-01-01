#include "src/model/topic_policy.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <expected>
#include <optional>

namespace kwaque::model {

namespace {

using enum policy_field;

constexpr std::array fields{
  retry_depth,
  maximum_record_bytes,
  maximum_batch_bytes,
  segment_bytes,
  segment_lifetime,
  retention_time,
  retention_bytes,
  retry_window};
static_assert(fields.size() == policy_field_count);

constexpr std::uint64_t unlimited = unlimited_bytes.value();
static_assert(unlimited == unlimited_time.nanoseconds());

constexpr bool is_unlimited(policy_field field, std::uint64_t number) noexcept {
    return number == unlimited
           && (field == retention_time || field == retention_bytes);
}

constexpr bool
within_bounds(policy_field field, std::uint64_t number) noexcept {
    const auto [least, most] = bounds_of(field);
    return (number >= least && number <= most) || is_unlimited(field, number);
}

constexpr std::uint64_t less(std::uint64_t value, std::uint64_t by) noexcept {
    return value > by ? value - by : 0;
}

// The most that the other fields leave a field that is limited: of a segment's
// bytes the retained bytes, and of those as many segments as a range keeps. The
// segment's are within their bounds.
constexpr std::uint64_t
most_beside(policy_field field, const topic_policy_values& others) noexcept {
    switch (field) {
    case maximum_record_bytes:
        return less(
          others.maximum_batch_bytes.value(), policy_batch_overhead_bytes);
    case segment_bytes:
        return others.retention_bytes.value();
    case segment_lifetime:
    case retry_window:
        return others.retention_time.nanoseconds();
    case retention_bytes:
        return policy_retained_segments_max * others.segment_bytes.value();
    case retry_depth:
    case maximum_batch_bytes:
    case retention_time:
        return unlimited;
    }
    return unlimited;
}

// The first field that breaks a rule: one out of its own bounds, or else one
// past what the others leave it.
constexpr std::optional<policy_field>
broken(const topic_policy_values& of) noexcept {
    for (const auto field : fields)
        if (!within_bounds(field, of.number(field))) return field;
    for (const auto field : fields)
        if (
          of.number(field) > most_beside(field, of)
          && !is_unlimited(field, of.number(field)))
            return field;
    return std::nullopt;
}
static_assert(!broken(standard_topic_policy));

} // namespace

std::expected<topic_policy, policy_field>
topic_policy::make(const topic_policy_values& values) noexcept {
    if (const auto field = broken(values)) return std::unexpected(*field);
    return topic_policy{values};
}

std::expected<topic_policy, policy_refusal> resolve_policy(
  const topic_policy* base,
  const topic_policy_values& request,
  policy_field_set reset,
  const topic_policy& defaults,
  const policy_limits& limits) {
    const auto& standing = (base != nullptr ? *base : defaults).values();
    auto values = standing;
    if (base == nullptr) values.set = {};
    const auto refuse = [&](policy_field field, std::uint64_t most) {
        return std::unexpected(
          policy_refusal{field, std::min(most, bounds_of(field).most), values});
    };
    if (const auto both = request.set & reset; !both.empty())
        return refuse(both.first(), unlimited);
    for (const auto field : fields) {
        if (request.set.contains(field)) {
            values.name(field, request.number(field));
            if (!within_bounds(field, values.number(field)))
                return refuse(field, unlimited);
        } else if (reset.contains(field)) {
            values.assign(field, defaults.values().number(field));
            values.set.remove(field);
        }
    }

    // Gives a field that nobody named what `most` leaves of it, or of its
    // default where it stood at `held`, the most that was left of it before.
    const auto settle =
      [&](policy_field field, std::uint64_t held, std::uint64_t most) {
          if (values.set.contains(field)) return;
          auto number = values.number(field);
          if (base != nullptr && number == held)
              number = std::max(number, defaults.values().number(field));
          if (!is_unlimited(field, number)) number = std::min(number, most);
          values.assign(field, number);
      };
    const auto beside_others = [&](policy_field field) {
        settle(field, most_beside(field, standing), most_beside(field, values));
    };
    const auto touched = [&](policy_field field) {
        return base == nullptr
               || values.number(field) != standing.number(field);
    };
    const auto room = [&](const topic_policy_values& of) {
        return less(
          limits.empty_segment_takes(of.segment_bytes).value(),
          policy_batch_assignment_bytes);
    };
    for (const auto field :
         {segment_lifetime, retry_window, segment_bytes, retention_bytes})
        beside_others(field);
    auto batch = unlimited;
    if (touched(segment_bytes)) {
        batch = room(values);
        settle(
          maximum_batch_bytes, base != nullptr ? room(standing) : 0, batch);
    }
    if (touched(maximum_batch_bytes))
        batch = std::min(room(values), limits.maximum_batch_bytes.value());
    settle(maximum_batch_bytes, 0, batch);
    beside_others(maximum_record_bytes);

    if (values.maximum_batch_bytes.value() > batch)
        return refuse(maximum_batch_bytes, batch);
    // An empty segment has room for no batch at all.
    if (
      !values.set.contains(maximum_batch_bytes)
      && !within_bounds(
        maximum_batch_bytes, values.maximum_batch_bytes.value()))
        return refuse(
          values.set.contains(segment_bytes)     ? segment_bytes
          : values.set.contains(retention_bytes) ? retention_bytes
                                                 : maximum_batch_bytes,
          unlimited);
    if (const auto field = broken(values))
        return refuse(*field, most_beside(*field, values));
    return topic_policy::make(values).value();
}

} // namespace kwaque::model
