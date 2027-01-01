#include "src/metadata/objects_wire.h"

#include "src/base/units.h"
#include "src/codec/wire.h"
#include "src/model/topic_policy.h"
#include "src/runtime/time.h"

#include <array>
#include <cstdint>
#include <optional>

namespace kwaque::metadata::detail {
namespace {
using model::policy_field;
// The fields of eight bytes, in the order in which they are written.
constexpr std::array wide_fields{
  policy_field::maximum_record_bytes,
  policy_field::maximum_batch_bytes,
  policy_field::segment_bytes,
  policy_field::segment_lifetime,
  policy_field::retention_time,
  policy_field::retention_bytes,
  policy_field::retry_window};
static_assert(
  policy_bytes == sizeof(std::uint32_t) + 4 + 8 * wide_fields.size());
} // namespace

void write_policy(
  codec::wire_writer& out, const model::topic_policy& of) noexcept {
    const auto& values = of.values();
    out.number(values.set.bits()).number(values.retry_depth).zeros(3);
    for (const auto field : wide_fields)
        out.number(values.number(field));
}

std::optional<model::topic_policy>
read_policy(codec::wire_reader& in) noexcept {
    model::topic_policy_values values;
    const auto set = model::policy_field_set::of_bits(
      in.number<std::uint32_t>());
    in.require(set.has_value(), sizeof(std::uint32_t));
    values.set = set.value_or(model::policy_field_set{});
    values.retry_depth = in.number<std::uint8_t>();
    in.zeros(3);
    for (const auto field : wide_fields)
        values.assign(field, in.number<std::uint64_t>());
    const auto policy = model::topic_policy::make(values);
    in.require(policy.has_value(), policy_bytes);
    if (!policy) return std::nullopt;
    return *policy;
}

} // namespace kwaque::metadata::detail
