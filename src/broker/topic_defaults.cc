#include "src/broker/topic_defaults.h"

#include "src/broker/startup_policy.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/storage/footer_format.h"
#include "src/storage/format_context.h"
#include "src/storage/local_metadata.h"

#include <array>
#include <cstddef>
#include <optional>
#include <string_view>

namespace kwaque::broker {

// The parser's bound and default, the table's and the storage engine's are one.
static_assert(
  config::batch_bytes_max
  == model::bounds_of(model::policy_field::maximum_batch_bytes).most);
static_assert(
  config::storage_config{}.maximum_batch_bytes
    == model::standard_topic_policy.maximum_batch_bytes.value()
  && storage::default_shard_batch_bytes
       == model::standard_topic_policy.maximum_batch_bytes);
static_assert(
  model::bounds_of(model::policy_field::retry_depth).most
    == storage::maximum_retry_depth
  && model::standard_topic_policy.retry_depth == storage::default_retry_depth);
static_assert(config::unlimited == model::unlimited_bytes.value());

namespace {

using model::policy_field;

constexpr std::uint64_t millisecond = 1'000'000;

// A key of topic_defaults: its field, the nanoseconds or bytes in one of its
// units, where the file's value is, and the field that bounds it beside its own
// numbers, if one does.
struct default_key final {
    policy_field field;
    std::string_view name;
    std::uint64_t unit;
    std::optional<std::uint64_t> config::topic_defaults_config::* stated;
    std::optional<policy_field> beside;
};
using file_defaults = config::topic_defaults_config;
constexpr std::array default_keys{
  default_key{
    policy_field::retry_depth,
    "retry_depth",
    1,
    &file_defaults::retry_depth,
    {}},
  default_key{
    policy_field::maximum_record_bytes,
    "maximum_record_bytes",
    1,
    &file_defaults::maximum_record_bytes,
    policy_field::maximum_batch_bytes},
  default_key{
    policy_field::maximum_batch_bytes,
    "maximum_batch_bytes",
    1,
    &file_defaults::maximum_batch_bytes,
    policy_field::segment_bytes},
  default_key{
    policy_field::segment_bytes,
    "segment_bytes",
    1,
    &file_defaults::segment_bytes,
    policy_field::retention_bytes},
  default_key{
    policy_field::segment_lifetime,
    "segment_lifetime_ms",
    millisecond,
    &file_defaults::segment_lifetime_ms,
    policy_field::retention_time},
  default_key{
    policy_field::retention_time,
    "retention_ms",
    millisecond,
    &file_defaults::retention_ms,
    {}},
  default_key{
    policy_field::retention_bytes,
    "retention_bytes",
    1,
    &file_defaults::retention_bytes,
    policy_field::segment_bytes},
  default_key{
    policy_field::retry_window,
    "retry_window_ms",
    millisecond,
    &file_defaults::retry_window_ms,
    policy_field::retention_time}};
static_assert(default_keys.size() == model::policy_field_count);

const default_key& key_of(policy_field field) noexcept {
    return default_keys[static_cast<std::size_t>(field)];
}

// What a key's field comes to in a policy, as the file would say it.
std::string
written(const default_key& key, const model::topic_policy_values& of) {
    const auto number = of.number(key.field);
    return number == config::unlimited ? std::string{"null"}
                                       : std::to_string(number / key.unit);
}

// What the file says of a refused key, the numbers it may be beside what the
// other settings came to, and which of them bound it below its own most.
std::string refusal_text(
  const model::policy_refusal& refused,
  const file_defaults& file,
  byte_count maximum_batch_bytes) {
    const auto& key = key_of(refused.field);
    const auto [least, most] = model::bounds_of(refused.field);
    const auto& stated = file.*key.stated;
    auto text = "kwaque.topic_defaults." + std::string{key.name} + " is "
                + (stated ? std::to_string(*stated) : std::string{"unset"})
                + " and has to be from " + std::to_string(least / key.unit)
                + " to " + std::to_string(refused.most / key.unit);
    const bool nullable = refused.field == policy_field::retention_time
                          || refused.field == policy_field::retention_bytes;
    if (nullable) text += ", or null";
    if (refused.most == most || !key.beside) return text;
    const auto& beside = key_of(*key.beside);
    text += (nullable ? ", beside " : " beside ") + std::string{beside.name}
            + " " + written(beside, refused.beside);
    if (
      refused.field == policy_field::maximum_batch_bytes
      || refused.field == policy_field::maximum_record_bytes)
        text += " and storage.maximum_batch_bytes "
                + std::to_string(maximum_batch_bytes.value());
    return text;
}

} // namespace

empty_segment_room::empty_segment_room(
  const storage::local_engine_config& engine)
  : limits_(engine.writer.admission.within(engine.metadata.metadata_bytes))
  , policy_(engine.policy)
  , charge_(engine.metadata.charge)
  , finalization_bytes_(engine.metadata.operation_bytes)
  , metadata_alignment_(engine.wal.alignment) {}

byte_count empty_segment_room::operator()(byte_count segment_bytes) const {
    constexpr auto alignment = storage::maximum_segment_alignment_bytes;
    // A segment's size is drawn from the last twentieth below its topic's.
    const auto drawn = segment_bytes.value() - segment_bytes.value() / 20;
    // What a segment takes is the same whichever it is.
    std::array<std::uint8_t, 16> any{};
    any.back() = 1;
    const storage::local_segment_descriptor segment{
      .segment = storage::segment_context::make(
                   model::cluster_id::make(any).value(),
                   model::topic_id::make(any).value(),
                   model::range_id::make(any).value(),
                   model::segment_id::make(any).value(),
                   model::segment_generation::make(1).value())
                   .value(),
      .physical_origin = {},
      .alignment = storage::storage_alignment::make(alignment).value(),
      .profile = storage::storage_profile::v1,
      .record_profile = 1,
      .layout = storage::local_layout_kind::initial,
      .retry_depth = storage::default_retry_depth,
      .maximum_data_bytes
      = byte_count{drawn / alignment.value() * alignment.value()},
      .maximum_lifetime = {},
    };
    const auto taken = storage::empty_segment_admits(
      segment,
      limits_,
      policy_,
      charge_,
      metadata_alignment_,
      finalization_bytes_);
    return taken ? *taken : byte_count{};
}

namespace detail {

model::topic_policy topic_defaults(
  const config::bootstrap_config& loaded,
  const storage::local_engine_config& engine) {
    const auto& file = loaded.topic_defaults;
    model::topic_policy_values request;
    for (const auto& key : default_keys) {
        const auto& value = file.*key.stated;
        if (!value) continue;
        // One past what nanoseconds count is past every bound, and is not
        // taken for no limit.
        const auto scaled = byte_count{*value}.checked_mul(key.unit);
        request.name(
          key.field,
          *value == config::unlimited ? *value
          : scaled                    ? scaled->value()
                                      : config::unlimited - 1);
    }
    const empty_segment_room room{engine};
    const auto made = model::resolve_policy(
      nullptr,
      request,
      {},
      model::topic_policy::make(model::standard_topic_policy).value(),
      {.maximum_batch_bytes = engine.maximum_batch_bytes,
       .empty_segment_takes = room});
    if (!made)
        throw configuration_error(
          refusal_text(made.error(), file, engine.maximum_batch_bytes));
    return *made;
}

} // namespace detail

std::pair<std::string_view, std::string>
stated(model::policy_field field, const model::topic_policy_values& of) {
    const auto& key = key_of(field);
    return {key.name, written(key, of)};
}
std::vector<std::pair<std::string, std::string>>
default_policy_values(const model::topic_policy& policy) {
    std::vector<std::pair<std::string, std::string>> values;
    values.reserve(default_keys.size());
    for (const auto& key : default_keys)
        values.emplace_back(
          "topic_defaults_" + std::string{key.name},
          written(key, policy.values()));
    return values;
}

} // namespace kwaque::broker
