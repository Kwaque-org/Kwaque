#include "src/metadata/objects_topic.h"

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/error.h"
#include "src/codec/format_registry.h"
#include "src/codec/wire.h"
#include "src/metadata/objects_wire.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/keyspace.h"
#include "src/model/range_descriptor.h"
#include "src/model/served_time.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <span>
#include <tuple>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
// The one field that an object of each class is told by.
constexpr std::uint16_t topic_field = 73, topic_range_field = 74;
constexpr codec::field_context context{
  static_cast<std::uint16_t>(codec::format_family::metadata_snapshot)};
constexpr codec::error at(errc reason, std::uint16_t field) noexcept {
    return codec::error{reason, context.family, field};
}

constexpr std::size_t topic_fixed_bytes = 160;
constexpr std::size_t answer_bytes = 40;

template<typename Counter>
Counter counter(codec::wire_reader& in) noexcept {
    const auto value = Counter::make(in.number<std::uint64_t>());
    in.require(value.has_value(), sizeof(std::uint64_t));
    return value.value_or(Counter{});
}
model::served_time time(codec::wire_reader& in) noexcept {
    return model::served_time{in.number<std::uint64_t>()};
}
constexpr bool is_valid(topic_change change) noexcept {
    return change == topic_change::sealed || change == topic_change::deleted
           || change == topic_change::altered;
}

// What an answer says that its topic does not bear out.
bool holds(const topic_answer& of, const topic& beside) noexcept {
    return !of.command.is_nil() && is_valid(of.change) && of.epoch.is_valid()
           && of.epoch <= beside.epoch
           && of.version.is_valid() == (of.change == topic_change::altered)
           && of.version <= beside.policy_version;
}
// A topic's epoch rises with its state alone, and one is deleted from any
// other.
bool is_epoch_of(model::topic_state state, std::uint64_t epoch) noexcept {
    switch (state) {
    case model::topic_state::active:
        return epoch == 1;
    case model::topic_state::sealing:
        return epoch == 2;
    case model::topic_state::sealed:
        return epoch == 3;
    case model::topic_state::deleting:
        return epoch >= 2 && epoch <= 4;
    }
    return false;
}
bool holds(const topic& of) noexcept {
    if (
      of.id.is_nil() || of.tenant.is_nil() || of.creating_command.is_nil()
      || !of.created_at.is_valid() || of.changed_at < of.created_at
      || !is_epoch_of(of.state, of.epoch.value())
      || !of.policy_version.is_valid()
      || of.largest_batch < of.policy.values().maximum_batch_bytes
      || of.largest_batch.value()
           > model::bounds_of(model::policy_field::maximum_batch_bytes).most
      || of.answers.size() > topic_answers_max)
        return false;
    for (std::size_t i = 0; i != of.answers.size(); ++i) {
        const auto& answer = of.answers[i];
        if (!holds(answer, of)) return false;
        for (std::size_t j = 0; j != i; ++j)
            if (
              (of.answers[j].command == answer.command
               && of.answers[j].change == answer.change)
              || of.answers[j].epoch > answer.epoch)
                return false;
    }
    return true;
}
} // namespace

bool is_valid(const topic& of) noexcept { return holds(of); }

byte_count encoded_bytes(const topic& of) noexcept {
    return byte_count{
      topic_fixed_bytes + detail::text_bytes(of.name.text().size())
      + answer_bytes * of.answers.size()};
}
byte_count topic_allocates(std::size_t name, std::size_t answers) noexcept {
    // A list grows to twice its size.
    const auto list = answers == 0
                        ? 0
                        : std::bit_ceil(answers) * sizeof(topic_answer);
    return byte_count{
      detail::text_charge(name).value()
      + bytes::charge(byte_count{list}).value()};
}
byte_count allocated_bytes(const topic& of) noexcept {
    return topic_allocates(of.name.text().size(), of.answers.size());
}

void write(codec::wire_writer& out, const topic& of) noexcept {
    out.id(of.id)
      .id(of.tenant)
      .id(of.creating_command)
      .number(of.epoch.value())
      .number(of.created_at.nanoseconds())
      .number(of.changed_at.nanoseconds())
      .number(of.policy_version.value());
    detail::write_policy(out, of.policy);
    out.number(of.largest_batch.value())
      .number(static_cast<std::uint8_t>(of.state))
      .number(static_cast<std::uint8_t>(of.answers.size()))
      .zeros(6);
    detail::write_text(out, of.name.text());
    for (const auto& answer : of.answers)
        out.id(answer.command)
          .number(answer.epoch.value())
          .number(answer.version.value())
          .number(static_cast<std::uint16_t>(answer.change))
          .zeros(6);
}

codec::result<topic> read_topic(std::span<const char> object) {
    const auto refused = codec::failure(at(errc::malformed_data, topic_field));
    if (object.size() < topic_fixed_bytes) return refused;
    codec::wire_reader in{object, context, topic_field};
    const auto id = in.id<model::topic_id>();
    const auto tenant = in.id<model::tenant_id>();
    const auto creating = in.id<model::command_id>();
    const auto epoch = counter<model::topic_epoch>(in);
    const auto created_at = time(in);
    const auto changed_at = time(in);
    const auto version = counter<model::policy_version>(in);
    const auto policy = detail::read_policy(in);
    const byte_count largest{in.number<std::uint64_t>()};
    const auto state = static_cast<model::topic_state>(
      in.number<std::uint8_t>());
    const std::size_t answers = in.number<std::uint8_t>();
    in.zeros(6);
    const auto text = detail::read_text(
      in, object.size(), model::topic_name_bytes_max);
    if (
      !in.outcome() || !policy || !text || answers > topic_answers_max
      || object.size() != in.size() + answers * answer_bytes)
        return refused;
    auto name = model::topic_name::make(*text);
    if (!name) return refused;
    topic made{
      .id = id,
      .tenant = tenant,
      .name = std::move(*name),
      .creating_command = creating,
      .epoch = epoch,
      .created_at = created_at,
      .changed_at = changed_at,
      .policy_version = version,
      .policy = *policy,
      .largest_batch = largest,
      .state = state,
      .answers = {}};
    // As it would have grown.
    if (answers != 0) made.answers.reserve(std::bit_ceil(answers));
    for (std::size_t i = 0; i != answers; ++i) {
        topic_answer answer;
        answer.command = in.id<model::command_id>();
        answer.epoch = counter<model::topic_epoch>(in);
        // Of an alteration alone, which holds() asks.
        answer.version = model::policy_version::make(in.number<std::uint64_t>())
                           .value_or(model::policy_version{});
        answer.change = static_cast<topic_change>(in.number<std::uint16_t>());
        in.zeros(6);
        made.answers.push_back(answer);
    }
    if (!in.outcome() || !holds(made)) return refused;
    return made;
}

bool is_valid(const topic_range& of) noexcept {
    return model::is_valid(of.place) && of.routing_epoch.is_valid()
           && of.created_at.is_valid()
           && of.retired_at.is_valid() == of.place.retired
           && (!of.place.retired || of.retired_at >= of.created_at);
}

void write(codec::wire_writer& out, const topic_range& of) noexcept {
    const auto& place = of.place;
    out.id(place.topic)
      .id(place.range)
      .id(place.parents[0])
      .id(place.parents[1])
      .number(place.interval.prefix())
      .number(place.generation.value())
      .number(of.routing_epoch.value())
      .number(of.created_at.nanoseconds())
      .number(of.retired_at.nanoseconds())
      .number(place.interval.depth())
      .number(static_cast<std::uint8_t>(place.retired ? 2 : 1))
      .zeros(6);
}

codec::result<topic_range> read_topic_range(
  std::span<const char, topic_range_bytes.value()> object) noexcept {
    codec::wire_reader in{object, context, topic_range_field};
    topic_range made;
    made.place.topic = in.id<model::topic_id>();
    made.place.range = in.id<model::range_id>();
    for (auto& parent : made.place.parents)
        parent = in.maybe<model::range_id>().value_or(model::range_id{});
    const auto prefix = in.number<std::uint64_t>();
    made.place.generation = counter<model::range_generation>(in);
    made.routing_epoch = counter<model::range_routing_epoch>(in);
    made.created_at = time(in);
    made.retired_at = time(in);
    const auto interval = model::keyspace_interval::make(
      prefix, in.number<std::uint8_t>());
    in.require(interval.has_value(), sizeof(std::uint8_t));
    made.place.interval = interval.value_or(model::keyspace_interval::root());
    const auto mark = in.number<std::uint8_t>();
    in.require(mark == 1 || mark == 2, sizeof(std::uint8_t));
    made.place.retired = mark == 2;
    in.zeros(6);
    in.require(is_valid(made), topic_range_bytes.value());
    if (const auto sound = in.outcome(); !sound)
        return codec::failure(sound.error());
    return made;
}

bool is_one_history(std::span<const topic_range* const> rows) {
    const auto found =
      [rows](const model::range_id& range) -> std::optional<std::size_t> {
        const auto at = std::ranges::lower_bound(
          rows, range, canonical_order{}, [](const topic_range* row) {
              return row->place.range;
          });
        if (at == rows.end() || (*at)->place.range != range)
            return std::nullopt;
        return static_cast<std::size_t>(at - rows.begin());
    };
    std::vector<const topic_range*> children, leaves;
    std::size_t retired = 0;
    for (const auto* row : rows) {
        if (!is_valid(*row)) return false;
        if (!row->place.parents[0].is_nil()) children.push_back(row);
        if (row->place.retired)
            ++retired;
        else
            leaves.push_back(row);
    }
    // Those of one split stand together, in the order of their intervals.
    const auto from = [](const topic_range* row) {
        return std::tie(row->place.parents[0], row->place.parents[1]);
    };
    std::ranges::stable_sort(
      children, [&](const topic_range* one, const topic_range* other) {
          for (std::size_t i = 0; i != 2; ++i) {
              const auto& left = one->place.parents.at(i);
              const auto& right = other->place.parents.at(i);
              if (left != right) return left.canonical_less(right);
          }
          return one->place.interval.prefix() < other->place.interval.prefix();
      });
    std::vector<bool> taken(rows.size());
    for (auto first = children.begin(); first != children.end();) {
        const auto last = std::find_if(
          first, children.end(), [&](const topic_range* row) {
              return from(row) != from(*first);
          });
        std::array<model::range_place, 2> parents, made;
        const auto width = static_cast<std::size_t>(std::distance(first, last));
        if (width > made.size()) return false;
        std::size_t named = 0;
        for (const auto& parent : (*first)->place.parents) {
            if (parent.is_nil()) break;
            const auto at = found(parent);
            if (!at || taken[*at]) return false;
            taken[*at] = true;
            --retired;
            const auto& row = *rows[*at];
            parents.at(named++) = row.place;
            for (auto child = first; child != last; ++child)
                if ((*child)->created_at != row.retired_at) return false;
        }
        std::transform(first, last, made.begin(), [](const topic_range* row) {
            return row->place;
        });
        if (
          model::check_lineage(
            std::span{parents}.first(named), std::span{made}.first(width)))
            return false;
        first = last;
    }
    // A row that nothing came from is a leaf. One that is not retired and is a
    // parent all the same was refused above.
    if (retired != 0) return false;
    std::ranges::stable_sort(leaves, {}, [](const topic_range* row) {
        return row->place.interval.prefix();
    });
    model::ordered_keyspace_coverage covered{model::keyspace_interval::root()};
    for (const auto* leaf : leaves)
        if (!covered.append(leaf->place.interval)) return false;
    return covered.finish().has_value();
}

} // namespace kwaque::metadata
