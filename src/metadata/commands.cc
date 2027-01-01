#include "src/metadata/commands.h"

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/error.h"
#include "src/codec/format_registry.h"
#include "src/codec/integer.h"
#include "src/codec/wire.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_wire.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/vnode.h"
#include "src/runtime/time.h"

#include <algorithm>
#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>

namespace kwaque::metadata {
namespace {
constexpr std::uint16_t command_version = 1;
constexpr std::size_t proposed_at_offset = 24;

enum class command_field : std::uint16_t { header = 80, body };
constexpr codec::field_context context{
  static_cast<std::uint16_t>(codec::format_family::metadata_journal)};
constexpr codec::error at(errc reason, command_field field) noexcept {
    return codec::error{
      reason, context.family, static_cast<std::uint16_t>(field)};
}

// How a body is stated: its kind, what the key it is routed by is of, and its
// bytes, which are the same for every one or go on with texts.
template<typename Body>
struct layout;

template<std::size_t Bytes>
struct fixed_length {
    static constexpr std::size_t least = Bytes, most = Bytes;
};
// A body of `Fixed` bytes, then a name where it has one, then a note.
template<std::size_t Fixed, std::size_t Name = 0>
struct noted_length {
    static constexpr std::size_t least = Fixed + 2 * detail::text_bytes(0);
    static constexpr std::size_t most
      = Fixed + (Name == 0 ? 0 : detail::text_bytes(Name))
        + detail::text_bytes(reason_bytes_max)
        + detail::text_bytes(operator_bytes_max);
};
bool is_note(const command_note& of) noexcept {
    return of.reason.size() <= reason_bytes_max
           && of.by.size() <= operator_bytes_max;
}
void write_note(codec::wire_writer& out, const command_note& of) noexcept {
    detail::write_text(out, of.reason);
    detail::write_text(out, of.by);
}
// The last that a body has.
std::optional<command_note> read_note(codec::wire_reader& in, std::size_t end) {
    const auto reason = detail::read_text(in, end, reason_bytes_max);
    if (!reason) return std::nullopt;
    const auto by = detail::read_text(in, end, operator_bytes_max);
    if (!by) return std::nullopt;
    return command_note{std::string{*reason}, std::string{*by}};
}
template<>
struct layout<vnode_bootstrap> final : fixed_length<40> {
    static constexpr auto kind = command_kind::vnode_bootstrap;
    static constexpr auto key = model::hash_domain::group;
    static bool holds(const vnode_bootstrap& of) noexcept {
        return is_valid(group_of(of), of.identity);
    }
    static void write(codec::wire_writer& out, const vnode_bootstrap& of) {
        out.id(of.identity.cluster)
          .number(of.identity.ring_size)
          .number(of.vnode)
          .id(of.identity.default_tenant.value_or(model::tenant_id{}));
    }
    static std::optional<vnode_bootstrap>
    read(codec::wire_reader& in, std::size_t) {
        vnode_bootstrap of;
        of.identity.cluster = in.id<model::cluster_id>();
        of.identity.ring_size = in.number<std::uint32_t>();
        of.vnode = in.number<std::uint32_t>();
        of.identity.default_tenant = in.maybe<model::tenant_id>();
        return of;
    }
};
template<>
struct layout<catalog_bootstrap> final : fixed_length<40> {
    static constexpr auto kind = command_kind::catalog_bootstrap;
    static constexpr auto key = model::hash_domain::group;
    static bool holds(const catalog_bootstrap& of) noexcept {
        return is_valid(group_of(of), of.identity);
    }
    static void write(codec::wire_writer& out, const catalog_bootstrap& of) {
        out.id(of.identity.cluster)
          .id(of.identity.broker)
          .number(of.shard)
          .number(of.identity.shard_count);
    }
    static std::optional<catalog_bootstrap>
    read(codec::wire_reader& in, std::size_t) {
        catalog_bootstrap of;
        of.identity.cluster = in.id<model::cluster_id>();
        of.identity.broker = in.id<model::broker_id>();
        of.shard = in.number<std::uint32_t>();
        of.identity.shard_count = in.number<std::uint32_t>();
        return of;
    }
};
template<>
struct layout<tick> final : fixed_length<0> {
    static constexpr auto kind = command_kind::tick;
    static constexpr auto key = model::hash_domain::group;
    static bool holds(const tick&) noexcept { return true; }
    static void write(codec::wire_writer&, const tick&) {}
    static std::optional<tick> read(codec::wire_reader&, std::size_t) {
        return tick{};
    }
};
template<>
struct layout<create_topic> final
  : noted_length<120, model::topic_name_bytes_max> {
    static constexpr auto kind = command_kind::create_topic;
    static constexpr auto key = model::hash_domain::name;
    static bool holds(const create_topic& of) noexcept {
        return !of.topic.is_nil() && !of.tenant.is_nil()
               && !of.first_range.is_nil() && is_note(of.note);
    }
    static void write(codec::wire_writer& out, const create_topic& of) {
        // A topic's first policy is of version 1.
        out.id(of.topic)
          .id(of.tenant)
          .id(of.first_range)
          .number(std::uint64_t{1});
        detail::write_policy(out, of.policy);
        detail::write_text(out, of.name.text());
        write_note(out, of.note);
    }
    static std::optional<create_topic>
    read(codec::wire_reader& in, std::size_t end) {
        const auto topic = in.id<model::topic_id>();
        const auto tenant = in.id<model::tenant_id>();
        const auto range = in.id<model::range_id>();
        in.require(in.number<std::uint64_t>() == 1, sizeof(std::uint64_t));
        const auto policy = detail::read_policy(in);
        if (!policy) return std::nullopt;
        const auto text = detail::read_text(
          in, end, model::topic_name_bytes_max);
        if (!text) return std::nullopt;
        auto name = model::topic_name::make(*text);
        auto note = read_note(in, end);
        if (!name || !note) return std::nullopt;
        return create_topic{
          topic, tenant, std::move(*name), range, *policy, std::move(*note)};
    }
};
// Of a topic by its identity, with the epoch that it was seen at.
template<typename Body>
struct on_a_seen_topic : noted_length<24> {
    static constexpr auto key = model::hash_domain::topic;
    static bool holds(const Body& of) noexcept {
        return !of.topic.is_nil() && of.expected.is_valid() && is_note(of.note);
    }
    static void write(codec::wire_writer& out, const Body& of) {
        out.id(of.topic).number(of.expected.value());
        write_note(out, of.note);
    }
    static std::optional<Body> read(codec::wire_reader& in, std::size_t end) {
        const auto topic = in.id<model::topic_id>();
        const auto expected = model::topic_epoch::make(
          in.number<std::uint64_t>());
        auto note = read_note(in, end);
        if (!expected || !note) return std::nullopt;
        return Body{topic, *expected, std::move(*note)};
    }
};
template<>
struct layout<seal_topic> final : on_a_seen_topic<seal_topic> {
    static constexpr auto kind = command_kind::seal_topic;
};
template<>
struct layout<delete_topic> final : on_a_seen_topic<delete_topic> {
    static constexpr auto kind = command_kind::delete_topic;
};
// A policy, after what it is of and a version of it.
template<typename Id>
struct policy_of final {
    Id id;
    model::policy_version version;
    model::topic_policy policy;
};
template<typename Id>
void write_policy_of(
  codec::wire_writer& out,
  const Id& id,
  model::policy_version version,
  const model::topic_policy& policy) {
    out.id(id).number(version.value());
    detail::write_policy(out, policy);
}
template<typename Id>
std::optional<policy_of<Id>> read_policy_of(codec::wire_reader& in) {
    const auto id = in.id<Id>();
    const auto version = model::policy_version::make(
      in.number<std::uint64_t>());
    const auto policy = detail::read_policy(in);
    if (!version || !policy) return std::nullopt;
    return policy_of<Id>{id, *version, *policy};
}
template<>
struct layout<alter_topic_policy> final : noted_length<88> {
    static constexpr auto kind = command_kind::alter_topic_policy;
    static constexpr auto key = model::hash_domain::topic;
    static bool holds(const alter_topic_policy& of) noexcept {
        return !of.topic.is_nil() && of.expected.is_valid() && is_note(of.note);
    }
    static void write(codec::wire_writer& out, const alter_topic_policy& of) {
        write_policy_of(out, of.topic, of.expected, of.policy);
        write_note(out, of.note);
    }
    static std::optional<alter_topic_policy>
    read(codec::wire_reader& in, std::size_t end) {
        const auto of = read_policy_of<model::topic_id>(in);
        auto note = read_note(in, end);
        if (!of || !note) return std::nullopt;
        return alter_topic_policy{
          of->id, of->version, of->policy, std::move(*note)};
    }
};
template<>
struct layout<update_range_policy> final : fixed_length<88> {
    static constexpr auto kind = command_kind::update_range_policy;
    static constexpr auto key = model::hash_domain::range;
    static bool holds(const update_range_policy& of) noexcept {
        return !of.range.is_nil() && of.version.is_valid();
    }
    static void write(codec::wire_writer& out, const update_range_policy& of) {
        write_policy_of(out, of.range, of.version, of.policy);
    }
    static std::optional<update_range_policy>
    read(codec::wire_reader& in, std::size_t) {
        const auto of = read_policy_of<model::range_id>(in);
        if (!of) return std::nullopt;
        return update_range_policy{of->id, of->version, of->policy};
    }
};
// A workflow's own, of which the topic's state says all.
template<typename Body>
struct on_a_topic : fixed_length<16> {
    static constexpr auto key = model::hash_domain::topic;
    static bool holds(const Body& of) noexcept { return !of.topic.is_nil(); }
    static void write(codec::wire_writer& out, const Body& of) {
        out.id(of.topic);
    }
    static std::optional<Body> read(codec::wire_reader& in, std::size_t) {
        return Body{in.id<model::topic_id>()};
    }
};
template<>
struct layout<topic_sealed> final : on_a_topic<topic_sealed> {
    static constexpr auto kind = command_kind::topic_sealed;
};
template<>
struct layout<purge_topic> final : on_a_topic<purge_topic> {
    static constexpr auto kind = command_kind::purge_topic;
};

template<>
struct layout<seal_range> final : fixed_length<24> {
    static constexpr auto kind = command_kind::seal_range;
    static constexpr auto key = model::hash_domain::range;
    static bool holds(const seal_range& of) noexcept {
        return !of.range.is_nil() && of.reason >= range_seal_reason::topic
               && of.reason <= range_seal_reason::merge;
    }
    static void write(codec::wire_writer& out, const seal_range& of) {
        out.id(of.range).number(static_cast<std::uint16_t>(of.reason)).zeros(6);
    }
    static std::optional<seal_range> read(codec::wire_reader& in, std::size_t) {
        const auto range = in.id<model::range_id>();
        const auto reason = in.number<std::uint16_t>();
        in.zeros(6);
        return seal_range{range, static_cast<range_seal_reason>(reason)};
    }
};
template<>
struct layout<delete_range> final : fixed_length<16> {
    static constexpr auto kind = command_kind::delete_range;
    static constexpr auto key = model::hash_domain::range;
    static bool holds(const delete_range& of) noexcept {
        return !of.range.is_nil();
    }
    static void write(codec::wire_writer& out, const delete_range& of) {
        out.id(of.range);
    }
    static std::optional<delete_range>
    read(codec::wire_reader& in, std::size_t) {
        return delete_range{in.id<model::range_id>()};
    }
};

model::segment_generation generation(codec::wire_reader& in) noexcept {
    return model::segment_generation::make(in.number<std::uint64_t>())
      .value_or(model::segment_generation{});
}
model::range_logical_end offset(codec::wire_reader& in) noexcept {
    return model::range_logical_end{in.number<std::uint64_t>()};
}
bool are_limits(const segment_limits& of) noexcept {
    using enum model::policy_field;
    const auto depth = model::bounds_of(retry_depth);
    return of.maximum_data != byte_count{}
           && of.maximum_data.value() <= model::bounds_of(segment_bytes).most
           && of.maximum_lifetime != runtime::monotonic_duration{}
           && of.maximum_lifetime.nanoseconds()
                <= model::bounds_of(segment_lifetime).most
           && of.retry_depth >= depth.least && of.retry_depth <= depth.most;
}
template<>
struct layout<open_segment> final : fixed_length<72> {
    static constexpr auto kind = command_kind::open_segment;
    static constexpr auto key = model::hash_domain::range;
    static bool holds(const open_segment& of) noexcept {
        return !of.range.is_nil() && !of.segment.is_nil()
               && of.generation.is_valid() && are_limits(of.limits)
               && of.reason >= open_reason::first
               && of.reason <= open_reason::found;
    }
    static void write(codec::wire_writer& out, const open_segment& of) {
        out.id(of.range)
          .id(of.segment)
          .number(of.generation.value())
          .number(of.origin.value())
          .number(of.limits.retry_depth)
          .number(static_cast<std::uint8_t>(of.reason))
          .zeros(6)
          .number(of.limits.maximum_data.value())
          .number(of.limits.maximum_lifetime.nanoseconds());
    }
    static std::optional<open_segment>
    read(codec::wire_reader& in, std::size_t) {
        open_segment of;
        of.range = in.id<model::range_id>();
        of.segment = in.id<model::segment_id>();
        of.generation = generation(in);
        of.origin = offset(in);
        of.limits.retry_depth = in.number<std::uint8_t>();
        of.reason = static_cast<open_reason>(in.number<std::uint8_t>());
        in.zeros(6);
        of.limits.maximum_data = byte_count{in.number<std::uint64_t>()};
        of.limits.maximum_lifetime = runtime::monotonic_duration{
          in.number<std::uint64_t>()};
        return of;
    }
};
template<>
struct layout<begin_roll> final : fixed_length<96> {
    static constexpr auto kind = command_kind::begin_roll;
    static constexpr auto key = model::hash_domain::range;
    // A segment's end by a stop or for its place has no successor.
    static constexpr std::uint32_t reasons_max = 0x3fff;
    static bool holds(const begin_roll& of) noexcept {
        return !of.range.is_nil() && !of.active.is_nil()
               && !of.successor.is_nil() && of.successor != of.active
               && of.active_generation.is_valid()
               && of.successor_generation.is_valid()
               && of.successor_generation.value() - 1
                    == of.active_generation.value()
               && are_limits(of.limits) && !of.reasons.empty()
               && of.reasons.bits() <= reasons_max && !of.reasons.found();
    }
    static void write(codec::wire_writer& out, const begin_roll& of) {
        out.id(of.range)
          .id(of.active)
          .number(of.active_generation.value())
          .number(of.cut.value())
          .id(of.successor)
          .number(of.successor_generation.value())
          .number(of.limits.maximum_data.value())
          .number(of.limits.maximum_lifetime.nanoseconds())
          .number(std::uint32_t{of.reasons.bits()})
          .number(of.limits.retry_depth)
          .zeros(3);
    }
    static std::optional<begin_roll> read(codec::wire_reader& in, std::size_t) {
        begin_roll of;
        of.range = in.id<model::range_id>();
        of.active = in.id<model::segment_id>();
        of.active_generation = generation(in);
        of.cut = offset(in);
        of.successor = in.id<model::segment_id>();
        of.successor_generation = generation(in);
        of.limits.maximum_data = byte_count{in.number<std::uint64_t>()};
        of.limits.maximum_lifetime = runtime::monotonic_duration{
          in.number<std::uint64_t>()};
        const auto reasons = in.number<std::uint32_t>();
        in.require(reasons <= reasons_max, sizeof(reasons));
        of.reasons = end_reasons{static_cast<std::uint16_t>(reasons)};
        of.limits.retry_depth = in.number<std::uint8_t>();
        in.zeros(3);
        return of;
    }
};
template<>
struct layout<fail_roll> final : fixed_length<64> {
    static constexpr auto kind = command_kind::fail_roll;
    static constexpr auto key = model::hash_domain::range;
    static bool holds(const fail_roll& of) noexcept {
        return !of.range.is_nil() && !of.segment.is_nil()
               && of.successor != of.segment
               && of.failure >= segment_failure::space
               && of.failure <= segment_failure::recovered;
    }
    static void write(codec::wire_writer& out, const fail_roll& of) {
        out.id(of.range)
          .id(of.segment)
          .id(of.successor)
          .number(of.end.value())
          .number(static_cast<std::uint16_t>(of.failure))
          .zeros(6);
    }
    static std::optional<fail_roll> read(codec::wire_reader& in, std::size_t) {
        fail_roll of;
        of.range = in.id<model::range_id>();
        of.segment = in.id<model::segment_id>();
        of.successor = in.maybe<model::segment_id>().value_or(
          model::segment_id{});
        of.end = offset(in);
        of.failure = static_cast<segment_failure>(in.number<std::uint16_t>());
        in.zeros(6);
        return of;
    }
};
template<>
struct layout<seal_segment> final : fixed_length<136> {
    static constexpr auto kind = command_kind::seal_segment;
    static constexpr auto key = model::hash_domain::range;
    static bool holds(const seal_segment& of) noexcept {
        return !of.range.is_nil() && !of.segment.is_nil()
               && of.generation.is_valid() && of.begin <= of.end
               && is_valid(of.facts, of.end.value() - of.begin.value());
    }
    static void write(codec::wire_writer& out, const seal_segment& of) {
        out.id(of.range)
          .id(of.segment)
          .number(of.generation.value())
          .number(of.begin.value())
          .number(of.end.value())
          .number(of.facts.records)
          .number(of.facts.data.value())
          .digest(of.facts.content)
          .number(of.facts.first_append.unix_nanoseconds())
          .number(of.facts.max_append.unix_nanoseconds())
          .number(of.facts.max_record.unix_nanoseconds())
          .number(of.reasons.bits())
          .zeros(6);
    }
    static std::optional<seal_segment>
    read(codec::wire_reader& in, std::size_t) {
        seal_segment of;
        of.range = in.id<model::range_id>();
        of.segment = in.id<model::segment_id>();
        of.generation = generation(in);
        of.begin = offset(in);
        of.end = offset(in);
        of.facts.records = in.number<std::uint64_t>();
        of.facts.data = byte_count{in.number<std::uint64_t>()};
        of.facts.content = in.digest<codec::segment_content_digest>();
        of.facts.first_append = runtime::wall_time{in.number<std::int64_t>()};
        of.facts.max_append = runtime::wall_time{in.number<std::int64_t>()};
        of.facts.max_record = runtime::wall_time{in.number<std::int64_t>()};
        of.reasons = end_reasons{in.number<std::uint16_t>()};
        in.zeros(6);
        return of;
    }
};

// Of a range by its identity and one of its offsets.
template<typename Body, auto Offset>
struct on_a_place : fixed_length<24> {
    static constexpr auto key = model::hash_domain::range;
    static bool holds(const Body& of) noexcept { return !of.range.is_nil(); }
    static void write(codec::wire_writer& out, const Body& of) {
        out.id(of.range).number((of.*Offset).value());
    }
    static std::optional<Body> read(codec::wire_reader& in, std::size_t) {
        const auto range = in.id<model::range_id>();
        return Body{range, offset(in)};
    }
};
template<>
struct layout<expire_segments> final
  : on_a_place<expire_segments, &expire_segments::start> {
    static constexpr auto kind = command_kind::expire_segments;
};
template<>
struct layout<segments_deleted> final
  : on_a_place<segments_deleted, &segments_deleted::through> {
    static constexpr auto kind = command_kind::segments_deleted;
};
template<>
struct layout<trim_range> final : noted_length<24> {
    static constexpr auto kind = command_kind::trim_range;
    static constexpr auto key = model::hash_domain::range;
    static bool holds(const trim_range& of) noexcept {
        return !of.range.is_nil() && is_note(of.note);
    }
    static void write(codec::wire_writer& out, const trim_range& of) {
        out.id(of.range).number(of.before.value());
        write_note(out, of.note);
    }
    static std::optional<trim_range>
    read(codec::wire_reader& in, std::size_t end) {
        const auto range = in.id<model::range_id>();
        const auto before = offset(in);
        auto note = read_note(in, end);
        if (!note) return std::nullopt;
        return trim_range{range, before, std::move(*note)};
    }
};
// How many a list has that follows, each of so many bytes: as many as there are
// to the end, and no more than it may have.
template<std::size_t Most>
std::size_t listed(
  codec::wire_reader& in,
  std::size_t end,
  std::size_t each,
  std::size_t stated) noexcept {
    const bool fits = stated != 0 && stated <= Most
                      && in.size() + stated * each == end;
    in.require(fits, 0);
    return fits ? stated : 0;
}
template<>
struct layout<declare_lost> final {
    static constexpr auto kind = command_kind::declare_lost;
    static constexpr auto key = model::hash_domain::range;
    static constexpr std::size_t each = 24;
    static constexpr std::size_t least = noted_length<24>::least + each;
    static constexpr std::size_t most = noted_length<24>::most
                                        + lost_segments_max * each;
    static bool holds(const declare_lost& of) noexcept {
        return !of.range.is_nil() && is_note(of.note) && !of.segments.empty()
               && of.segments.size() <= lost_segments_max
               && std::ranges::none_of(
                 of.segments,
                 &model::segment_id::is_nil,
                 &lost_segment::segment)
               && std::ranges::adjacent_find(
                    of.segments, std::greater_equal{}, &lost_segment::begin)
                    == of.segments.end();
    }
    static void write(codec::wire_writer& out, const declare_lost& of) {
        out.id(of.range)
          .number(static_cast<std::uint16_t>(of.segments.size()))
          .zeros(6);
        write_note(out, of.note);
        for (const auto& one : of.segments)
            out.number(one.begin.value()).id(one.segment);
    }
    static std::optional<declare_lost>
    read(codec::wire_reader& in, std::size_t end) {
        declare_lost of;
        of.range = in.id<model::range_id>();
        const std::size_t stated = in.number<std::uint16_t>();
        in.zeros(6);
        auto note = read_note(in, end);
        if (!note) return std::nullopt;
        of.note = std::move(*note);
        of.segments.resize(listed<lost_segments_max>(in, end, each, stated));
        for (auto& one : of.segments) {
            one.begin = offset(in);
            one.segment = in.id<model::segment_id>();
        }
        return of;
    }
};

model::producer_epoch epoch(codec::wire_reader& in) noexcept {
    return model::producer_epoch::make(in.number<std::uint64_t>())
      .value_or(model::producer_epoch{});
}
template<>
struct layout<init_producer> final : fixed_length<48> {
    static constexpr auto kind = command_kind::init_producer;
    static constexpr auto key = model::hash_domain::producer;
    static bool holds(const init_producer& of) noexcept {
        return !of.producer.is_nil() && !of.tenant.is_nil()
               && !(of.fresh && of.expected.is_valid());
    }
    static void write(codec::wire_writer& out, const init_producer& of) {
        out.id(of.producer)
          .id(of.tenant)
          .number(of.expected.value())
          .number(static_cast<std::uint8_t>(of.fresh ? 1 : 0))
          .zeros(7);
    }
    static std::optional<init_producer>
    read(codec::wire_reader& in, std::size_t) {
        init_producer of;
        of.producer = in.id<model::producer_id>();
        of.tenant = in.id<model::tenant_id>();
        of.expected = epoch(in);
        const auto fresh = in.number<std::uint8_t>();
        in.require(fresh <= 1, sizeof(fresh));
        of.fresh = fresh == 1;
        in.zeros(7);
        return of;
    }
};
// Whether producers are in the order of their identities, each once.
template<typename Of, typename Id = std::identity>
bool are_in_order(const Of& producers, Id id = {}) noexcept {
    return !producers.empty() && producers.size() <= command_producers_max
           && std::ranges::none_of(producers, &model::producer_id::is_nil, id)
           && std::ranges::adjacent_find(
                producers,
                [](const auto& one, const auto& next) {
                    return !one.canonical_less(next);
                },
                id)
                == producers.end();
}
template<>
struct layout<expire_producers> final {
    static constexpr auto kind = command_kind::expire_producers;
    static constexpr auto key = model::hash_domain::group;
    static constexpr std::size_t each = 24, least = 16 + each,
                                 most = 16 + command_producers_max * each;
    static bool holds(const expire_producers& of) noexcept {
        const bool closed = of.reason == expiry_reason::closed;
        return of.reason >= expiry_reason::idle
               && of.reason <= expiry_reason::memory
               && (closed ? of.producers.size() == 1 && of.idle == runtime::monotonic_duration{} : of.idle >= least_idle_time)
               && are_in_order(of.producers, &producer_at::producer)
               && std::ranges::all_of(
                 of.producers,
                 &model::producer_epoch::is_valid,
                 &producer_at::epoch);
    }
    static void write(codec::wire_writer& out, const expire_producers& of) {
        out.number(static_cast<std::uint16_t>(of.producers.size()))
          .number(static_cast<std::uint16_t>(of.reason))
          .zeros(4)
          .number(of.idle.nanoseconds());
        for (const auto& one : of.producers)
            out.id(one.producer).number(one.epoch.value());
    }
    static std::optional<expire_producers>
    read(codec::wire_reader& in, std::size_t end) {
        expire_producers of;
        const std::size_t stated = in.number<std::uint16_t>();
        of.reason = static_cast<expiry_reason>(in.number<std::uint16_t>());
        in.zeros(4);
        of.idle = runtime::monotonic_duration{in.number<std::uint64_t>()};
        of.producers.resize(
          listed<command_producers_max>(in, end, each, stated));
        for (auto& one : of.producers) {
            one.producer = in.id<model::producer_id>();
            one.epoch = epoch(in);
        }
        return of;
    }
};
template<>
struct layout<producers_active> final {
    static constexpr auto kind = command_kind::producers_active;
    static constexpr auto key = model::hash_domain::group;
    static constexpr std::size_t each = model::producer_id::width,
                                 least = 8 + each,
                                 most = 8 + command_producers_max * each;
    static bool holds(const producers_active& of) noexcept {
        return are_in_order(of.producers);
    }
    static void write(codec::wire_writer& out, const producers_active& of) {
        out.number(static_cast<std::uint16_t>(of.producers.size())).zeros(6);
        for (const auto& one : of.producers)
            out.id(one);
    }
    static std::optional<producers_active>
    read(codec::wire_reader& in, std::size_t end) {
        producers_active of;
        const std::size_t stated = in.number<std::uint16_t>();
        in.zeros(6);
        of.producers.resize(
          listed<command_producers_max>(in, end, each, stated));
        for (auto& one : of.producers)
            one = in.id<model::producer_id>();
        return of;
    }
};

using body_type = decltype(command::body);
template<typename... Bodies>
constexpr std::size_t
largest_body(std::type_identity<std::variant<Bodies...>>) noexcept {
    return std::max({layout<Bodies>::most...});
}
constexpr std::size_t command_bytes_max = command_header_bytes.value()
                                          + largest_body(
                                            std::type_identity<body_type>{});

template<typename... Bodies>
constexpr bool kinds_differ(std::type_identity<std::variant<Bodies...>>) {
    const std::array kinds{layout<Bodies>::kind...};
    for (std::size_t i = 0; i != kinds.size(); ++i)
        for (std::size_t j = 0; j != i; ++j)
            if (kinds[i] == kinds[j]) return false;
    return true;
}
static_assert(kinds_differ(std::type_identity<body_type>{}));

// Calls `with` with the layout of the kind; false for one that has none.
template<typename With, typename... Bodies>
bool with_layout(
  std::uint16_t kind,
  std::type_identity<std::variant<Bodies...>>,
  const With& with) noexcept {
    return (
      (static_cast<std::uint16_t>(layout<Bodies>::kind) == kind
       && (with(layout<Bodies>{}), true))
      || ...);
}
} // namespace

std::string_view to_string(command_kind kind) noexcept {
    using enum command_kind;
    switch (kind) {
    case vnode_bootstrap:
        return "vnode_bootstrap";
    case catalog_bootstrap:
        return "catalog_bootstrap";
    case tick:
        return "tick";
    case create_topic:
        return "create_topic";
    case seal_topic:
        return "seal_topic";
    case topic_sealed:
        return "topic_sealed";
    case delete_topic:
        return "delete_topic";
    case purge_topic:
        return "purge_topic";
    case alter_topic_policy:
        return "alter_topic_policy";
    case seal_range:
        return "seal_range";
    case delete_range:
        return "delete_range";
    case update_range_policy:
        return "update_range_policy";
    case open_segment:
        return "open_segment";
    case begin_roll:
        return "begin_roll";
    case fail_roll:
        return "fail_roll";
    case seal_segment:
        return "seal_segment";
    case expire_segments:
        return "expire_segments";
    case segments_deleted:
        return "segments_deleted";
    case trim_range:
        return "trim_range";
    case declare_lost:
        return "declare_lost";
    case init_producer:
        return "init_producer";
    case expire_producers:
        return "expire_producers";
    case producers_active:
        return "producers_active";
    }
    return "unknown";
}

command_kind kind_of(const command_body& of) noexcept {
    return std::visit(
      []<typename Body>(const Body&) { return layout<Body>::kind; }, of);
}

std::optional<std::uint64_t> key_hash_of(const command_body& of) noexcept {
    return std::visit(
      []<typename Body>(const Body& body) -> std::optional<std::uint64_t> {
          if constexpr (std::same_as<Body, create_topic>)
              return model::key_hash(model::name_key{body.tenant, body.name});
          else if constexpr (requires { body.topic; })
              return model::key_hash(body.topic);
          else if constexpr (requires { body.range; })
              return model::key_hash(body.range);
          else if constexpr (requires { body.producer; })
              return model::key_hash(body.producer);
          else
              return std::nullopt;
      },
      of);
}

codec::result<bytes::fragmented_buffer> encode_command(const command& of) {
    if (of.id.is_nil() || !of.proposed_at.is_valid())
        return codec::failure(
          at(errc::invalid_argument, command_field::header));
    std::array<char, command_bytes_max> raw;
    codec::wire_writer out{raw};
    const bool holds = std::visit(
      [&]<typename Body>(const Body& body) {
          using as = layout<Body>;
          if (!as::holds(body)) return false;
          out.number(static_cast<std::uint16_t>(as::kind))
            .number(command_version)
            .number(static_cast<std::uint16_t>(as::key))
            .zeros(2)
            .id(of.id)
            .number(of.proposed_at.nanoseconds())
            .number(of.wall_at.unix_nanoseconds());
          as::write(out, body);
          return true;
      },
      of.body);
    if (!holds)
        return codec::failure(at(errc::invalid_argument, command_field::body));
    auto encoded = bytes::fragmented_buffer::copy_of(
      std::span<const char>{raw}.first(out.size()));
    if (!encoded)
        return codec::failure(at(
          to_errc(encoded.error()).value_or(errc::resource_exhausted),
          command_field::header));
    return std::move(*encoded);
}

codec::result<command>
decode_command(const bytes::fragmented_buffer& encoded) noexcept {
    if (encoded.size() < command_header_bytes)
        return codec::failure(at(errc::malformed_data, command_field::header));
    std::array<char, command_bytes_max> raw;
    static_cast<void>(encoded.copy_prefix_to(raw));
    codec::wire_reader head{
      std::span<const char>{raw}.first(command_header_bytes.value()),
      context,
      static_cast<std::uint16_t>(command_field::header)};
    command made;
    std::optional<codec::error> refused;
    const auto kind = head.number<std::uint16_t>();
    const auto read = [&]<typename As>(As) {
        head.require(
          head.number<std::uint16_t>() == command_version,
          sizeof(std::uint16_t),
          errc::unsupported_format);
        head.require(
          head.number<std::uint16_t>() == static_cast<std::uint16_t>(As::key),
          sizeof(std::uint16_t));
        head.zeros(2);
        made.id = head.id<model::command_id>();
        made.proposed_at = model::served_time{head.number<std::uint64_t>()};
        head.require(made.proposed_at.is_valid(), sizeof(std::uint64_t));
        made.wall_at = runtime::wall_time{head.number<std::int64_t>()};
        if (const auto sound = head.outcome(); !sound) {
            refused = sound.error();
            return;
        }
        const auto size = encoded.size().value() - command_header_bytes.value();
        if (size < As::least || size > As::most) {
            refused = at(errc::malformed_data, command_field::body);
            return;
        }
        codec::wire_reader in{
          std::span<const char>{raw}.subspan(
            command_header_bytes.value(), size),
          context,
          static_cast<std::uint16_t>(command_field::body)};
        auto body = As::read(in, size);
        in.require(
          body.has_value() && in.size() == size && As::holds(*body), in.size());
        if (const auto sound = in.outcome(); !sound)
            refused = sound.error();
        else
            made.body = std::move(*body);
    };
    if (!with_layout(kind, std::type_identity<body_type>{}, read))
        return codec::failure(at(
          kind == 0 ? errc::malformed_data : errc::unsupported_format,
          command_field::header));
    if (refused) return codec::failure(*refused);
    return made;
}

bool stamp_command(
  bytes::fragmented_buffer& encoded, model::served_time proposed) noexcept {
    std::array<char, sizeof(std::uint64_t)> raw;
    codec::wire_writer{raw}.number(proposed.nanoseconds());
    return encoded.overwrite(byte_count{proposed_at_offset}, raw);
}

} // namespace kwaque::metadata
