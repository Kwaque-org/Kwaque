#include "src/broker/metadata_event.h"

#include "src/broker/identity_text.h"
#include "src/broker/topic_defaults.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/model/outcome.h"
#include "src/model/topic_policy.h"
#include "src/observability/event.h"
#include "src/raft/journal_types.h"

#include <fmt/format.h>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>

namespace kwaque::broker {
namespace {
using observability::event_field_key;
using observability::event_field_value;
using text = observability::event_public_text;

text text_of(metadata::command_kind kind) noexcept {
    switch (kind) {
    case metadata::command_kind::trim_range:
        return text::operation_trim_range;
    case metadata::command_kind::declare_lost:
        return text::operation_declare_lost;
    case metadata::command_kind::expire_producers:
        return text::operation_expire_producers;
    case metadata::command_kind::begin_roll:
        return text::operation_begin_roll;
    case metadata::command_kind::create_topic:
        return text::operation_create_topic;
    case metadata::command_kind::seal_topic:
        return text::operation_seal_topic;
    case metadata::command_kind::topic_sealed:
        return text::operation_topic_sealed;
    case metadata::command_kind::delete_topic:
        return text::operation_delete_topic;
    case metadata::command_kind::purge_topic:
        return text::operation_purge_topic;
    case metadata::command_kind::alter_topic_policy:
        return text::operation_alter_topic_policy;
    case metadata::command_kind::seal_range:
        return text::operation_seal_range;
    case metadata::command_kind::delete_range:
        return text::operation_delete_range;
    case metadata::command_kind::update_range_policy:
        return text::operation_update_range_policy;
    default:
        return text::operation_expire_segments;
    }
}
// Those that such a command is answered with in its log.
text text_of(model::metadata_result result) noexcept {
    using enum model::metadata_result;
    switch (result) {
    case applied:
        return text::outcome_applied;
    case stale_epoch:
        return text::outcome_stale_epoch;
    case name_taken:
        return text::outcome_name_taken;
    case not_found:
        return text::outcome_not_found;
    case outcome_unknown:
        return text::outcome_outcome_unknown;
    default:
        return text::outcome_illegal_transition;
    }
}
text text_of(metadata::decision_reason why) noexcept {
    using enum metadata::decision_reason;
    switch (why) {
    case retention_time:
        return text::reason_retention_time;
    case retention_bytes:
        return text::reason_retention_bytes;
    case retention_time_and_bytes:
        return text::reason_retention_time_and_bytes;
    case operator_request:
        break;
    case idle:
        return text::reason_idle;
    case memory:
        return text::reason_memory;
    case idle_age:
        return text::reason_idle_age;
    case admin:
        return text::reason_admin;
    case policy:
        return text::reason_policy;
    case device_low:
        return text::reason_device_low;
    case device_stalled:
        return text::reason_device_stalled;
    }
    return text::reason_operator_request;
}
// Adds what an event has, a field at a time.
class writer final {
public:
    explicit writer(metadata_event& into) noexcept
      : into_(into) {}
    void add(event_field_key key, event_field_value value) noexcept {
        into_.all[into_.count++] = {.key = key, .value = value};
    }
    void add(event_field_key key, text of) noexcept {
        if (const auto known = observability::event_text::make(of))
            add(key, event_field_value::from_text(*known));
    }
    void add(event_field_key key, std::uint64_t number) noexcept {
        add(key, event_field_value::from_unsigned(number));
    }
    // Whether it is one: a nil one is none.
    template<typename Id>
    requires requires(const Id& id) { id.is_nil(); }
    bool add(event_field_key key, const Id& id) noexcept {
        const auto known = observability::event_object_id::make(id.bytes());
        if (known) add(key, event_field_value::from_object_id(*known));
        return known.has_value();
    }

private:
    metadata_event& into_;
};
} // namespace

metadata_event
event_of(raft::log_index at, const metadata::decision& of) noexcept {
    using metadata::command_kind;
    metadata_event made{
      .severity = of.kind == command_kind::declare_lost
                    ? observability::event_severity::warning
                    : observability::event_severity::info,
      .all = {}};
    writer into{made};
    into.add(event_field_key::operation, text_of(of.kind));
    into.add(event_field_key::reason, text_of(of.reason));
    into.add(event_field_key::items, of.items);
    if (at.value() != 0) into.add(event_field_key::occurrence, at.value());
    // Producers are of no range.
    if (!into.add(event_field_key::range_id, of.range)) return made;
    into.add(event_field_key::expected, of.from.value());
    into.add(event_field_key::actual, of.to.value());
    // What a segment holds is known with its seal.
    if (of.kind != command_kind::begin_roll)
        into.add(event_field_key::bytes, of.bytes.value());
    return made;
}

metadata_event event_of(const metadata::applied_command& of) noexcept {
    metadata_event made{
      .severity = observability::event_severity::info, .all = {}};
    writer into{made};
    into.add(
      event_field_key::operation, text_of(metadata::kind_of(of.what.body)));
    into.add(event_field_key::outcome, text_of(of.answer.result));
    into.add(event_field_key::topic_id, of.topic);
    into.add(event_field_key::vnode, std::uint64_t{of.group.number});
    into.add(event_field_key::occurrence, of.at.value());
    std::visit(
      [&](const auto& body) {
          if constexpr (requires { body.range; })
              into.add(event_field_key::range_id, body.range);
          if constexpr (requires { body.expected; })
              if (
                of.answer.result == model::metadata_result::stale_epoch
                || of.answer.result
                     == model::metadata_result::outcome_unknown) {
                  into.add(event_field_key::expected, body.expected.value());
                  into.add(event_field_key::actual, of.answer.number());
              }
      },
      of.what.body);
    return made;
}

std::optional<std::string> line_of(const metadata::applied_command& of) {
    using metadata::command_kind;
    if (of.answer.result != model::metadata_result::applied)
        return std::nullopt;
    const auto what = [&]() -> std::string_view {
        switch (metadata::kind_of(of.what.body)) {
        case command_kind::create_topic:
            return "metadata_topic_made";
        case command_kind::seal_topic:
            return "metadata_topic_sealing";
        case command_kind::topic_sealed:
            return "metadata_topic_sealed";
        case command_kind::delete_topic:
            return "metadata_topic_deleted";
        case command_kind::alter_topic_policy:
            return "metadata_topic_altered";
        case command_kind::purge_topic:
            // The last of its commands, where it takes several.
            return of.answer.number() == 0 ? "metadata_topic_purged" : "";
        default:
            return "";
        }
    }();
    if (what.empty()) return std::nullopt;
    auto line = fmt::format(
      "{} vnode={} index={} topic={} name={:?}",
      what,
      of.group.number,
      of.at.value(),
      identity_text(of.topic.bytes()),
      of.name);
    // Of a policy what somebody named, or what became other than it was, with
    // the fields among those that nobody named and that made way.
    const auto say = [&line](
                       const model::topic_policy_values* before,
                       const model::topic_policy_values& now) {
        for (std::size_t i = 0; i != model::policy_field_count; ++i) {
            const auto field = static_cast<model::policy_field>(i);
            const auto value = [&](const model::topic_policy_values& one) {
                return stated(field, one).second
                       + (one.set.contains(field) ? "" : "(default)");
            };
            const auto name = stated(field, now).first;
            if (!before && now.set.contains(field))
                line += fmt::format(" {}={}", name, value(now));
            else if (before && value(*before) != value(now))
                line += fmt::format(
                  " {}={}->{}", name, value(*before), value(now));
        }
    };
    std::visit(
      [&]<typename Body>(const Body& body) {
          if constexpr (std::is_same_v<Body, metadata::create_topic>)
              say(nullptr, body.policy.values());
          if constexpr (std::is_same_v<Body, metadata::alter_topic_policy>) {
              line += fmt::format(" policy_version={}", of.answer.number());
              if (of.before) say(&of.before->values(), body.policy.values());
          }
          if constexpr (requires { body.note; })
              line += fmt::format(
                " request={} operator={:?} reason={:?}",
                identity_text(of.what.id.bytes()),
                body.note.by,
                body.note.reason);
      },
      of.what.body);
    return line;
}

} // namespace kwaque::broker
