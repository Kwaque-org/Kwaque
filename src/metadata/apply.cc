#include "src/metadata/apply.h"

#include "src/codec/wire.h"
#include "src/metadata/apply_producer.h"
#include "src/metadata/apply_range.h"
#include "src/metadata/apply_topic.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string_view>
#include <variant>

namespace kwaque::metadata {
namespace {
template<typename Body>
concept makes_group = requires(const Body& body) {
    { group_of(body) } -> std::same_as<model::group_id>;
    group_identity{body.identity};
};

// What is asked of every command, whatever it does.
std::optional<command_defect>
defect_of(const group_objects& of, const command& what) noexcept {
    return std::visit(
      [&]<typename Body>(const Body& body) -> std::optional<command_defect> {
          if constexpr (makes_group<Body>) {
              if (group_of(body) != of.group)
                  return command_defect::foreign_group;
              if (of.self) return command_defect::out_of_place;
          } else if (!of.self)
              return command_defect::out_of_place;
          if (
            !what.proposed_at.is_valid()
            || (of.self && what.proposed_at <= of.self->last_proposed_at))
              return command_defect::stale_stamp;
          return std::nullopt;
      },
      what.body);
}
} // namespace

namespace {
void put(std::span<std::uint8_t, 8> into, std::uint64_t number) noexcept {
    for (std::size_t i = 0; i != into.size(); ++i)
        into[i] = static_cast<std::uint8_t>(number >> (8 * i));
}
std::uint64_t get(std::span<const std::uint8_t, 8> from) noexcept {
    std::uint64_t made = 0;
    for (std::size_t i = from.size(); i-- != 0;)
        made = made << 8U | from[i];
    return made;
}
} // namespace

command_answer command_answer::with(
  model::metadata_result result, std::uint64_t number) noexcept {
    command_answer made{.result = result};
    put(std::span{made.value}.first<8>(), number);
    return made;
}
command_answer command_answer::with(
  model::metadata_result result, const model::topic_id& topic) noexcept {
    command_answer made{.result = result};
    std::ranges::copy(topic.bytes(), made.value.begin());
    return made;
}
command_answer command_answer::with(
  producer_init how,
  model::producer_epoch now,
  model::producer_epoch last) noexcept {
    auto made = with(model::metadata_result::applied, now.value());
    put(std::span{made.value}.subspan<8, 8>(), last.value());
    made.value[16] = static_cast<std::uint8_t>(how);
    return made;
}
command_answer
command_answer::exhausted(byte_count needed, byte_count left) noexcept {
    auto made = with(
      model::metadata_result::metadata_exhausted, needed.value());
    put(std::span{made.value}.subspan<8, 8>(), left.value());
    return made;
}
command_answer command_answer::invalid(
  model::policy_field field, std::uint64_t most) noexcept {
    auto made = with(
      model::metadata_result::invalid_policy,
      static_cast<std::uint64_t>(field));
    put(std::span{made.value}.subspan<8, 8>(), most);
    return made;
}
std::uint64_t command_answer::number() const noexcept {
    return get(std::span{value}.first<8>());
}
std::uint64_t command_answer::left() const noexcept {
    return get(std::span{value}.subspan<8, 8>());
}
producer_init command_answer::init() const noexcept {
    return static_cast<producer_init>(value[16]);
}
model::producer_epoch command_answer::last_epoch() const noexcept {
    return model::producer_epoch::make(left()).value_or(
      model::producer_epoch{});
}
model::topic_id command_answer::topic() const noexcept {
    return model::topic_id::make(
             std::span{value}.first<model::topic_id::width>())
      .value_or(model::topic_id{});
}

std::string_view to_string(command_defect why) noexcept {
    switch (why) {
    case command_defect::unknown:
        return "this build does not know";
    case command_defect::malformed:
        return "is not of its kind's bytes";
    case command_defect::foreign_group:
        return "is another group's";
    case command_defect::stale_stamp:
        return "is stamped no later than the one before it";
    case command_defect::out_of_place:
        return "makes its group again, or is there before its group was made";
    case command_defect::taken_identity:
        return "gives a new object the identity of another";
    }
    return "no broker proposes";
}

std::optional<command_answer> name_answer(
  const group_objects& of,
  const model::name_key& name,
  const model::command_id& request) noexcept {
    const auto* holder = of.names.find(name);
    if (!holder) return std::nullopt;
    return holder->creating_command == request
             ? command_answer::with(
                 model::metadata_result::same_request, holder->id)
             : command_answer::with(
                 model::metadata_result::name_taken, std::uint64_t{0});
}

namespace {
// What the command's topic or range has of `ahead`. Only an alteration adds to
// that: a range takes no policy but its topic's own, and what else is done to
// it can only end some of it.
planned_load ahead_of(const group_objects& of, const command& what) noexcept {
    return std::visit(
      [&]<typename Body>(const Body& body) -> planned_load {
          if constexpr (std::same_as<Body, alter_topic_policy>)
              return of.ahead_of(body.topic);
          else if constexpr (detail::of_a_range<Body>)
              return of.ahead == planned_load{} ? planned_load{}
                                                : of.ahead_of(body.range);
          else
              return {};
      },
      what.body);
}
} // namespace

command_growth growth(const group_objects& of, const command& what) noexcept {
    return std::visit(
      [&]<typename Body>(const Body& body) -> command_growth {
          // A group is charged for itself, and its time is a part of it.
          if constexpr (makes_group<Body> || std::same_as<Body, tick>)
              return {};
          else {
              const auto most = detail::growth(of, body);
              return {
                .most = most,
                .grows = traits_of(kind_of(what.body)).grows,
                .makes_producer = std::same_as<Body, init_producer>
                                  && most != byte_count{}};
          }
      },
      what.body);
}

command_verdict judge(const group_objects& of, const command& what) noexcept {
    if (const auto defect = defect_of(of, what))
        return std::unexpected(*defect);
    return std::visit(
      [&]<typename Body>(const Body& body) -> command_verdict {
          if constexpr (makes_group<Body> || std::same_as<Body, tick>)
              return command_answer{};
          else
              return detail::judge(of, what, body);
      },
      what.body);
}

bool changes(const group_objects& of, const command& what) noexcept {
    return std::visit(
      [&]<typename Body>(const Body& body) {
          if constexpr (std::same_as<Body, create_topic>)
              return true;
          else if constexpr (detail::of_a_range<Body>)
              return detail::look(of, body, what.proposed_at).goes;
          else if constexpr (detail::of_producers<Body>)
              return detail::changes(of, what, body);
          else if constexpr (std::same_as<Body, alter_topic_policy>)
              return detail::goes(of, what, body);
          else if constexpr (requires { body.topic; })
              return detail::goes(of, kind_of(what.body), body.topic);
          else
              return true;
      },
      what.body);
}

command_verdict apply(
  group_objects& of,
  model::log_index at,
  const command& what,
  std::optional<decision>* decided) noexcept {
    const auto judged = judge(of, what);
    if (!judged) return judged;
    if (of.self) of.self->last_proposed_at = what.proposed_at;
    if (judged->result != model::metadata_result::applied) return judged;
    const auto before = ahead_of(of, what);
    std::visit(
      [&]<typename Body>(const Body& body) {
          if constexpr (makes_group<Body>)
              of.self = group_state{body.identity, what.proposed_at};
          else if constexpr (requires {
                                 {
                                     detail::apply(of, at, what, body)
                                 } -> std::same_as<std::optional<decision>>;
                             }) {
              auto made = detail::apply(of, at, what, body);
              if (decided) *decided = made;
          } else if constexpr (!std::same_as<Body, tick>)
              detail::apply(of, at, what, body);
      },
      what.body);
    const auto now = ahead_of(of, what);
    of.ahead += now;
    of.ahead -= before;
    return judged;
}

} // namespace kwaque::metadata
