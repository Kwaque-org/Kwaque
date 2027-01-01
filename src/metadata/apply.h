#pragma once

#include "src/base/units.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/position.h"
#include "src/model/topic_policy.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <string_view>

namespace kwaque::metadata {

inline constexpr std::size_t command_value_bytes = 32;
// What an init_producer that is applied did: only one that was bumped has an
// epoch before it that something may still be written under.
enum class producer_init : std::uint8_t {
    made = 1,
    bumped = 2,
    // Its first copy was applied, and its answer lost.
    repeated = 3,
};
// What a command answers, on every replica alike and at a replay as when it was
// committed.
struct command_answer final {
    model::metadata_result result{model::metadata_result::applied};
    // What the result carries, as its registry entry says; else zeros.
    std::array<std::uint8_t, command_value_bytes> value{};
    bool operator==(const command_answer&) const = default;

    // A number, or an identity, that it carries.
    [[nodiscard]] static command_answer
    with(model::metadata_result, std::uint64_t number) noexcept;
    [[nodiscard]] static command_answer
    with(model::metadata_result, const model::topic_id&) noexcept;
    // A producer's epoch, and the one that was given up for it if any was
    // named.
    [[nodiscard]] static command_answer with(
      producer_init,
      model::producer_epoch now,
      model::producer_epoch last) noexcept;
    // Refused for what the state may hold.
    [[nodiscard]] static command_answer
    exhausted(byte_count needed, byte_count left) noexcept;
    // A policy that cannot be, for a field of which the others leave so much at
    // the most.
    [[nodiscard]] static command_answer
    invalid(model::policy_field, std::uint64_t most) noexcept;
    [[nodiscard]] std::uint64_t number() const noexcept;
    // Of either refusal: what was needed, or which field it is, is its number.
    [[nodiscard]] std::uint64_t left() const noexcept;
    [[nodiscard]] model::topic_id topic() const noexcept;
    // Of an init_producer that was applied; its number is the epoch.
    [[nodiscard]] producer_init init() const noexcept;
    [[nodiscard]] model::producer_epoch last_epoch() const noexcept;
};

// Why no proposer makes a command, whatever a client asked: the build that
// proposed it is wrong, or the one that reads it.
enum class command_defect : std::uint8_t {
    // Of a kind or a version that this build does not know.
    unknown,
    // Its bytes are not those of its kind.
    malformed,
    foreign_group,
    // Stamped no later than the command before it.
    stale_stamp,
    // A group is made once, and before anything else is done to it.
    out_of_place,
    // An identity is minted for one object alone.
    taken_identity
};
// To follow "a command that".
[[nodiscard]] std::string_view to_string(command_defect) noexcept;

using command_verdict = std::expected<command_answer, command_defect>;

// What a command may add at the most to what its group's objects take. What a
// walk keeps of them as they were is counted when it does, and no command is
// held back for want of room for that: most never need any.
struct command_growth final {
    byte_count most;
    // Whether to add is what it is for. One that ends or frees something, or
    // leaves all as it is, is never held back for want of room.
    bool grows{false};
    // Whether that is a producer, of which there is a bound.
    bool makes_producer{false};
};
[[nodiscard]] command_growth
growth(const group_objects&, const command& what) noexcept;

// What the command would answer if it were the group's next.
[[nodiscard]] command_verdict
judge(const group_objects&, const command& what) noexcept;
// Whether a command that would be applied has anything to do. One that finds
// its work done has not: the answer is that of the state, and final.
[[nodiscard]] bool changes(const group_objects&, const command& what) noexcept;

// What a request for a topic of that name is answered where there is one: with
// the topic, if this is the request that made it.
[[nodiscard]] std::optional<command_answer> name_answer(
  const group_objects&,
  const model::name_key&,
  const model::command_id& request) noexcept;

// What a request to alter the policy of a topic is answered, whatever the
// policy, or nothing where it is to be applied: by the version that it was made
// over. One of the last requests is answered as it was. One that is not known
// any more did nothing now, and may have before if whose change it was that
// raised the version that it names is not known either.
[[nodiscard]] std::optional<command_answer> alter_answer(
  const group_objects&,
  const model::command_id& request,
  const model::topic_id&,
  model::policy_version expected) noexcept;

// Why a command that was applied took something away, or ended a segment that
// could have gone on.
enum class decision_reason : std::uint8_t {
    retention_time,
    retention_bytes,
    retention_time_and_bytes,
    // Somebody asked for it, in words that the state keeps.
    operator_request,
    // Of producers.
    idle,
    memory,
    // Of segments.
    idle_age,
    admin,
    policy,
    device_low,
    device_stalled,
};
// What it decided, for whoever is to be told. It may be lost: what the state
// keeps of it is not. Producers are told of by the pass that removes them, all
// that it did at once, and one that its client closes is no decision.
struct decision final {
    command_kind kind{};
    decision_reason reason{};
    // Nil where it is of producers.
    model::range_id range;
    // Segments or producers.
    std::uint64_t items{0};
    byte_count bytes;
    // The offsets that it was about.
    model::range_logical_end from, to;
    bool operator==(const decision&) const = default;
};

// Judges the command, the one at `at` of the group's log, and does what it
// says; `decided` may be null. One that is refused moves nothing but the
// group's time, and one with a defect nothing.
command_verdict apply(
  group_objects&,
  model::log_index at,
  const command& what,
  std::optional<decision>* decided) noexcept;

} // namespace kwaque::metadata
