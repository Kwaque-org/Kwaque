#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/error.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_manifest.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/runtime/time.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace kwaque::metadata {

enum class command_kind : std::uint16_t {
    vnode_bootstrap = 1,
    catalog_bootstrap = 2,
    tick = 3,
    create_topic = 20,
    seal_topic = 22,
    topic_sealed = 24,
    delete_topic = 25,
    purge_topic = 27,
    alter_topic_policy = 28,
    seal_range = 41,
    delete_range = 43,
    update_range_policy = 45,
    open_segment = 46,
    begin_roll = 47,
    fail_roll = 48,
    seal_segment = 49,
    expire_segments = 51,
    segments_deleted = 52,
    trim_range = 53,
    declare_lost = 54,
    init_producer = 60,
    expire_producers = 61,
    producers_active = 62
};

// What a command is found by: the vnode of that key's hash is its group, but
// for one of the group itself.
enum class command_key : std::uint8_t { group, name, topic, range, producer };
struct command_traits final {
    command_kind kind;
    command_key key;
    // Whether a client asks for it, by a request ID of its own: the others are
    // steps of what the broker does for one.
    bool of_client;
    // Whether it makes the state more. Only such a one is refused for memory
    // and waits where the journal is short of files; what ends something or
    // frees it has to go on, since it alone makes room.
    bool grows;
};
inline constexpr std::array command_table{
  command_traits{
    command_kind::vnode_bootstrap, command_key::group, false, false},
  command_traits{
    command_kind::catalog_bootstrap, command_key::group, false, false},
  command_traits{command_kind::tick, command_key::group, false, false},
  command_traits{command_kind::create_topic, command_key::name, true, true},
  command_traits{command_kind::seal_topic, command_key::topic, true, false},
  command_traits{command_kind::topic_sealed, command_key::topic, false, false},
  command_traits{command_kind::delete_topic, command_key::topic, true, false},
  command_traits{command_kind::purge_topic, command_key::topic, false, false},
  command_traits{
    command_kind::alter_topic_policy, command_key::topic, true, false},
  command_traits{command_kind::seal_range, command_key::range, false, false},
  command_traits{command_kind::delete_range, command_key::range, false, false},
  command_traits{
    command_kind::update_range_policy, command_key::range, false, false},
  command_traits{command_kind::open_segment, command_key::range, false, true},
  command_traits{command_kind::begin_roll, command_key::range, false, true},
  command_traits{command_kind::fail_roll, command_key::range, false, false},
  command_traits{command_kind::seal_segment, command_key::range, false, false},
  command_traits{
    command_kind::expire_segments, command_key::range, false, false},
  command_traits{
    command_kind::segments_deleted, command_key::range, false, false},
  command_traits{command_kind::trim_range, command_key::range, true, false},
  command_traits{command_kind::declare_lost, command_key::range, true, false},
  command_traits{
    command_kind::init_producer, command_key::producer, false, true},
  command_traits{
    command_kind::expire_producers, command_key::group, false, false},
  command_traits{
    command_kind::producers_active, command_key::group, false, false},
};
[[nodiscard]] constexpr const command_traits&
traits_of(command_kind kind) noexcept {
    return *std::ranges::find(command_table, kind, &command_traits::kind);
}

// Makes the group, before every other command of it.
struct vnode_bootstrap final {
    std::uint32_t vnode{0};
    vnode_identity identity;
    bool operator==(const vnode_bootstrap&) const = default;
};
struct catalog_bootstrap final {
    std::uint32_t shard{0};
    catalog_identity identity;
    bool operator==(const catalog_bootstrap&) const = default;
};
// Keeps the time that its shard has served, where no other command does.
struct tick final {
    bool operator==(const tick&) const = default;
};

// Why a client asked for a change, and who, in its own words. They are durable
// with the change, and nothing is decided by them.
struct command_note final {
    std::string reason;
    std::string by;
    bool operator==(const command_note&) const = default;
};

// Makes a topic, its name and its first range at once, over the whole keyspace
// and with no segment. Whoever proposes it mints both identities so that they
// lie in the vnode of the name.
struct create_topic final {
    model::topic_id topic;
    model::tenant_id tenant;
    model::topic_name name;
    model::range_id first_range;
    // The policy of its first version, whole.
    model::topic_policy policy;
    command_note note;
    bool operator==(const create_topic&) const = default;
};
// Ends a topic's appends: its ranges are to be sealed. What becomes of it is
// told by topic_sealed, once every one of them is.
struct seal_topic final {
    model::topic_id topic;
    model::topic_epoch expected;
    command_note note;
    bool operator==(const seal_topic&) const = default;
};
struct topic_sealed final {
    model::topic_id topic;
    bool operator==(const topic_sealed&) const = default;
};
// Frees a topic's name: its ranges are to be deleted. Nothing of it is left
// once purge_topic, proposed when they are gone, has removed the last of its
// rows.
struct delete_topic final {
    model::topic_id topic;
    model::topic_epoch expected;
    command_note note;
    bool operator==(const delete_topic&) const = default;
};
// Removes this many of the topic's rows of ranges at the most, so that no
// command takes long, and the topic with the last.
inline constexpr std::size_t purged_rows_max = 1024;
struct purge_topic final {
    model::topic_id topic;
    bool operator==(const purge_topic&) const = default;
};

// Gives a topic the policy that a client's request came to over the one of the
// version that it names, whole. The topic's ranges take it one by one after
// that, by update_range_policy.
struct alter_topic_policy final {
    model::topic_id topic;
    model::policy_version expected;
    model::topic_policy policy;
    command_note note;
    bool operator==(const alter_topic_policy&) const = default;
};
// Gives a range its topic's policy of that version, unless it has that or a
// later one, or its topic has: what overtakes another leaves it nothing to do.
struct update_range_policy final {
    model::range_id range;
    model::policy_version version;
    model::topic_policy policy;
    bool operator==(const update_range_policy&) const = default;
};

// Ends a range's appends: it takes no other segment, and is sealed once the end
// of the one that it has is fixed.
enum class range_seal_reason : std::uint16_t {
    topic = 1,
    split = 2,
    merge = 3
};
struct seal_range final {
    model::range_id range;
    range_seal_reason reason{range_seal_reason::topic};
    bool operator==(const seal_range&) const = default;
};
// Has a range go, which is sealed first if it was not: all that it holds is
// past its start from then on, and it is gone with the last of it.
struct delete_range final {
    model::range_id range;
    bool operator==(const delete_range&) const = default;
};

// How much a segment takes and for how long, drawn a little below what its
// range's policy says, so that those opened together do not end together.
struct segment_limits final {
    byte_count maximum_data;
    runtime::monotonic_duration maximum_lifetime;
    std::uint8_t retry_depth{0};
    bool operator==(const segment_limits&) const = default;
};
// Gives a range that has none a segment to append to, from its end on.
enum class open_reason : std::uint8_t {
    first = 1,
    // Those before it ended with no successor: nobody wrote for long, or a
    // failure or a start found their end.
    idle = 2,
    found = 3,
};
struct open_segment final {
    model::range_id range;
    model::segment_id segment;
    model::segment_generation generation;
    model::range_logical_end origin;
    segment_limits limits;
    open_reason reason{open_reason::first};
    bool operator==(const open_segment&) const = default;
};
// Ends the segment that takes a range's appends at `cut`, and gives the range
// another from there on. Until all that was accepted before the cut is durable
// the end may still fall, by fail_roll, and the successor goes with that.
struct begin_roll final {
    model::range_id range;
    model::segment_id active;
    model::segment_generation active_generation;
    model::range_logical_end cut;
    model::segment_id successor;
    model::segment_generation successor_generation;
    segment_limits limits;
    // Neither recovered nor failed: such a one has no successor that waits for
    // it.
    end_reasons reasons;
    bool operator==(const begin_roll&) const = default;
};
// Ends a segment where its records were found to be durable, for good. If a
// roll had ended it, its successor holds nothing that was acknowledged, and
// goes; but one that names no successor found all of it durable, up to the cut,
// and leaves the successor as it is.
enum class segment_failure : std::uint16_t {
    space = 1,
    own = 2,
    device = 3,
    io = 4,
    recovered = 5,
};
struct fail_roll final {
    model::range_id range;
    model::segment_id segment;
    // Nil for none.
    model::segment_id successor;
    model::range_logical_end end;
    segment_failure failure{segment_failure::own};
    bool operator==(const fail_roll&) const = default;
};
// A segment's file is sealed. That comes whenever it does, and says the rest of
// a segment whose end was fixed before; or it ends the one that takes appends,
// with no successor, for the reasons that it gives.
struct seal_segment final {
    model::range_id range;
    model::segment_id segment;
    model::segment_generation generation;
    model::range_logical_end begin, end;
    segment_facts facts;
    end_reasons reasons;
    bool operator==(const seal_segment&) const = default;
};

// Raises a range's start as far as its policy lets it at the time that the
// command was proposed: to the end of the last segment that goes.
struct expire_segments final {
    model::range_id range;
    model::range_logical_end start;
    bool operator==(const expire_segments&) const = default;
};
// Raises it because somebody asked for that, wherever it then lies. The
// proposer holds it to what is committed, which nothing brings back below it.
struct trim_range final {
    model::range_id range;
    model::range_logical_end before;
    command_note note;
    bool operator==(const trim_range&) const = default;
};
// Lets go of the rows up to there, whose files are gone or known to be going.
struct segments_deleted final {
    model::range_id range;
    model::range_logical_end through;
    bool operator==(const segments_deleted&) const = default;
};
// Has segments be read no more, since what held them will not come back: all of
// those named, or none. One that takes appends is not lost before the end of
// the one that it followed is settled, or together with that.
struct lost_segment final {
    model::range_logical_end begin;
    model::segment_id segment;
    bool operator==(const lost_segment&) const = default;
};
inline constexpr std::size_t lost_segments_max = 256;
struct declare_lost final {
    model::range_id range;
    command_note note;
    // By where they begin.
    std::vector<lost_segment> segments;
    bool operator==(const declare_lost&) const = default;
};
// How many offsets a segment may have given at the most. Nobody can say any
// more where one ended that took appends as it was lost, so it ends that far
// from where it began, and what follows is above all that was acknowledged: a
// compressed batch gives a dozen for each of its bytes, and no segment has 2^40
// of those. A constant of the commands' first version.
inline constexpr std::uint64_t segment_offsets_max = std::uint64_t{1} << 48U;

// Has a producer append under a new epoch, which fences the one before. One
// that is made is proposed once: a late copy would make it again after it is
// gone.
struct init_producer final {
    model::producer_id producer;
    model::tenant_id tenant;
    // The epoch that whoever asks has; not valid if it says none.
    model::producer_epoch expected;
    // Its identity was minted for this command.
    bool fresh{false};
    bool operator==(const init_producer&) const = default;
};
// Of producers of one group, by their identities.
struct producer_at final {
    model::producer_id producer;
    model::producer_epoch epoch;
    bool operator==(const producer_at&) const = default;
};
inline constexpr std::size_t command_producers_max = 512;
enum class expiry_reason : std::uint16_t {
    idle = 1,
    // By the client whose it was.
    closed = 2,
    // To make room for others.
    memory = 3,
};
inline constexpr runtime::monotonic_duration least_idle_time{60'000'000'000};
// Removes those that still have that epoch and were not in use for so long.
struct expire_producers final {
    expiry_reason reason{expiry_reason::idle};
    // None for one that is closed.
    runtime::monotonic_duration idle;
    std::vector<producer_at> producers;
    bool operator==(const expire_producers&) const = default;
};
// Says that they are in use.
struct producers_active final {
    std::vector<model::producer_id> producers;
    bool operator==(const producers_active&) const = default;
};

// An entry of a group's log. What it does depends on it and on the group's
// state alone, so it carries whatever a clock, chance or the configuration
// decided.
using command_body = std::variant<
  vnode_bootstrap,
  catalog_bootstrap,
  tick,
  create_topic,
  seal_topic,
  topic_sealed,
  delete_topic,
  purge_topic,
  alter_topic_policy,
  seal_range,
  delete_range,
  update_range_policy,
  open_segment,
  begin_roll,
  fail_roll,
  seal_segment,
  expire_segments,
  segments_deleted,
  trim_range,
  declare_lost,
  init_producer,
  expire_producers,
  producers_active>;
struct command final {
    model::command_id id;
    // Above that of the command before it in its group, and what every age is
    // counted from.
    model::served_time proposed_at;
    // The date by its proposer's clock, which may be wrong: told to people, and
    // no rule reads it.
    runtime::wall_time wall_at;
    command_body body;
    bool operator==(const command&) const = default;
};

[[nodiscard]] command_kind kind_of(const command_body&) noexcept;
[[nodiscard]] std::string_view to_string(command_kind) noexcept;
// Of the key that places the command, or nothing where it is of the group
// itself.
[[nodiscard]] std::optional<std::uint64_t>
key_hash_of(const command_body&) noexcept;

// The group that the bootstrap makes.
[[nodiscard]] constexpr model::group_id
group_of(const vnode_bootstrap& of) noexcept {
    return {model::group_kind::vnode, of.vnode};
}
[[nodiscard]] constexpr model::group_id
group_of(const catalog_bootstrap& of) noexcept {
    return {model::group_kind::shard_catalog, of.shard};
}

inline constexpr byte_count command_header_bytes{40};
[[nodiscard]] codec::result<bytes::fragmented_buffer>
encode_command(const command&);
// One of a kind or a version this build does not know is unsupported_format.
[[nodiscard]] codec::result<command>
decode_command(const bytes::fragmented_buffer& encoded) noexcept;

// Writes `at` into a command nothing else shares, whose proposer cannot know
// it: it is decided as the command takes its place in the log.
[[nodiscard]] bool stamp_command(
  bytes::fragmented_buffer& encoded, model::served_time at) noexcept;

} // namespace kwaque::metadata
