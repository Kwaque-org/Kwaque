#pragma once

#include "src/base/units.h"
#include "src/codec/error.h"
#include "src/codec/wire.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/range_descriptor.h"
#include "src/model/served_time.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

namespace kwaque::metadata {

// The order of a group's objects of one class: that of their keys' octets.
struct canonical_order {
    template<typename Key>
    [[nodiscard]] bool
    operator()(const Key& one, const Key& other) const noexcept {
        return one.canonical_less(other);
    }
};

// The commands that a client changes a topic by, as an answer kept of one
// states them.
enum class topic_change : std::uint16_t {
    sealed = 22,
    deleted = 25,
    altered = 28,
};
// What a client's command was answered, kept by the topic that it changed so
// that a retry of it is answered the same and changes nothing.
struct topic_answer final {
    model::command_id command;
    topic_change change;
    // The topic's, once it was applied.
    model::topic_epoch epoch;
    // Of the policy that an alteration made; none is not valid.
    model::policy_version version;
    bool operator==(const topic_answer&) const = default;
};
// The newest of them. Whoever retries later than that is told that it is not
// known any more.
inline constexpr std::size_t topic_answers_max = 4;

struct topic final {
    model::topic_id id;
    model::tenant_id tenant;
    model::topic_name name;
    // A creation of a name that this topic has is answered with the topic, if
    // it is the same request.
    model::command_id creating_command;
    model::topic_epoch epoch;
    model::served_time created_at;
    // When its state last changed.
    model::served_time changed_at;
    model::policy_version policy_version;
    model::topic_policy policy;
    // The largest maximum that a policy of the topic ever had: what its
    // segments may hold a batch of.
    byte_count largest_batch;
    model::topic_state state{model::topic_state::active};
    // Oldest first.
    std::vector<topic_answer> answers;

    [[nodiscard]] model::name_key key() const& noexcept {
        return {tenant, name};
    }
    bool operator==(const topic&) const = default;
};

// One of a topic's ranges, where the topic is: what its route and its lineage
// are made of. The range itself lies where its own identity places it.
struct topic_range_key final {
    model::topic_id topic;
    model::range_id range;
    [[nodiscard]] bool
    canonical_less(const topic_range_key& other) const noexcept {
        return topic == other.topic ? range.canonical_less(other.range)
                                    : topic.canonical_less(other.topic);
    }
    bool operator==(const topic_range_key&) const = default;
};
struct topic_range final {
    model::range_place place;
    model::range_routing_epoch routing_epoch;
    // When the commands that made it and that retired it were proposed; the
    // second is not valid while it is a leaf.
    model::served_time created_at;
    model::served_time retired_at;

    [[nodiscard]] topic_range_key key() const noexcept {
        return {place.topic, place.range};
    }
    bool operator==(const topic_range&) const = default;
};
[[nodiscard]] bool is_valid(const topic_range&) noexcept;
// What a snapshot's reader asks of a topic by itself.
[[nodiscard]] bool is_valid(const topic&) noexcept;

// Whether the rows of a topic that is not being deleted are one history, given
// in the order of their keys: each range that was retired is the parent of one
// split or merge that holds, whose children were made as it was retired, and
// the leaves cover the keyspace once.
[[nodiscard]] bool is_one_history(std::span<const topic_range* const> rows);

// Their encoding in a snapshot, and what they allocate beside themselves,
// charged: a topic of a name of so many bytes, that keeps so many answers.
inline constexpr byte_count topic_bytes_max{
  160 + (2 + model::topic_name_bytes_max + 7) / 8 * 8 + 40 * topic_answers_max};
[[nodiscard]] byte_count encoded_bytes(const topic&) noexcept;
[[nodiscard]] byte_count
topic_allocates(std::size_t name, std::size_t answers) noexcept;
[[nodiscard]] byte_count allocated_bytes(const topic&) noexcept;
void write(codec::wire_writer&, const topic&) noexcept;
// Each may throw what an allocation does.
[[nodiscard]] codec::result<topic> read_topic(std::span<const char> object);

inline constexpr byte_count topic_range_bytes{112};
[[nodiscard]] constexpr byte_count encoded_bytes(const topic_range&) noexcept {
    return topic_range_bytes;
}
[[nodiscard]] constexpr byte_count
allocated_bytes(const topic_range&) noexcept {
    return {};
}
void write(codec::wire_writer&, const topic_range&) noexcept;
[[nodiscard]] codec::result<topic_range>
  read_topic_range(std::span<const char, topic_range_bytes.value()>) noexcept;

} // namespace kwaque::metadata
