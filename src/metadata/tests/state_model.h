#pragma once

#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_examine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_topic.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"

#include <algorithm>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::metadata::testing {

// What a vnode's commands make of it, as a reader of the catalog would say it:
// plain maps, a few lines a command, and nothing of what the broker applies
// them with but the values themselves. It copies, so that what may have
// happened is several of them.
class state_model final {
public:
    struct by_octets final {
        template<typename Id>
        bool operator()(const Id& one, const Id& other) const noexcept {
            return std::ranges::lexicographical_compare(
              one.bytes(), other.bytes());
        }
    };
    struct kept_answer final {
        model::command_id request;
        topic_change change;
        std::uint64_t epoch;
        // Of an alteration, the version that it made.
        std::uint64_t version{0};
        bool operator==(const kept_answer&) const = default;
    };
    struct modelled_topic final {
        model::tenant_id tenant;
        std::string name;
        model::command_id creator;
        model::topic_policy policy;
        model::range_id range;
        std::uint64_t created, changed;
        model::topic_state state{model::topic_state::active};
        std::uint64_t epoch{1};
        // Whether a client's request ever sealed it.
        bool was_sealed{false};
        std::uint64_t version{1};
        // The largest batch that a policy of it ever allowed.
        std::uint64_t largest{0};
        std::vector<kept_answer> answers{};
        bool operator==(const modelled_topic&) const = default;
    };
    // One of a range's segments. The one that takes appends has no end yet.
    struct modelled_segment final {
        model::segment_id id;
        std::uint64_t generation, begin;
        segment_limits limits{};
        std::optional<std::uint64_t> end{};
        std::uint64_t ended{0};
        end_reasons reasons{};
        // Whether a roll ended it, so that a failure may still end it lower.
        bool may_fall{false};
        std::optional<segment_facts> sealed{};
        bool lost{false};
        bool operator==(const modelled_segment&) const = default;

        [[nodiscard]] std::uint64_t readable() const {
            return sealed && !lost ? sealed->data.value() : 0;
        }
    };
    // What a range says of records that left it, and of the policy that it had.
    struct modelled_record final {
        retention_action action;
        std::string reason, by;
        bool by_time{false}, by_bytes{false};
        std::uint64_t segments{0}, bytes{0}, from{0}, to{0};
        std::uint64_t since{0}, until{0};
        model::command_id command;
        std::uint64_t version{0};
        model::topic_policy_values policy{};
        bool operator==(const modelled_record&) const = default;
    };
    struct modelled_producer final {
        model::tenant_id tenant;
        std::uint64_t epoch{1}, last{0}, active{0};
        bool operator==(const modelled_producer&) const = default;
    };
    struct modelled_range final {
        model::topic_id topic;
        model::topic_policy policy;
        std::uint64_t created;
        model::range_state state{model::range_state::active};
        std::uint64_t epoch{1};
        bool deletion_asked{false};
        std::uint64_t ended{0};
        std::uint64_t begin{0}, end{0}, next{1};
        std::int64_t last_append{0};
        std::uint64_t version{1};
        // The oldest first.
        std::vector<modelled_segment> segments{};
        // The generation of the last that was let go.
        std::uint64_t released{0};
        // The one that something was last added to is the last.
        std::vector<modelled_record> records{};
        bool operator==(const modelled_range&) const = default;

        [[nodiscard]] modelled_segment* open() {
            return segments.empty() || segments.back().end ? nullptr
                                                           : &segments.back();
        }
        [[nodiscard]] const modelled_segment* open() const {
            return segments.empty() || segments.back().end ? nullptr
                                                           : &segments.back();
        }
    };

    state_model(std::uint32_t number, std::uint32_t ring)
      : number_(number)
      , ring_(ring) {}

    // Changes nothing where it is not `applied`, but for the time of the
    // newest command.
    command_verdict apply(const command&);

    // Each command by itself, at a time. Whether what it names lies in this
    // vnode is not asked.
    command_verdict create(
      const model::command_id& request, const create_topic&, std::uint64_t at);
    command_answer seal(
      const model::command_id& request,
      const model::topic_id&,
      std::uint64_t expected,
      std::uint64_t at);
    command_answer sealed(const model::topic_id&, std::uint64_t at);
    command_answer remove(
      const model::command_id& request,
      const model::topic_id&,
      std::uint64_t expected,
      std::uint64_t at);
    command_answer purge(const model::topic_id&);
    command_answer alter(
      const model::command_id& request,
      const model::topic_id&,
      std::uint64_t expected,
      const model::topic_policy&);
    command_answer apply(const update_range_policy&, std::uint64_t at);
    command_answer apply(const seal_range&, std::uint64_t at);
    command_answer apply(const delete_range&, std::uint64_t at);
    command_answer apply(const open_segment&, std::uint64_t at);
    command_answer apply(const begin_roll&, std::uint64_t at);
    command_answer apply(const fail_roll&, std::uint64_t at);
    command_answer apply(const seal_segment&, std::uint64_t at);
    command_answer
    apply(const expire_segments&, std::uint64_t at, const model::command_id&);
    command_answer
    apply(const trim_range&, std::uint64_t at, const model::command_id&);
    command_answer
    apply(const declare_lost&, std::uint64_t at, const model::command_id&);
    command_answer apply(const segments_deleted&, std::uint64_t at);
    command_answer apply(const init_producer&, std::uint64_t at);
    command_answer apply(const expire_producers&, std::uint64_t at);
    command_answer apply(const producers_active&, std::uint64_t at);

    // How many of a range's segments its policy lets go at a time, for as long
    // as it keeps records and for as much as it keeps.
    struct going final {
        std::size_t by_time{0}, by_bytes{0};
    };
    [[nodiscard]] static going may_go(const modelled_range&, std::uint64_t at);

    // The topic that has the name, if any.
    [[nodiscard]] std::optional<model::topic_id>
    named(const model::tenant_id&, const std::string& name) const;
    // A topic is known by the identity that its creation was answered with, and
    // before that by one of the model's own.
    void is_known_as(const model::topic_id& own, const model::topic_id& topic);

    // The same of the range that a topic was made with.
    void range_is_known_as(const model::topic_id&, const model::range_id&);

    // Knows the topics and ranges of its own by what the group calls them.
    void is_seen_as(const group_objects&);

    // Empty where the group is what this says, or what is not. Its own state
    // and the times are left out where nobody knows them.
    [[nodiscard]] std::string
    differs_from(const group_objects&, bool times = true) const;
    // Two of the same key take every command alike. What is old is so at that
    // time, or at that of the newest command.
    [[nodiscard]] std::string key(std::uint64_t at) const;
    [[nodiscard]] std::string key() const { return key(newest_); }

    // What an examination of the whole ring says of this vnode: a range that
    // went further than its topic asked for is a fault.
    void examined(
      std::vector<examined_fault>& faults,
      std::vector<examined_step>& owed) const;

    [[nodiscard]] const auto& topics() const noexcept { return topics_; }
    [[nodiscard]] const auto& ranges() const noexcept { return ranges_; }
    [[nodiscard]] const auto& producers() const noexcept { return producers_; }
    [[nodiscard]] std::uint64_t newest() const noexcept { return newest_; }
    [[nodiscard]] bool operator==(const state_model&) const = default;

private:
    [[nodiscard]] bool is_mine(std::uint64_t hash) const;
    [[nodiscard]] std::optional<command_answer> remembered(
      const modelled_topic&,
      const model::command_id& request,
      topic_change) const;
    void went(
      modelled_topic&,
      model::topic_state,
      std::uint64_t at,
      std::optional<kept_answer> = std::nullopt);

    // The open segment ends there: the range is left without it, and without
    // any trace of one that holds nothing.
    static modelled_segment* ended(
      modelled_range&,
      std::uint64_t end,
      end_reasons,
      bool by_roll,
      std::uint64_t at);
    // Closed ones with their end fixed for good, from the oldest on.
    [[nodiscard]] static std::size_t fixed(const modelled_range&);
    // The start rises to `to`, and the range says why.
    static void raise(modelled_range&, std::uint64_t to, modelled_record);
    static void say(modelled_range&, modelled_record);
    // A range that waited for the end of its last segment goes on.
    void settle(const model::range_id&, std::uint64_t at);

    std::uint32_t number_, ring_;
    std::optional<group_identity> made_;
    std::uint64_t newest_{0};
    std::map<model::topic_id, modelled_topic, by_octets> topics_;
    std::map<model::range_id, modelled_range, by_octets> ranges_;
    std::map<model::producer_id, modelled_producer, by_octets> producers_;
};

} // namespace kwaque::metadata::testing
