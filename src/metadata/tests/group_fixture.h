#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_account.h"
#include "src/metadata/state_walk.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/served_time.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/vnode.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/time.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata::testing {

class draws final {
public:
    explicit draws(std::uint64_t seed) noexcept
      : at_(seed) {}
    std::uint64_t below(std::uint64_t end) noexcept { return next() % end; }
    void fill(std::span<std::uint8_t, 16> octets) noexcept {
        for (auto& octet : octets)
            octet = static_cast<std::uint8_t>(next());
    }
    std::uint64_t next() noexcept {
        at_ += 0x9E3779B97F4A7C15;
        auto x = at_;
        x = (x ^ (x >> 30U)) * 0xBF58476D1CE4E5B9;
        x = (x ^ (x >> 27U)) * 0x94D049BB133111EB;
        return x ^ (x >> 31U);
    }

private:
    std::uint64_t at_;
};

template<typename Id>
Id identity(draws& from) {
    std::array<std::uint8_t, Id::width> raw{};
    for (std::size_t i = 0; i != raw.size(); i += 8) {
        const auto drawn = from.next();
        for (std::size_t j = 0; j != 8; ++j)
            raw.at(i + j) = static_cast<std::uint8_t>(drawn >> (8 * j));
    }
    raw[6] = static_cast<std::uint8_t>((raw[6] & 0x0fU) | 0x40U);
    raw[8] = static_cast<std::uint8_t>((raw[8] & 0x3fU) | 0x80U);
    return Id::make(raw).value();
}
inline model::topic_name named(std::string_view text) {
    return model::topic_name::make(text).value();
}
inline model::topic_policy standard_policy() {
    return model::topic_policy::make(model::standard_topic_policy).value();
}
inline model::topic_epoch epoch(std::uint64_t value) {
    return model::topic_epoch::make(value).value();
}
inline std::string flat(const bytes::fragmented_buffer& data) {
    std::string text;
    for (const auto part : data)
        text.append(part.bytes());
    return text;
}

struct page final {
    raft::snapshot_page_head head;
    std::string objects;
    bool operator==(const page&) const = default;
};
// The pages that are left of a walk, each with the head that it is given.
inline std::vector<page> pages_of(raft::snapshot_source& walk) {
    std::vector<page> found;
    while (auto next = walk.next())
        found.push_back(
          {{.objects = next->objects,
            .place = {0, static_cast<std::uint32_t>(found.size())},
            .count = next->count,
            .width = next->width,
            .first = next->first},
           flat(next->encoded)});
    return found;
}

// What a walk may keep at the most because of one command: the object that it
// writes as it was, with a list of its own and the pieces that it writes to.
inline std::uint64_t
most_kept(const group_objects& of, const command_body& what) {
    return std::visit(
      [&]<typename Body>(const Body& body) -> std::uint64_t {
          if constexpr (requires { body.range; }) {
              const auto* there = of.ranges.find(body.range);
              return range_table::charge(records_charge_max()).value()
                     + range_table::nodes().value()
                     + manifest::spine_charge(
                         there ? there->segments.size() : 0)
                         .value()
                     + 2 * manifest::piece_charge().value();
          } else if constexpr (std::is_same_v<Body, purge_topic>) {
              // The rows themselves are only moved.
              return topic_table::nodes().value()
                     + topic_range_table::nodes().value();
          } else if constexpr (requires { body.topic; }) {
              return topic_table::charge(
                       topic_allocates(
                         model::topic_name_bytes_max, topic_answers_max))
                       .value()
                     + topic_table::nodes().value();
          } else if constexpr (requires { body.producer; }) {
              return producer_charge().value()
                     + producer_table::nodes().value();
          } else if constexpr (requires { body.producers; }) {
              // Those that go are only moved.
              const bool goes = std::is_same_v<Body, expire_producers>;
              return (goes ? 0
                           : body.producers.size() * producer_charge().value())
                     + producer_table::nodes().value();
          } else
              return 0;
      },
      what);
}

// A vnode's objects as its log makes them, a command after another.
class held_group final {
public:
    using body = decltype(command::body);

    explicit held_group(
      std::uint32_t number = 0,
      std::uint32_t ring = 1,
      std::uint64_t seed = 7,
      byte_count bound = byte_count{std::uint64_t{1} << 40U})
      : ids(seed)
      , tenant(identity<model::tenant_id>(ids))
      , ring_(ring)
      , objects({model::group_kind::vnode, number})
      , account(bound) {
        std::optional<model::tenant_id> first;
        if (number == 0) first = tenant;
        static_cast<void>(run(
          vnode_bootstrap{
            number, {identity<model::cluster_id>(ids), ring, first}}));
    }

    // Applies one whose request is a new one, or `id`.
    command_verdict
    run(body what, std::optional<model::command_id> id = std::nullopt) {
        return apply(made(std::move(what), id));
    }
    // What it would answer, changing nothing.
    [[nodiscard]] command_verdict
    judged(body what, std::optional<model::command_id> id = std::nullopt) {
        return metadata::judge(objects, made(std::move(what), id));
    }
    [[nodiscard]] command
    made(body what, std::optional<model::command_id> id = std::nullopt) {
        return {
          .id = id ? *id : identity<model::command_id>(ids),
          .proposed_at
          = model::served_time{(at.value() + 1) * 1'000 + passed.nanoseconds()},
          .wall_at = {},
          .body = std::move(what)};
    }
    command_verdict
    apply(const command& what, std::optional<decision>* decided = nullptr) {
        at = model::log_index{at.value() + 1};
        const auto before = objects.held();
        const auto producers = objects.producers.size();
        const auto told = metadata::apply(objects, at, what, decided);
        account.settle(before, objects.held());
        account.settle_producers(producers, objects.producers.size());
        return told;
    }

    // An identity that lies in this group's vnode.
    template<typename Id>
    Id here() {
        for (;;) {
            const auto drawn = identity<Id>(ids);
            if (
              model::vnode_of(ring_, model::key_hash(drawn))
              == objects.group.number)
                return drawn;
        }
    }
    // Such a name, beginning with that.
    model::topic_name name(const std::string& begins) {
        for (std::uint64_t i = 0;; ++i) {
            auto drawn = named(i == 0 ? begins : begins + std::to_string(i));
            if (
              model::vnode_of(
                ring_, model::key_hash(model::name_key{tenant, drawn}))
              == objects.group.number)
                return drawn;
        }
    }
    [[nodiscard]] create_topic
    topic_of(model::topic_name name, model::topic_policy policy) {
        return {
          .topic = here<model::topic_id>(),
          .tenant = tenant,
          .name = std::move(name),
          .first_range = here<model::range_id>(),
          .policy = policy,
          .note = {}};
    }
    [[nodiscard]] create_topic topic_of(model::topic_name name) {
        return topic_of(std::move(name), standard_policy());
    }

    // Every page of a walk that is begun now.
    [[nodiscard]] std::vector<page> snapshot() {
        state_walk walk{objects, account, at};
        return pages_of(walk);
    }

    draws ids;
    model::tenant_id tenant;

private:
    std::uint32_t ring_;

public:
    group_objects objects;
    state_account account;
    model::log_index at;
    // Beside a little for each command.
    runtime::monotonic_duration passed;
};

} // namespace kwaque::metadata::testing
