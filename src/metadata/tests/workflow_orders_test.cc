#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/commands_next.h"
#include "src/metadata/objects_examine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/metadata/tests/state_fixture.h"
#include "src/model/identity.h"
#include "src/model/keyspace.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/model/topic_state.h"
#include "src/model/vnode.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata::testing {
namespace {
// A topic lies in the first vnode and its two ranges in the next two, each on a
// shard of its own whose journal takes its commands. The last has nothing.
constexpr std::uint32_t ring = 4;

// What a client asks for, once each, in any order and at any moment.
enum class asked : std::uint8_t {
    seal,
    seal_again,
    remove,
    remove_again,
    // A topic of the same name, by another request.
    create_another,
    // Another policy, over the one that is there then.
    alter,
    alter_again,
};

// The broker as its journals and the clients leave it.
struct whole final {
    std::array<std::shared_ptr<const std::vector<page>>, ring> groups;
    std::array<std::vector<command>, ring> accepted;
    // Of a driver that is gone, which may still come.
    std::vector<std::pair<std::uint32_t, command>> late;
    std::vector<asked> left;
    int crashes{0};
};

// What the first of the ranges has when it all begins.
enum class written : std::uint8_t {
    nothing,
    a_segment,
    // One before it, whose seal is still to come.
    two_segments,
};

class orders final {
public:
    orders(std::vector<asked> what, int crashes, bool late, written has)
      : late_(late) {
        const auto cluster = identity<model::cluster_id>(ids_);
        tenant_ = identity<model::tenant_id>(ids_);
        std::array<std::unique_ptr<bare_group>, ring> made;
        for (std::uint32_t i = 0; i != ring; ++i) {
            made.at(i) = std::make_unique<bare_group>(group_of(i));
            std::optional<model::tenant_id> first;
            if (i == 0) first = tenant_;
            EXPECT_TRUE(made.at(i)->apply(stamped(
              *made.at(i), vnode_bootstrap{i, {cluster, ring, first}})));
        }
        for (int i = 0;; ++i) {
            auto name = named("orders" + std::to_string(i));
            if (
              model::vnode_of(
                ring, model::key_hash(model::name_key{tenant_, name}))
              != 0)
                continue;
            name_ = std::move(name);
            break;
        }
        topic_ = id<model::topic_id>(0);
        EXPECT_TRUE(
          made[0]->apply(stamped(
            *made[0],
            create_topic{
              topic_, tenant_, *name_, id<model::range_id>(0), policy_, {}})));
        // Two ranges elsewhere in place of its own.
        auto& objects = made[0]->objects;
        const model::log_index at{9};
        range half = [&] {
            std::optional<range> found;
            objects.ranges.each(std::nullopt, [&](const auto&, const auto& of) {
                found = of;
                return false;
            });
            return *found;
        }();
        auto row = *objects.topic_ranges.find({topic_, half.id});
        objects.topic_ranges.erase(row.key());
        objects.ranges.erase(half.id);
        for (std::uint32_t i = 0; i != 2; ++i) {
            half.id = row.place.range = ranges_.at(i) = id<model::range_id>(
              i + 1);
            half.interval = row.place.interval = model::keyspace_interval::make(
                                                   std::uint64_t{i} << 63U, 1)
                                                   .value();
            objects.topic_ranges.insert(row.key(), row, at);
            auto& there = *made.at(i + 1);
            half.created_at = there.objects.self->last_proposed_at;
            there.objects.ranges.insert(half.id, half, at);
            there.at = at;
            const auto now = [&]() -> const range& {
                return *there.objects.ranges.find(half.id);
            };
            if (has != written::nothing && i == 0)
                EXPECT_TRUE(there.apply(stamped(
                  there, opening(now(), identity<model::segment_id>(ids_)))));
            if (has == written::two_segments && i == 0)
                EXPECT_TRUE(there.apply(stamped(
                  there,
                  rolling(now(), 5, identity<model::segment_id>(ids_)))));
        }
        made[0]->at = at;
        struct whole first;
        for (std::uint32_t i = 0; i != ring; ++i)
            first.groups.at(i) = std::make_shared<const std::vector<page>>(
              made.at(i)->snapshot());
        first.left = std::move(what);
        first.crashes = crashes;
        reach(std::move(first));
    }

    // Goes through all that can come of it. Empty where each state holds and
    // each comes to a right end by the broker's own steps.
    std::string go() {
        for (std::size_t i = 0; i != all_.size() && broke_.empty(); ++i)
            expand(i);
        if (broke_.empty()) find_circle();
        return broke_;
    }
    [[nodiscard]] std::size_t states() const { return all_.size(); }
    [[nodiscard]] std::size_t ends() const { return ends_; }

private:
    using groups = std::array<std::unique_ptr<bare_group>, ring>;

    static model::group_id group_of(std::uint32_t number) {
        return {model::group_kind::vnode, number};
    }
    template<typename Id>
    Id id(std::uint32_t vnode) {
        for (;;) {
            const auto drawn = identity<Id>(ids_);
            if (model::vnode_of(ring, model::key_hash(drawn)) == vnode)
                return drawn;
        }
    }
    command made(command_body body) {
        return {
          .id = identity<model::command_id>(ids_),
          .proposed_at = {},
          .wall_at = {},
          .body = std::move(body)};
    }
    static command stamped(const bare_group& of, command what) {
        const auto newest = of.objects.self
                              ? of.objects.self->last_proposed_at.nanoseconds()
                              : 0;
        what.proposed_at = model::served_time{newest + 1'000};
        return what;
    }
    command stamped(const bare_group& of, command_body body) {
        return stamped(of, made(std::move(body)));
    }

    groups loaded_of(const whole& of) const {
        groups made;
        for (std::uint32_t i = 0; i != ring; ++i) {
            made.at(i) = loaded(
              group_of(i), *of.groups.at(i), model::log_index{100});
            EXPECT_TRUE(made.at(i)) << "a state that no start takes";
        }
        return made;
    }

    // What tells two states apart: all but the times.
    static void tell(std::string& into, const command& of) {
        const auto raw = encode_command(stamped_at_all(of));
        into += raw ? flat(*raw) : "?";
    }
    static command stamped_at_all(command of) {
        of.proposed_at = model::served_time{1};
        // A step says all by what it is.
        if (!traits_of(kind_of(of.body)).of_client)
            of.id = model::command_id::make([] {
                        std::array<std::uint8_t, 16> same{};
                        same.fill(0x44);
                        same[8] = 0x84;
                        return same;
                    }())
                      .value();
        return of;
    }
    static std::string key_of(const whole& of, const groups& now) {
        std::string all;
        const auto put = [&all](const auto& id) {
            all.append(id.bytes().begin(), id.bytes().end());
        };
        for (std::uint32_t i = 0; i != ring; ++i) {
            const auto& objects = now.at(i)->objects;
            all += '|';
            objects.topics.each(
              std::nullopt, [&](const auto& id, const auto& it) {
                  put(id);
                  all += static_cast<char>('0' + static_cast<int>(it.state));
                  all += std::to_string(it.epoch.value());
                  all += std::to_string(it.answers.size());
                  all += std::to_string(it.policy_version.value());
                  all += objects.names.find(it.key()) == &it ? 'n' : '-';
                  return true;
              });
            objects.topic_ranges.each(
              std::nullopt, [&](const auto& key, const auto&) {
                  put(key.topic);
                  put(key.range);
                  return true;
              });
            objects.ranges.each(
              std::nullopt, [&](const auto& id, const auto& it) {
                  put(id);
                  all += static_cast<char>('0' + static_cast<int>(it.state));
                  all += it.deletion_asked ? 'a' : '-';
                  all += it.active ? 's' : '-';
                  for (std::uint32_t row = 0; row != it.segments.size(); ++row)
                      all += static_cast<char>(
                        'u' + static_cast<int>(it.segments[row].state));
                  all += std::to_string(it.epoch.value());
                  all += std::to_string(it.policy_version.value());
                  return true;
              });
            for (const auto& one : of.accepted.at(i))
                tell(all, one);
        }
        std::vector<std::string> late;
        for (const auto& [group, one] : of.late) {
            late.emplace_back(1, static_cast<char>('0' + group));
            tell(late.back(), one);
        }
        std::ranges::sort(late);
        for (const auto& one : late)
            all += 'L' + one;
        for (const auto one : of.left)
            all += static_cast<char>('A' + static_cast<int>(one));
        all += std::to_string(of.crashes);
        return all;
    }

    std::size_t reach(whole&& next) {
        const auto now = loaded_of(next);
        const auto [at, first] = known_.try_emplace(
          key_of(next, now), all_.size());
        if (first) {
            look_at(now);
            all_.push_back(std::move(next));
            steps_.emplace_back();
        }
        return at->second;
    }
    // Nothing that a crash or an order leaves is ever a fault.
    void look_at(const groups& now) {
        std::vector<const group_objects*> vnodes;
        for (const auto& one : now)
            vnodes.push_back(&one->objects);
        examination of{vnodes};
        while (of.next()) {
        }
        if (!of.faults().empty())
            broke_ = "a fault: "
                     + std::string{to_string(of.faults().front().what)};
        owed_ = of.owed().size();
    }

    // Takes the command into its journal, unless it is answered at once.
    static bool propose(
      whole& of, const groups& now, std::uint32_t to, const command& what) {
        const auto stamp = stamped(*now.at(to), what);
        const auto judged = judge(now.at(to)->objects, stamp);
        if (
          !judged || judged->result != model::metadata_result::applied
          || !changes(now.at(to)->objects, stamp))
            return false;
        of.accepted.at(to).push_back(what);
        return true;
    }
    // One command of a journal is applied.
    static void apply_first(whole& of, const groups& now, std::uint32_t at) {
        auto& group = *now.at(at);
        EXPECT_TRUE(group.apply(stamped(group, of.accepted.at(at).front())));
        of.accepted.at(at).erase(of.accepted.at(at).begin());
        of.groups.at(at) = std::make_shared<const std::vector<page>>(
          group.snapshot());
    }
    // Whether the driver waits for a command of that kind for the object.
    static bool
    waits_for(const whole& of, std::uint32_t at, const command_body& what) {
        return std::ranges::any_of(of.accepted.at(at), [&](const command& one) {
            return one.body == what;
        });
    }

    void expand(std::size_t index) {
        const auto from = all_[index];
        const auto go = [&](whole&& next, bool own) {
            const auto to = reach(std::move(next));
            if (own && to != index) steps_[index].push_back(to);
        };
        // Its own steps: a journal's next command, and what a driver finds to
        // do by what it reads of every shard.
        bool any = false;
        for (std::uint32_t i = 0; i != ring; ++i)
            if (!from.accepted.at(i).empty()) {
                auto next = from;
                apply_first(next, loaded_of(from), i);
                go(std::move(next), true);
                any = true;
            }
        const auto now = loaded_of(from);
        for (const auto& [to, body] : steps_owed(now)) {
            if (waits_for(from, to, body)) continue;
            auto next = from;
            if (!propose(next, now, to, made(body))) {
                broke_ = "a step that is owed is refused";
                return;
            }
            go(std::move(next), true);
            any = true;
        }
        if (!any) {
            ++ends_;
            look_at(now);
            if (owed_ != 0) broke_ = "it ends with a step that is owed";
            right_end(now);
        }
        // What comes from outside.
        for (std::size_t i = 0; i != from.left.size(); ++i) {
            auto next = from;
            next.left.erase(next.left.begin() + static_cast<std::ptrdiff_t>(i));
            const auto* there = now[0]->objects.topics.find(topic_);
            const auto seen = there ? there->epoch : epoch(1);
            const auto version = there ? there->policy_version
                                       : model::policy_version::make(1).value();
            std::optional<command_body> what;
            switch (from.left[i]) {
            case asked::seal:
            case asked::seal_again:
                what = seal_topic{topic_, seen, {}};
                break;
            case asked::remove:
            case asked::remove_again:
                what = delete_topic{topic_, seen, {}};
                break;
            case asked::create_another:
                what = create_topic{
                  another_topic(),
                  tenant_,
                  *name_,
                  another_range(),
                  policy_,
                  {}};
                break;
            case asked::alter:
            case asked::alter_again:
                what = alter_topic_policy{topic_, version, policy_, {}};
                break;
            }
            propose(next, now, 0, made(std::move(*what)));
            go(std::move(next), false);
        }
        for (std::size_t i = 0; i != from.late.size(); ++i) {
            auto next = from;
            const auto [to, what] = from.late[i];
            next.late.erase(next.late.begin() + static_cast<std::ptrdiff_t>(i));
            // It was judged long ago, and is only applied now.
            next.accepted.at(to).push_back(what);
            go(std::move(next), false);
        }
        if (from.crashes != 0) crash(from, go);
    }
    // Each journal keeps as many of its commands as were durable.
    template<typename Go>
    void crash(const whole& from, const Go& go) {
        std::array<std::size_t, ring> kept{};
        for (;;) {
            auto next = from;
            --next.crashes;
            const auto now = loaded_of(from);
            for (std::uint32_t i = 0; i != ring; ++i) {
                for (std::size_t j = 0; j != kept.at(i); ++j)
                    apply_first(next, now, i);
                if (late_)
                    for (const auto& one : next.accepted.at(i))
                        next.late.emplace_back(i, one);
                next.accepted.at(i).clear();
            }
            go(std::move(next), false);
            std::uint32_t at = 0;
            while (at != ring && kept.at(at) == from.accepted.at(at).size())
                kept.at(at++) = 0;
            if (at == ring) return;
            ++kept.at(at);
        }
    }

    // What the broker's own workers would do next.
    std::vector<std::pair<std::uint32_t, command_body>>
    steps_owed(const groups& now) const {
        std::vector<std::pair<std::uint32_t, command_body>> all;
        const auto place = [](const auto& id) {
            return model::vnode_of(ring, model::key_hash(id));
        };
        const auto put = [&](
                           const model::topic_id& topic,
                           const model::range_id& range,
                           workflow_step step,
                           const metadata::topic& of) {
            switch (step) {
            case workflow_step::seal_range:
                all.emplace_back(place(range), seal_range{range});
                break;
            case workflow_step::delete_range:
                all.emplace_back(place(range), delete_range{range});
                break;
            case workflow_step::topic_sealed:
                all.emplace_back(place(topic), topic_sealed{topic});
                break;
            case workflow_step::purge_topic:
                all.emplace_back(place(topic), purge_topic{topic});
                break;
            case workflow_step::update_range_policy:
                all.emplace_back(
                  place(range),
                  update_range_policy{range, of.policy_version, of.policy});
                break;
            }
        };
        for (const auto& group : now)
            group->objects.topics.each(
              std::nullopt, [&](const model::topic_id& id, const topic& of) {
                  std::size_t unfinished = 0;
                  group->objects.topic_ranges.each(
                    topic_range_key{id, {}},
                    [&](const topic_range_key& key, const topic_range&) {
                        if (key.topic != id) return false;
                        const auto* there = now.at(place(key.range))
                                              ->objects.ranges.find(key.range);
                        if (!there) return true;
                        if (is_unfinished(of.state, *there)) ++unfinished;
                        if (
                          const auto step = next_step(
                            of.state, of.policy_version, *there))
                            put(id, key.range, *step, of);
                        return true;
                    });
                  if (const auto step = next_step(of.state, unfinished))
                      put(id, {}, *step, of);
                  return true;
              });
        // Whoever writes to a range ends its segment, which held nothing, and
        // seals the one before it, or has the files of one that goes removed.
        for (std::uint32_t i = 0; i != ring; ++i)
            now.at(i)->objects.ranges.each(
              std::nullopt, [&](const auto&, const range& of) {
                  if (of.state == model::range_state::deleting)
                      all.emplace_back(
                        i, segments_deleted{of.id, of.segments.back().end});
                  else if (
                    !of.segments.empty()
                    && of.segments[0].state == closed_state::closing)
                      all.emplace_back(i, sealing(of, of.segments[0]));
                  if (of.state == model::range_state::sealing && of.active)
                      all.emplace_back(i, sealing_active(of, 0));
                  return true;
              });
        return all;
    }

    // What was asked for came about, once nobody asks for more.
    void right_end(const groups& now) {
        const auto* there = now[0]->objects.topics.find(topic_);
        for (std::uint32_t i = 0; i != 2; ++i) {
            const auto* range = now.at(i + 1)->objects.ranges.find(
              ranges_.at(i));
            if (!there && range) broke_ = "a range is left of no topic";
            if (there && !range) broke_ = "a topic is left without its range";
            if (
              there && range
              && (there->state == model::topic_state::sealed)
                   != (range->state == model::range_state::sealed))
                broke_ = "a topic and its range end in other states";
            if (
              there && range && range->policy_version != there->policy_version)
                broke_ = "a range is left with an older policy";
        }
        if (
          there && there->state != model::topic_state::active
          && there->state != model::topic_state::sealed)
            broke_ = "a topic is left between two states";
    }

    // The broker's own steps never lead back to where they began, so that every
    // order of them ends.
    void find_circle() {
        enum : std::uint8_t { fresh, open, done };
        std::vector<std::uint8_t> mark(all_.size(), fresh);
        for (std::size_t root = 0; root != all_.size(); ++root) {
            if (mark[root] != fresh) continue;
            std::vector<std::pair<std::size_t, std::size_t>> path{{root, 0}};
            mark[root] = open;
            while (!path.empty()) {
                auto& [at, next] = path.back();
                if (next == steps_[at].size()) {
                    mark[at] = done;
                    path.pop_back();
                    continue;
                }
                const auto to = steps_[at][next++];
                if (mark[to] == open) {
                    broke_ = "the broker's steps make a circle";
                    return;
                }
                if (mark[to] == done) continue;
                mark[to] = open;
                path.emplace_back(to, 0);
            }
        }
    }
    model::topic_id another_topic() {
        if (!another_) another_ = id<model::topic_id>(0);
        return *another_;
    }
    model::range_id another_range() {
        if (!its_range_) its_range_ = id<model::range_id>(0);
        return *its_range_;
    }

    bool late_;
    draws ids_{61};
    model::topic_policy policy_{standard_policy()};
    model::tenant_id tenant_;
    std::optional<model::topic_name> name_;
    model::topic_id topic_;
    std::array<model::range_id, 2> ranges_;
    std::optional<model::topic_id> another_;
    std::optional<model::range_id> its_range_;
    std::vector<whole> all_;
    std::vector<std::vector<std::size_t>> steps_;
    std::map<std::string, std::size_t> known_;
    std::string broke_;
    std::size_t owed_{0}, ends_{0};
};

// A topic of two ranges on three shards, sealed and deleted, with every order
// in which the shards' commands are applied, a crash at any moment that keeps
// of each journal what was durable, and a driver that is gone and whose
// commands come later: none leaves a fault, a step undone, or a circle.
TEST(WorkflowOrdersTest, EveryOrderComesToARightEnd) {
    const bool full = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr;
    struct scenario final {
        const char* name;
        std::vector<asked> what;
        int crashes;
        bool late;
        bool nightly;
    };
    using enum asked;
    const std::vector<scenario> all{
      {"seal", {seal}, 2, false, false},
      {"delete", {remove}, 2, false, false},
      {"seal and delete", {seal, remove}, 1, false, false},
      {"seal twice", {seal, seal_again}, 1, false, false},
      {"delete twice", {remove, remove_again}, 1, false, false},
      {"delete and make another", {remove, create_another}, 1, false, false},
      {"seal, with late commands", {seal}, 1, true, false},
      {"delete, with late commands", {remove}, 1, true, false},
      {"seal and delete, with late commands", {seal, remove}, 1, true, true},
      {"seal and delete, two crashes", {seal, remove}, 2, false, true},
      {"all of it", {seal, remove, create_another}, 1, false, true},
      {"alter", {alter}, 2, false, false},
      {"alter twice", {alter, alter_again}, 1, false, false},
      {"alter and seal", {alter, seal}, 1, false, false},
      {"alter and delete", {alter, remove}, 1, false, false},
      {"alter, with late commands", {alter}, 1, true, false},
      {"alter twice, with late commands", {alter, alter_again}, 1, true, true},
      {"alter, seal and delete", {alter, seal, remove}, 1, false, true},
    };
    for (const auto& one : all) {
        if (one.nightly && !full) continue;
        for (const auto has :
             {written::nothing, written::a_segment, written::two_segments}) {
            // Those take the longest.
            if (has == written::two_segments && one.crashes == 2 && !full)
                continue;
            SCOPED_TRACE(one.name);
            orders of{one.what, one.crashes, one.late, has};
            EXPECT_EQ(of.go(), "");
            EXPECT_GT(of.ends(), 0U);
            std::printf(
              "%s%s: %zu states, %zu ends\n",
              one.name,
              has == written::nothing     ? ""
              : has == written::a_segment ? ", a segment open"
                                          : ", two segments",
              of.states(),
              of.ends());
            if (HasFailure()) return;
        }
    }
}

} // namespace
} // namespace kwaque::metadata::testing
