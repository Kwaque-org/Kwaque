#include "src/metadata/tests/state_history.h"

#include "src/bytes/fragmented_buffer.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/commands_next.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_walk.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/metadata/tests/state_fixture.h"
#include "src/metadata/tests/state_model.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/runtime/time.h"

#include <algorithm>
#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata::testing {
namespace {
constexpr model::group_id vnode{model::group_kind::vnode, 0};

enum class act : std::uint8_t {
    create,
    // Of a name that may be taken, by a request that may have been used.
    create_again,
    // With an identity that another object may have.
    create_over,
    seal,
    sealed,
    remove,
    purge,
    // Of a range, as whoever writes to it, or a start, would say next.
    said,
    // The same with its numbers a little off.
    missaid,
    seal_range,
    delete_range,
    // What is still to be done for a topic, by the function that says so.
    owed,
    // As a client asks for it, resolved over the policy that is there; and the
    // topic's policy, or another, given to its range.
    alter,
    carry,
    // Of a producer: a new one, another epoch, and that some are in use or go.
    begin_producer,
    raise_producer,
    use_producers,
    expire_producers,
    // Longer than producers are left alone, or than records are kept.
    age,
    tick,
    // The command before, with some of its bits turned.
    garble,
    // The command before as it was.
    repeat,
    // A walk begins, or the one that is open is read to its end.
    walk,
    restart,
};
constexpr std::array acts{
  act::create,
  act::create,
  act::create,
  act::create_again,
  act::create_again,
  act::create_over,
  act::seal,
  act::seal,
  act::seal,
  act::seal,
  act::sealed,
  act::sealed,
  act::sealed,
  act::remove,
  act::remove,
  act::remove,
  act::remove,
  act::purge,
  act::purge,
  act::purge,
  act::tick,
  act::garble,
  act::garble,
  act::repeat,
  act::repeat,
  act::walk,
  act::walk,
  act::walk,
  act::restart,
  act::said,
  act::said,
  act::said,
  act::said,
  act::said,
  act::said,
  act::said,
  act::said,
  act::said,
  act::said,
  act::said,
  act::missaid,
  act::missaid,
  act::missaid,
  act::seal_range,
  act::seal_range,
  act::delete_range,
  act::delete_range,
  act::owed,
  act::owed,
  act::owed,
  act::owed,
  act::owed,
  act::owed,
  act::begin_producer,
  act::begin_producer,
  act::raise_producer,
  act::raise_producer,
  act::use_producers,
  act::expire_producers,
  act::expire_producers,
  act::age,
  act::age,
  act::age,
  act::alter,
  act::alter,
  act::alter,
  act::carry,
  act::carry};

class run final {
public:
    run(std::span<const std::uint8_t> bytes, state_history_report& report)
      : bytes_(bytes)
      , report_(report)
      , group_(std::make_unique<bare_group>(vnode))
      , tenant_(identity<model::tenant_id>(ids_)) {}

    void go() {
        take(
          vnode_bootstrap{0, {identity<model::cluster_id>(ids_), 1, tenant_}},
          0);
        for (; report_.step * 3 + 3 <= bytes_.size() && holds();
             ++report_.step) {
            const auto* at = bytes_.data() + report_.step * 3;
            step(acts[at[0] % acts.size()], at[1], at[2]);
        }
        if (holds()) end_walk();
        if (holds()) look();
        if (holds()) replay();
    }

private:
    [[nodiscard]] bool holds() const { return report_.broke.empty(); }
    void broke(std::string why) {
        if (holds()) report_.broke = std::move(why);
    }

    void step(act what, std::uint8_t a, std::uint8_t b) {
        switch (what) {
        case act::create:
            return take(created(name(a), b, {}, {}), b);
        case act::create_again: {
            if (topics_.empty()) return;
            const auto& [topic, range] = topics_[a % topics_.size()];
            // As a retry is, whose identities are new ones.
            const auto* there = group_->objects.topics.find(topic);
            return take(created(there ? there->name : name(a), b, {}, {}), b);
        }
        case act::create_over: {
            if (topics_.empty()) return;
            const auto& [topic, range] = topics_[a % topics_.size()];
            const bool of_topic = b % 2 == 0;
            return take(
              created(
                name(b),
                b,
                of_topic ? topic : model::topic_id{},
                of_topic ? model::range_id{} : range),
              b);
        }
        case act::seal:
            return take(seal_topic{topic(a), seen(a, b), note(b)}, b);
        case act::sealed:
            return take(topic_sealed{topic(a)}, b);
        case act::remove:
            return take(delete_topic{topic(a), seen(a, b), note(b)}, b);
        case act::purge:
            return take(purge_topic{topic(a)}, b);
        case act::said:
        case act::missaid: {
            const auto* there = range_of(a);
            if (!there) return;
            // Drawn from the two bytes alone.
            draws from{a * 256U + b};
            auto body = said_to(
              *there, from, identity<model::segment_id>(ids_));
            if (what == act::missaid) misstate(body, b);
            // Some hold enough for their size to be a reason to go.
            if (
              auto* seal = std::get_if<seal_segment>(&body);
              seal && b % 2 == 0 && seal->facts.records != 0)
                seal->facts.data = byte_count{600'000};
            return take(std::move(body), b);
        }
        case act::owed: {
            if (topics_.empty()) return;
            const auto& [topic, range] = topics_[a % topics_.size()];
            const auto* of = group_->objects.topics.find(topic);
            const auto* there = group_->objects.ranges.find(range);
            if (!of) return;
            const bool unfinished = there && is_unfinished(of->state, *there);
            auto step = next_step(of->state, unfinished ? 1 : 0);
            if (!step && there)
                step = next_step(of->state, of->policy_version, *there);
            if (!step) return;
            switch (*step) {
            case workflow_step::seal_range:
                return take(metadata::seal_range{range}, b);
            case workflow_step::delete_range:
                return take(metadata::delete_range{range}, b);
            case workflow_step::topic_sealed:
                return take(topic_sealed{topic}, b);
            case workflow_step::purge_topic:
                return take(purge_topic{topic}, b);
            case workflow_step::update_range_policy:
                return take(
                  metadata::update_range_policy{
                    range, of->policy_version, of->policy},
                  b);
            }
            return;
        }
        case act::alter: {
            const auto id = topic(a);
            const auto* there = group_->objects.topics.find(id);
            const auto now = there ? there->policy_version.value() : 1;
            const std::uint64_t how = b / 8U % 8U;
            const auto seen = how == 0                ? now + 1
                              : how < 3 && how <= now ? now + 1 - how
                                                      : now;
            return take(
              alter_topic_policy{
                id,
                model::policy_version::make(std::max<std::uint64_t>(seen, 1))
                  .value(),
                policy(static_cast<std::uint8_t>(a / 16 + b)),
                note(b)},
              b);
        }
        case act::carry: {
            const auto* there = range_of(a);
            if (!there) return;
            const auto* of = group_->objects.topics.find(there->topic);
            if (!of) return;
            return take(
              metadata::update_range_policy{
                there->id, of->policy_version, of->policy},
              b);
        }
        case act::seal_range:
            if (topics_.empty()) return;
            return take(
              metadata::seal_range{topics_[a % topics_.size()].second}, b);
        case act::delete_range:
            if (topics_.empty()) return;
            return take(
              metadata::delete_range{topics_[a % topics_.size()].second}, b);
        case act::begin_producer:
            producers_.push_back(identity<model::producer_id>(ids_));
            return take(init_producer{producers_.back(), tenant_, {}, true}, b);
        case act::raise_producer: {
            if (producers_.empty()) return;
            const auto& one = producers_[a % producers_.size()];
            const bool stranger = b % 16 == 9;
            return take(
              init_producer{
                one,
                stranger ? identity<model::tenant_id>(ids_) : tenant_,
                b % 4 == 3 ? model::producer_epoch{} : had(one, b),
                false},
              b);
        }
        case act::use_producers: {
            producers_active some;
            for (const auto& one : some_of(a))
                some.producers.push_back(one);
            return take(std::move(some), b);
        }
        case act::expire_producers: {
            metadata::expire_producers some{
              .reason = static_cast<expiry_reason>(1 + b % 3),
              .idle = b % 3 == 1 ? runtime::monotonic_duration{}
                                 : least_idle_time};
            for (const auto& one : some_of(a))
                some.producers.push_back({one, had(one, b)});
            if (b % 3 == 1 && some.producers.size() > 1)
                some.producers.resize(1);
            return take(std::move(some), b);
        }
        case act::age: {
            constexpr std::uint64_t minute = 60'000'000'000;
            return take(
              {.id = request(b),
               .proposed_at = later(a % 3 == 0 ? 8 * 1'440 * minute : minute),
               .wall_at = {},
               .body = tick{}});
        }
        case act::tick:
            return take(tick{}, b);
        case act::garble: {
            if (report_.log.empty()) return;
            auto raw = report_.log.back();
            for (int i = 0; i <= b % 3; ++i) {
                const auto at = (a * 131U + b * 7U
                                 + static_cast<unsigned>(i) * 41U)
                                % raw.size();
                raw[at] = static_cast<char>(
                  static_cast<std::uint8_t>(raw[at])
                  ^ (1U << ((a + static_cast<unsigned>(i)) % 8U)));
            }
            const auto read = decode_command(buffer(raw));
            ++report_.garbled;
            if (read) take(*read);
            return;
        }
        case act::repeat: {
            if (report_.log.empty()) return;
            auto again = *decode_command(
              buffer(report_.log[a % report_.log.size()]));
            // Under a time of its own, or its old one.
            if (b % 4 != 0) again.proposed_at = later(1);
            return take(again);
        }
        case act::walk:
            return walk_ ? end_walk() : begin_walk();
        case act::restart: {
            end_walk();
            if (!holds()) return;
            auto next = loaded(vnode, group_->snapshot(), group_->at);
            if (!next) return broke("a snapshot is refused");
            ++report_.restarts;
            group_ = std::move(next);
            return look();
        }
        }
    }

    static bytes::fragmented_buffer buffer(const std::string& raw) {
        return bytes::fragmented_buffer::copy_of(std::span<const char>{raw})
          .value();
    }
    static model::topic_name name(std::uint8_t of) {
        // Few of them, and one of the longest.
        const auto number = std::to_string(of % 5);
        return named(
          of % 5 == 4 ? std::string(248, 'n') + number : "name" + number);
    }
    static command_note note(std::uint8_t of) {
        if (of % 8 != 7) return {};
        return {
          std::string(reason_bytes_max, 'r'),
          std::string(operator_bytes_max, 'b')};
    }
    // One that is there, the first after that one.
    const range* range_of(std::uint8_t of) {
        for (std::size_t i = 0; i != topics_.size(); ++i)
            if (
              const auto* there = group_->objects.ranges.find(
                topics_[(of + i) % topics_.size()].second))
                return there;
        return nullptr;
    }
    // One of its numbers from about where it was, or from the end of what it
    // may be.
    static void misstate(command_body& body, std::uint8_t how) {
        const auto off = [how](std::uint64_t value) {
            constexpr auto most = std::numeric_limits<std::uint64_t>::max();
            switch (how / 16 % 4) {
            case 0:
                return value + 1;
            case 1:
                return value == 0 ? value : value - 1;
            case 2:
                return std::uint64_t{1} << (how % 64U);
            default:
                return most - how % 4U;
            }
        };
        const auto drift = [&](model::segment_generation& of) {
            of = model::segment_generation::make(off(of.value())).value_or(of);
        };
        const auto move = [&](model::range_logical_end& of) {
            of = offset(off(of.value()));
        };
        std::visit(
          [&]<typename Body>(Body& of) {
              const bool first = how % 2 == 0;
              if constexpr (std::same_as<Body, open_segment>) {
                  if (first)
                      drift(of.generation);
                  else
                      move(of.origin);
              } else if constexpr (std::same_as<Body, begin_roll>) {
                  if (first) {
                      drift(of.active_generation);
                      of.successor_generation
                        = of.active_generation.checked_successor().value_or(
                          of.successor_generation);
                  } else
                      move(of.cut);
              } else if constexpr (std::same_as<Body, fail_roll>) {
                  if (first)
                      of.successor = {};
                  else
                      move(of.end);
              } else if constexpr (std::same_as<Body, seal_segment>) {
                  if (first)
                      drift(of.generation);
                  else
                      move(of.end);
              } else if constexpr (std::same_as<Body, expire_segments>) {
                  move(of.start);
              } else if constexpr (std::same_as<Body, segments_deleted>) {
                  move(of.through);
              } else if constexpr (std::same_as<Body, trim_range>) {
                  move(of.before);
              } else if constexpr (std::same_as<Body, declare_lost>) {
                  move(of.segments.back().begin);
              }
          },
          body);
    }
    // An epoch that a client of it might have.
    model::producer_epoch had(const model::producer_id& id, std::uint8_t how) {
        const auto* there = group_->objects.producers.find(id);
        const auto now = there ? there->epoch.value() : 1;
        const auto last = there ? there->last_epoch.value() : 0;
        const auto one = how / 4 % 4 == 1   ? last
                         : how / 4 % 8 == 2 ? now + 1
                                            : now;
        return model::producer_epoch::make(std::max<std::uint64_t>(one, 1))
          .value();
    }
    // In the order of their identities.
    std::vector<model::producer_id> some_of(std::uint8_t which) const {
        std::vector<model::producer_id> some;
        for (std::size_t i = 0; i != producers_.size(); ++i)
            if ((which >> (i % 8U) & 1U) != 0) some.push_back(producers_[i]);
        std::ranges::sort(some, canonical_order{});
        if (some.size() > command_producers_max)
            some.resize(command_producers_max);
        return some;
    }
    model::topic_id topic(std::uint8_t of) {
        if (topics_.empty()) return identity<model::topic_id>(ids_);
        return topics_[of % topics_.size()].first;
    }
    // The epoch that the topic has, one of those about it, or one from where
    // they end.
    model::topic_epoch seen(std::uint8_t of, std::uint8_t how) {
        const auto* there = topics_.empty()
                              ? nullptr
                              : group_->objects.topics.find(topic(of));
        const auto now = there ? there->epoch.value() : 1;
        constexpr auto most = std::numeric_limits<std::uint64_t>::max();
        switch (how / 8 % 8) {
        case 0:
            return epoch(now + 1);
        case 1:
            return epoch(std::max<std::uint64_t>(now - 1, 1));
        case 2:
            return epoch(std::uint64_t{1} << (of % 64U));
        case 3:
            return epoch(most - of);
        default:
            return epoch(now);
        }
    }
    create_topic created(
      model::topic_name name,
      std::uint8_t how,
      model::topic_id topic,
      model::range_id range) {
        if (topic.is_nil()) topic = identity<model::topic_id>(ids_);
        if (range.is_nil()) range = identity<model::range_id>(ids_);
        topics_.emplace_back(topic, range);
        return {topic, tenant_, std::move(name), range, policy(how), note(how)};
    }
    static model::topic_policy policy(std::uint8_t how) {
        auto values = model::standard_topic_policy;
        if (how % 4 == 3)
            values.assign(
              model::policy_field::retention_time,
              model::unlimited_time.nanoseconds());
        // Fewer segments than any other, so that a range may wait for more.
        if (how % 8 == 2)
            values.assign(
              model::policy_field::retention_time,
              values.retry_window.nanoseconds());
        if (how % 4 == 1) {
            values.assign(model::policy_field::segment_bytes, 1'048'576);
            values.assign(model::policy_field::maximum_batch_bytes, 1'000'000);
            values.assign(model::policy_field::maximum_record_bytes, 500'000);
            values.assign(model::policy_field::retention_bytes, 1'048'576);
        }
        return model::topic_policy::make(values).value();
    }
    model::command_id request(std::uint8_t how) {
        // One in four was used before, for whatever it was.
        if (how % 4 == 0 && !requests_.empty())
            return requests_[how / 4 % requests_.size()];
        requests_.push_back(identity<model::command_id>(ids_));
        return requests_.back();
    }
    [[nodiscard]] model::served_time later(std::uint64_t by) const {
        return model::served_time{model_.newest() + by};
    }

    void take(command_body body, std::uint8_t how) {
        // Mostly a little later, seldom much, and one in sixteen no later.
        const auto by = how % 16 == 15   ? 0
                        : how % 16 == 14 ? std::uint64_t{1} << (how / 16 + 24U)
                                         : 1U + how;
        take(
          {.id = request(how),
           .proposed_at = by == 0 && model_.newest() == 0 ? later(1)
                                                          : later(by),
           .wall_at = runtime::wall_time{static_cast<std::int64_t>(
             1 + report_.step)},
           .body = std::move(body)});
    }
    void take(const command& what) {
        const auto raw = encode_command(what);
        // Nobody could write it, so it is in no log.
        if (!raw) return;
        const auto read = decode_command(*raw);
        if (!read || !(*read == what))
            return broke("a command is not read as it was written");
        const auto judged = judge(group_->objects, what);
        const auto expected = model_.apply(what);
        if (judged != expected)
            return broke(
              "command " + std::to_string(static_cast<int>(kind_of(what.body)))
              + " judged " + text_of(judged) + ", not " + text_of(expected));
        // Whoever proposes one would have ended there.
        const auto told = group_->apply(what);
        if (told != expected)
            return broke(
              "applied " + text_of(told) + ", not " + text_of(expected));
        if (auto why = model_.differs_from(group_->objects); !why.empty())
            return broke(std::move(why));
        if (!told) {
            ++report_.defects;
            return;
        }
        ++(
          told->result == model::metadata_result::applied ? report_.applied
                                                          : report_.refused);
        report_.log.push_back(flat(*raw));
        report_.told.push_back(told);
    }

    void begin_walk() {
        as_it_was_ = group_->snapshot();
        walk_.emplace(group_->objects, group_->account, group_->at);
        ++report_.walks;
    }
    void end_walk() {
        if (!walk_) return;
        if (pages_of(*walk_) != as_it_was_)
            broke("a walk shows what was changed after it began");
        walk_.reset();
        look();
    }
    void look() {
        const std::array<const group_objects*, 1> all{&group_->objects};
        const std::array<const state_model*, 1> models{&model_};
        if (auto why = misexamined(all, models); !why.empty())
            broke(std::move(why));
        if (
          group_->account.held().value() != group_->objects.held()
          || group_->account.producers() != group_->objects.producers.size())
            broke("the account");
    }
    // As a start does that has no snapshot.
    void replay() {
        bare_group again{vnode};
        for (std::size_t i = 0; i != report_.log.size(); ++i) {
            const auto what = decode_command(buffer(report_.log[i]));
            if (!what || again.apply(*what) != report_.told[i])
                return broke("a replay answers otherwise");
        }
        if (bytes_of(again.snapshot()) != bytes_of(group_->snapshot()))
            broke("a replay makes another state");
    }

    std::span<const std::uint8_t> bytes_;
    state_history_report& report_;
    draws ids_{97};
    std::unique_ptr<bare_group> group_;
    state_model model_{0, 1};
    model::tenant_id tenant_;
    std::vector<std::pair<model::topic_id, model::range_id>> topics_;
    std::vector<model::producer_id> producers_;
    std::vector<model::command_id> requests_;
    std::vector<page> as_it_was_;
    std::optional<state_walk> walk_;
};
} // namespace

std::string text_of(const command_verdict& of) {
    if (!of) return "defect-" + std::to_string(static_cast<int>(of.error()));
    constexpr std::string_view digits = "0123456789abcdef";
    auto text = std::to_string(static_cast<int>(of->result)) + "-";
    for (const auto octet : of->value) {
        text += digits[octet >> 4U];
        text += digits[octet & 0xfU];
    }
    return text;
}

state_history_report run_state_history(std::span<const std::uint8_t> bytes) {
    state_history_report report;
    run{bytes, report}.go();
    return report;
}

} // namespace kwaque::metadata::testing
