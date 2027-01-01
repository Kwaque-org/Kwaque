#include "src/simulation/tests/metadata_checker.h"

#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/proposer.h"
#include "src/metadata/service.h"
#include "src/metadata/tests/state_model.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::simulation::testing {
using metadata::command_outcome;
using metadata::command_verdict;
using metadata::testing::state_model;

vnode_checker::vnode_checker(std::uint32_t number, std::uint32_t ring)
  : possible_{possibility{state_model{number, ring}, {}}} {}

vnode_checker::handle vnode_checker::ask(asked_of_vnode what) {
    if (const auto* made = std::get_if<metadata::create_topic>(&what.what))
        own_.push_back(made->topic);
    under_way_.emplace(next_, std::move(what));
    return next_++;
}

vnode_checker::effect
vnode_checker::take(state_model& of, const asked_of_vnode& asked, bool old) {
    return std::visit(
      [&]<typename Body>(const Body& body) -> effect {
          if constexpr (std::is_same_v<Body, metadata::create_topic>)
              return of.create(asked.request, body, 0);
          else if constexpr (std::is_same_v<Body, metadata::seal_topic>)
              return command_verdict{
                of.seal(asked.request, body.topic, body.expected.value(), 0)};
          else if constexpr (std::is_same_v<Body, metadata::delete_topic>)
              return command_verdict{
                of.remove(asked.request, body.topic, body.expected.value(), 0)};
          else if constexpr (std::is_same_v<Body, metadata::topic_sealed>)
              return command_verdict{of.sealed(body.topic, 0)};
          else if constexpr (std::is_same_v<Body, metadata::purge_topic>)
              return command_verdict{of.purge(body.topic)};
          else if constexpr (std::is_same_v<Body, metadata::topic_alteration>)
              return command_verdict{alter(of, body)};
          else if constexpr (requires { of.apply(body, 0, asked.request); })
              return command_verdict{of.apply(
                body, old ? std::uint64_t{1} << 62U : 0, asked.request)};
          else if constexpr (requires { of.apply(body, 0); })
              return command_verdict{of.apply(body, 0)};
          else {
              std::optional<model::topic_id> topic;
              if constexpr (std::is_same_v<Body, read_name>)
                  topic = of.named(body.tenant, body.name);
              else
                  topic = body.topic;
              if (!topic || !of.topics().contains(*topic)) return read{};
              const auto& found = of.topics().at(*topic);
              return read{
                true,
                *topic,
                found.state,
                found.epoch,
                found.version,
                found.tenant,
                found.name,
                found.creator,
                found.policy,
                found.answers};
          }
      },
      asked.what);
}

// As the broker resolves it over the policy that the topic has, with the
// broker's own defaults and its largest batch.
metadata::command_answer
vnode_checker::alter(state_model& of, const metadata::topic_alteration& what) {
    using enum model::metadata_result;
    const auto answer = [](model::metadata_result with, auto number) {
        return metadata::command_answer::with(
          with, static_cast<std::uint64_t>(number));
    };
    const auto defaults
      = model::topic_policy::make(model::standard_topic_policy).value();
    // Whether the policy matters at all.
    auto tried = of;
    const auto told = tried.alter(
      what.request, what.topic, what.expected.value(), defaults);
    if (told.result != applied || tried == of) return told;
    const auto& found = of.topics().at(what.topic);
    const auto takes = [](byte_count segment) { return segment; };
    const auto policy = model::resolve_policy(
      &found.policy,
      what.policy,
      what.reset,
      defaults,
      {model::standard_topic_policy.maximum_batch_bytes, takes});
    if (!policy)
        return metadata::command_answer::invalid(
          policy.error().field, policy.error().most);
    if (*policy == found.policy) return answer(applied, found.version);
    const auto less = [&](model::policy_field field) {
        return policy->values().number(field)
               < found.policy.values().number(field);
    };
    // Of the window only where something would go by its size but for that.
    const bool by_size = policy->values().retention_bytes
                         != model::unlimited_bytes;
    if (!what.may_expire_data)
        for (const auto field :
             {model::policy_field::retention_time,
              model::policy_field::retention_bytes,
              model::policy_field::retry_window})
            if (
              less(field)
              && (field != model::policy_field::retry_window || by_size))
                return answer(would_expire_data, field);
    return of.alter(what.request, what.topic, what.expected.value(), *policy);
}

void vnode_checker::put(std::vector<possibility>& into, possibility one) {
    if (std::ranges::find(into, one) == into.end())
        into.push_back(std::move(one));
}

// Every order of what is under way, and every part of it that may not have
// happened yet.
void vnode_checker::close_over() {
    for (std::size_t i = 0; i != possible_.size(); ++i) {
        if (possible_.size() > 20'000)
            throw std::length_error{"too much is under way to be judged"};
        for (const auto& [which, asked] : under_way_) {
            if (possible_[i].done.contains(which)) continue;
            const bool ages = std::holds_alternative<metadata::expire_segments>(
              asked.what);
            for (const bool old : {false, true}) {
                if (old && !ages) continue;
                auto next = possible_[i];
                next.done.emplace(which, take(next.model, asked, old));
                put(possible_, std::move(next));
            }
        }
    }
}

template<typename Which>
bool vnode_checker::leave(const char* why, Which&& which) {
    std::vector<possibility> left;
    for (auto& one : possible_)
        if (which(one)) put(left, std::move(one));
    if (left.empty()) {
        why_ = why;
        return false;
    }
    possible_ = std::move(left);
    return true;
}

bool vnode_checker::is_own(const model::topic_id& id) const {
    return std::ranges::find(own_, id) != own_.end();
}
bool vnode_checker::name_topic(
  possibility& of,
  model::topic_id expected,
  const model::topic_id& seen) const {
    if (expected == seen) return true;
    // One topic has one identity, and one identity is of one topic.
    if (!is_own(expected) || of.model.topics().contains(seen)) return false;
    of.model.is_known_as(expected, seen);
    for (auto& [which, had] : of.done) {
        if (auto* looked = std::get_if<read>(&had)) {
            if (looked->topic == expected) looked->topic = seen;
        } else if (
          auto& told = std::get<command_verdict>(had);
          told && told->topic() == expected) {
            told = metadata::command_answer::with(told->result, seen);
        }
    }
    return true;
}

bool vnode_checker::ended(handle which, model::proposer_outcome how) {
    using enum model::proposer_outcome;
    if (
      how == timed_out_after_acceptance || how == closed_after_acceptance
      || how == aborted_after_acceptance)
        return true;
    under_way_.erase(which);
    return leave(
      "what was said not to have happened has",
      [&](const possibility& one) { return !one.done.contains(which); });
}

bool vnode_checker::answered(handle which, const command_outcome& told) {
    if (!told) return ended(which, told.error());
    close_over();
    const bool creates = std::holds_alternative<metadata::create_topic>(
      under_way_.at(which).what);
    under_way_.erase(which);
    using enum model::metadata_result;
    return leave(
      "no order of the commands has this answer", [&](possibility& one) {
          const auto at = one.done.find(which);
          if (at == one.done.end()) return false;
          const auto expected = std::get<command_verdict>(at->second);
          one.done.erase(at);
          if (!expected || expected->result != told->result) return false;
          if (
            creates
            && (told->result == applied || told->result == same_request))
              return name_topic(one, expected->topic(), told->topic());
          return *expected == *told;
      });
}

bool vnode_checker::answered(handle which, const metadata::topic_found& told) {
    if (!told) {
        // A read that ended leaves nothing behind.
        static_cast<void>(
          ended(which, model::proposer_outcome::closed_before_acceptance));
        return true;
    }
    close_over();
    under_way_.erase(which);
    return leave(
      "no order of the commands has this to read", [&](possibility& one) {
          const auto at = one.done.find(which);
          if (at == one.done.end()) return false;
          const auto expected = std::get<read>(at->second);
          one.done.erase(at);
          if (expected.there != told->has_value()) return false;
          return !expected.there
               || (expected.state == (*told)->state
                   && expected.epoch == (*told)->epoch.value()
                   && expected.version == (*told)->policy_version.value()
                   && expected.tenant == (*told)->tenant
                   && expected.name == (*told)->name.text()
                   && expected.creator == (*told)->creating_command
                   && expected.policy == (*told)->policy
                   && std::ranges::equal(
                     expected.answers,
                     (*told)->answers,
                     [](const auto& one, const auto& kept) {
                         return one.request == kept.command
                                && one.change == kept.change
                                && one.epoch == kept.epoch.value()
                                && one.version == kept.version.value();
                     })
                   && name_topic(one, expected.topic, (*told)->id));
      });
}

void vnode_checker::range_is(
  const model::topic_id& topic, const model::range_id& range) {
    static_cast<void>(leave("", [&](possibility& one) {
        one.model.range_is_known_as(topic, range);
        return true;
    }));
}

void vnode_checker::life_ended() {
    close_over();
    under_way_.clear();
    static_cast<void>(leave("", [](possibility& one) {
        one.done.clear();
        return true;
    }));
}

bool vnode_checker::is_seen(const metadata::group_objects& of) {
    std::string last;
    const bool one_is = leave("", [&](possibility& one) {
        one.model.is_seen_as(of);
        last = one.model.differs_from(of, false);
        return last.empty();
    });
    if (!one_is) why_ = "a state that no order of the commands makes: " + last;
    return one_is;
}

} // namespace kwaque::simulation::testing
