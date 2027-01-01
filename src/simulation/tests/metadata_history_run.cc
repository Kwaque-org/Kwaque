#include "src/simulation/tests/metadata_history_run.h"

#include "src/base/units.h"
#include "src/metadata/capacity.h"
#include "src/metadata/commands.h"
#include "src/metadata/commands_next.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects_examine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/proposer.h"
#include "src/metadata/service.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/metadata/tests/state_fixture.h"
#include "src/metadata/tests/state_model.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/vnode.h"
#include "src/raft/group_log.h"
#include "src/raft/group_snapshots.h"
#include "src/raft/snapshot_source.h"
#include "src/raft/tests/journal_contract.h"
#include "src/runtime/time.h"
#include "src/runtime/waiting.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/tests/metadata_checker.h"
#include "src/simulation/tests/metadata_plane.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <list>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::simulation::testing {
namespace {
using metadata::command_outcome;
using metadata::topic_found;
using metadata::testing::draws;
using metadata::testing::identity;
using metadata::testing::named;

class broken final : public std::runtime_error {
public:
    broken(std::string word, const std::string& about)
      : std::runtime_error(about)
      , word_(std::move(word)) {}
    [[nodiscard]] const std::string& word() const noexcept { return word_; }

private:
    std::string word_;
};

enum class act : std::uint8_t {
    // `a` picks the name and `b` the shard that is asked; `b` / 4 how.
    create,
    seal,
    remove,
    sealed,
    purge,
    // To a range, as whoever writes to it or a start would say next, by what
    // the state was a moment ago.
    write,
    // What is still to be done for a topic, by the function that says so.
    owed,
    // Of a topic's policy; `b` / 32 says what is asked.
    alter,
    // A new producer, another epoch of one that is there, and its end.
    begin_producer,
    raise_producer,
    close_producer,
    // A client's request of before, as it was.
    again,
    read_topic,
    read_name,
    // `a` % 32 + 1 events of the world.
    advance,
    settle,
    // A second, or minutes.
    pass,
    // The caller of one that is under way goes, by its abort or its deadline.
    leave,
    snapshot,
    restart,
    // The power goes so many events from now, or now.
    crash_soon,
    crash,
};
constexpr std::array acts{
  act::create,         act::create,         act::create,
  act::create,         act::create,         act::seal,
  act::seal,           act::seal,           act::remove,
  act::remove,         act::remove,         act::remove,
  act::sealed,         act::sealed,         act::purge,
  act::purge,          act::again,          act::again,
  act::again,          act::again,          act::read_topic,
  act::read_name,      act::advance,        act::advance,
  act::settle,         act::settle,         act::pass,
  act::snapshot,       act::snapshot,       act::restart,
  act::crash_soon,     act::crash_soon,     act::crash,
  act::leave,          act::leave,          act::write,
  act::write,          act::write,          act::write,
  act::write,          act::write,          act::write,
  act::write,          act::write,          act::write,
  act::write,          act::write,          act::owed,
  act::owed,           act::owed,           act::owed,
  act::begin_producer, act::raise_producer, act::raise_producer,
  act::close_producer, act::alter,          act::alter,
  act::alter};

class history final {
public:
    history(
      const metadata_history_how& how,
      std::span<const std::uint8_t> calls,
      metadata_history_report& report)
      : how_(how)
      , calls_(calls)
      , report_(report)
      , plane_(
          std::make_unique<metadata_plane>(metadata_plane::options{
            .shards = how.shards,
            .ring = how.ring,
            .units = how.units,
            .seed = how.seed,
            .state = byte_count{16_MiB},
            .write_takes = how.slow ? std::optional{runtime::duration_of(
                                        std::chrono::microseconds{20})}
                                    : std::nullopt,
            .files = how.files,
            .kept = how.kept}))
      , ids_(how.seed) {
        for (std::uint32_t i = 0; i != how.ring; ++i)
            checkers_.emplace_back(i, how.ring);
        if (!how.mixed) {
            acts_.assign(acts.begin(), acts.end());
        } else {
            draws mix{how.seed * 31};
            constexpr std::array<int, 5> often{0, 1, 2, 4, 8};
            for (auto one = act::create; one <= act::crash;
                 one = static_cast<act>(static_cast<int>(one) + 1))
                acts_.insert(
                  acts_.end(),
                  static_cast<std::size_t>(often[mix.below(often.size())])
                    + (one == act::create ? 2U : 0U),
                  one);
        }
        for (std::uint32_t i = 0; i != how.shards; ++i)
            writing_.push_back(seastar::make_lw_shared<bool>(false));
    }

    void run() {
        try {
            go();
        } catch (...) {
            const auto why = std::current_exception();
            leave();
            std::rethrow_exception(why);
        }
    }

    // As the choices have it. What went wrong is thrown.
    void order(storage::testing::choice_stack& choices, bool all) {
        try {
            in_order(choices, all);
        } catch (...) {
            const auto why = std::current_exception();
            leave();
            std::rethrow_exception(why);
        }
    }

private:
    // Two creations of one name, the first of them twice, and the deletion of
    // whichever topic is there by then.
    enum class item : std::uint8_t { create, copy, other, remove };
    void in_order(storage::testing::choice_stack& choices, bool all) {
        const request one{identity<model::command_id>(ids_), 0, "n0"};
        const request other{identity<model::command_id>(ids_), 0, "n0"};
        std::vector<item> left{
          item::create, item::copy, item::other, item::remove};
        std::vector<item> ordered;
        std::vector<int> gaps;
        // Between any two: nothing, some of the way, or an answer.
        const int whole = all ? choices.choose_up_to(2)
                              : 2 * choices.choose_up_to(1);
        while (!left.empty()) {
            // A deletion does not come first: nobody knows of a topic.
            const auto last = static_cast<int>(left.size())
                              - (ordered.empty() ? 2 : 1);
            const auto next = choices.choose_up_to(last);
            ordered.push_back(left[static_cast<std::size_t>(next)]);
            left.erase(left.begin() + next);
            gaps.push_back(left.empty() ? 0 : whole);
        }
        const auto moment = choices.choose();
        plane_->start();
        tenant_ = plane_->on(
          0, [this] { return plane_->at(0).default_tenant(); });
        plane_->events_left = static_cast<std::uint64_t>(moment)
                              * (all ? 1U : 11U);
        const auto go_on = [this] {
            hear();
            if (plane_->down()) come_back();
        };
        const auto remove = [this] {
            if (const auto* topic = known(0))
                change(
                  {identity<model::command_id>(ids_),
                   vnode(model::key_hash(topic->id)),
                   metadata::delete_topic{
                     topic->id, metadata::testing::epoch(topic->epoch), {}}},
                  0);
        };
        for (std::size_t i = 0; i != ordered.size(); ++i) {
            if (ordered[i] == item::remove)
                remove();
            else
                create(
                  ordered[i] == item::other ? other : one,
                  ordered[i] == item::create ? 0 : 1);
            if (gaps[i] == 2) settle();
            for (int step = 0; gaps[i] == 1 && step != 8 && !plane_->down();
                 ++step)
                plane_->step();
            go_on();
        }
        // And through a snapshot, up to its marker.
        snapshot(0);
        settle();
        while (!plane_->down() && *writing_[0])
            plane_->step();
        go_on();
        remove();
        settle();
        go_on();
        // Every moment there is was one of those that the power went at.
        if (plane_->events_left) choices.mark_last_choice();
        plane_->events_left.reset();
        ask_again(one, 0);
        ask_again(other, 1);
        settle();
        restart();
        end();
    }
    // What cannot be closed is left behind: it would end the process, and with
    // it what went wrong before.
    void leave() noexcept {
        try {
            flying_.clear();
            if (plane_->down())
                plane_->power_back();
            else
                plane_->close();
        } catch (...) {
            static_cast<void>(plane_.release());
        }
    }
    void go() {
        plane_->start();
        tenant_ = plane_->on(
          0, [this] { return plane_->at(0).default_tenant(); });
        for (std::size_t i = 0; i + 3 <= calls_.size(); i += 3) {
            call(acts_[calls_[i] % acts_.size()], calls_[i + 1], calls_[i + 2]);
            if (how_.apart) settle();
            hear();
            if (plane_->down()) come_back();
        }
        plane_->events_left.reset();
        settle();
        // Whoever asks again is told what it was told, as long as it is known.
        for (std::size_t i = 0; i != asked_.size() && i != 8; ++i) {
            ask_again(asked_[asked_.size() - 1 - i], 0);
            settle();
        }
        restart();
        end();
    }

    struct flight final {
        std::uint32_t vnode;
        vnode_checker::handle which;
        std::variant<
          seastar::future<command_outcome>,
          seastar::future<topic_found>>
          told;
        // Of one whose caller may go, and whether it did.
        seastar::lw_shared_ptr<seastar::abort_source> abort{};
        std::uint32_t asked{0};
        bool gone{false};
        // To a range.
        bool writes{false};
    };
    // A client's request that may come again.
    struct request final {
        model::command_id id;
        std::uint32_t vnode;
        std::variant<
          std::string,
          metadata::change_body,
          metadata::topic_alteration>
          what;
    };

    [[nodiscard]] std::uint32_t shard(std::uint8_t of) const {
        return of % how_.shards;
    }
    [[nodiscard]] std::uint32_t vnode(std::uint64_t hash) const {
        return model::vnode_of(how_.ring, hash);
    }
    // Every other call has a caller that may go.
    template<typename Func>
    auto ask(std::uint32_t shard, Func what) {
        asks_ = shard;
        abort_ = report_.commands % 2 == 0 || how_.apart
                   ? nullptr
                   : seastar::make_lw_shared<seastar::abort_source>();
        return plane_->asked(
          shard, [this, shard, what, abort = abort_]() mutable {
              return what(
                plane_->requests(shard),
                metadata::proposal_terms{.abort = abort ? &*abort : nullptr});
          });
    }

    void call(act what, std::uint8_t a, std::uint8_t b) {
        const auto of = shard(b);
        switch (what) {
        case act::create:
            return create(
              {identity<model::command_id>(ids_),
               0,
               "n" + std::to_string(a % 6)},
              of);
        case act::seal:
        case act::remove: {
            const auto* topic = known(a);
            if (!topic) return;
            const auto now = b / 4 % 8;
            // As it was seen last, or not.
            const auto seen = metadata::testing::epoch(
              now == 0   ? topic->epoch + 1
              : now == 1 ? 1
                         : topic->epoch);
            metadata::change_body body = metadata::seal_topic{
              topic->id, seen, {}};
            if (what == act::remove)
                body = metadata::delete_topic{topic->id, seen, {}};
            return change(
              {identity<model::command_id>(ids_),
               vnode(model::key_hash(topic->id)),
               body},
              of);
        }
        case act::sealed:
        case act::purge: {
            const auto* topic = known(a);
            if (!topic) return;
            if (what == act::sealed)
                return step(metadata::topic_sealed{topic->id}, of);
            return step(metadata::purge_topic{topic->id}, of);
        }
        case act::write:
            // A few one after another, each by what the last one came to or
            // before that is known.
            for (unsigned i = 0; i != 1 + a / 4 % 4 && !plane_->down(); ++i) {
                write(a, b + i * 7U, of);
                if (how_.apart || b / 4 % 4 != 0) settle();
            }
            return;
        case act::owed:
            return take_next_step(a, of);
        case act::alter: {
            const auto* topic = known(a);
            if (!topic) return;
            const auto now = b / 4 % 8;
            metadata::topic_alteration body{
              .request = identity<model::command_id>(ids_),
              .topic = topic->id,
              .expected = model::policy_version::make(
                            now == 0   ? topic->version + 1
                            : now == 1 ? 1
                                       : topic->version)
                            .value(),
              .may_expire_data = a / 16 % 2 == 0};
            // Few segments whatever it comes to.
            switch (b / 32) {
            case 0:
            case 1:
                body.policy.name(
                  model::policy_field::retention_time, (1 + a / 32) * minute);
                break;
            case 2:
                body.policy.name(
                  model::policy_field::retention_bytes,
                  model::standard_topic_policy.segment_bytes.value());
                break;
            case 3:
                body.reset.add(model::policy_field::retention_bytes);
                break;
            case 4:
                // Somebody named a lifetime of a minute.
                body.policy.name(
                  model::policy_field::segment_lifetime, 9 * minute);
                break;
            case 5:
                body.policy.name(
                  model::policy_field::retry_window, (1 + a / 4 % 3) * minute);
                break;
            default:
                body.policy.name(
                  model::policy_field::retry_depth, 1 + a / 4 % 8);
            }
            return alter(
              {body.request, vnode(model::key_hash(topic->id)), body}, of);
        }
        case act::begin_producer:
            return begin_producer();
        case act::raise_producer:
        case act::close_producer:
            if (!producers_.empty())
                use_producer(
                  producers_[a % producers_.size()], b / 4, of, what);
            return;
        case act::again:
            if (!asked_.empty()) ask_again(asked_[a % asked_.size()], of);
            return;
        case act::read_topic: {
            const auto* topic = known(a);
            if (!topic) return;
            const auto id = topic->id;
            const auto at = vnode(model::key_hash(id));
            const auto which = checkers_[at].ask({{}, read_topic{id}});
            return fly(
              at, which, ask(of, [id](auto& service, const auto& terms) {
                  return service.find(id, terms);
              }));
        }
        case act::read_name: {
            const auto name = "n" + std::to_string(a % 6);
            const auto at = vnode_of_name(name);
            const auto which = checkers_[at].ask(
              {{}, read_name{tenant_, name}});
            return fly(
              at, which, ask(of, [name](auto& service, const auto& terms) {
                  return service.find(std::nullopt, named(name), terms);
              }));
        }
        case act::advance:
            for (unsigned i = 0; i != a % 32U + 1 && !plane_->down(); ++i)
                plane_->step();
            return;
        case act::settle:
            return settle();
        case act::pass:
            return plane_->pass(
              a % 4 == 0 ? runtime::duration_of(std::chrono::minutes{1 + b % 7})
                         : runtime::duration_of(std::chrono::seconds{1}));
        case act::leave: {
            const auto one = std::ranges::find_if(
              flying_, [](const auto& of) { return of.abort && !of.gone; });
            if (one == flying_.end()) return;
            one->gone = true;
            ++report_.left;
            // On the shard that it asked.
            return plane_->on(one->asked, [abort = one->abort, a] {
                if (a % 2 == 0)
                    abort->request_abort();
                else
                    abort->request_abort_ex(runtime::deadline_exceeded());
            });
        }
        case act::snapshot:
            return snapshot(a % how_.ring);
        case act::restart:
            return a % 2 == 0 ? restart() : stop_at_once();
        case act::crash_soon:
            if (how_.apart) return;
            plane_->events_left = a % 64U;
            // And once or twice more while the next start mends what it finds.
            if (b % 2 == 0) cut_again_.assign(1 + b / 2 % 2, b / 4);
            return;
        case act::crash:
            return plane_->lose_power();
        }
    }

    // What the broker has, as a worker on the shard of a topic sees it.
    template<typename Look>
    auto peek(std::uint64_t hash, Look look) {
        const auto number = vnode(hash);
        const auto of = number % how_.shards;
        return plane_->on(of, [&] {
            return look(*plane_->at(of).machine().objects(
              {raft::group_kind::vnode, number}));
        });
    }
    // The range of a topic that a client knows, which the model is told of.
    const metadata::range* range_of(std::uint8_t which) {
        const auto* topic = known(which);
        if (!topic) return nullptr;
        const auto id = topic->id;
        const auto hash = model::key_hash(id);
        const auto range = peek(hash, [&](const auto& objects) {
            std::optional<model::range_id> found;
            objects.topic_ranges.each(
              metadata::topic_range_key{id, {}},
              [&](const auto& key, const auto&) {
                  if (key.topic == id) found = key.range;
                  return false;
              });
            return found;
        });
        if (!range) return nullptr;
        checkers_[vnode(hash)].range_is(id, *range);
        found_ = peek(hash, [&](const auto& objects) {
            const auto* there = objects.ranges.find(*range);
            return there ? std::optional{*there} : std::nullopt;
        });
        return found_ ? &*found_ : nullptr;
    }
    void write(std::uint8_t which, unsigned how, std::uint32_t of) {
        const auto* range = range_of(which);
        if (!range) return;
        draws from{which * 1'024U + how};
        std::visit(
          [&]<typename Body>(const Body& body) {
              constexpr bool asked
                = std::is_same_v<Body, metadata::trim_range>
                  || std::is_same_v<Body, metadata::declare_lost>;
              if constexpr (asked)
                  change(
                    {identity<model::command_id>(ids_),
                     vnode(model::key_hash(body.range)),
                     metadata::change_body{body}},
                    of);
              else if constexpr (requires { body.range; })
                  step(body, of);
          },
          metadata::testing::said_to(
            *range, from, identity<model::segment_id>(ids_)));
    }
    // Its identity says which vnode it lies in, so it is drawn here and the
    // command proposed where that is.
    void begin_producer() {
        const auto id = identity<model::producer_id>(ids_);
        const auto at = vnode(model::key_hash(id));
        const metadata::init_producer body{id, tenant_, {}, true};
        const auto which = checkers_[at].ask({{}, body});
        const auto of = at % how_.shards;
        producers_.push_back(id);
        fly(at, which, ask(of, [this, of, at, body](auto&, const auto& terms) {
                return plane_->at(of).proposes()->commit(
                  {raft::group_kind::vnode, at}, body, std::nullopt, terms);
            }));
        if (!flying_.empty()) flying_.back().writes = true;
    }
    // As a client that saw its last epoch, or an older one, or says none.
    void use_producer(
      const model::producer_id& id, unsigned how, std::uint32_t of, act what) {
        const auto at = vnode(model::key_hash(id));
        const auto& held = checkers_[at].state().producers();
        const auto there = held.find(id);
        const auto seen = model::producer_epoch::make(
                            there == held.end() ? 1
                            : how % 4 == 1      ? there->second.last
                            : how % 4 == 2      ? there->second.epoch + 1
                                                : there->second.epoch)
                            .value_or(model::producer_epoch{});
        if (what == act::close_producer) {
            if (!seen.is_valid()) return;
            const metadata::producer_at one{id, seen};
            const auto which = checkers_[at].ask(
              {{},
               metadata::expire_producers{
                 metadata::expiry_reason::closed, {}, {one}}});
            fly(at, which, ask(of, [one](auto& service, const auto& terms) {
                    return service.close_producer(one, terms);
                }));
        } else {
            const bool none = how % 4 == 3 || !seen.is_valid();
            const auto expected = none ? model::producer_epoch{} : seen;
            const auto which = checkers_[at].ask(
              {{}, metadata::init_producer{id, tenant_, expected, false}});
            const metadata::producer_start asks{
              .producer = id,
              .tenant = {},
              .expected = none ? std::nullopt : std::optional{seen}};
            fly(at, which, ask(of, [asks](auto& service, const auto& terms) {
                    return service.begin_producer(asks, terms)
                      .then([](metadata::producer_answer told) {
                          return told.outcome;
                      });
                }));
        }
        if (!flying_.empty()) flying_.back().writes = true;
    }
    void take_next_step(std::uint8_t which, std::uint32_t of) {
        const auto* range = range_of(which);
        const auto* topic = known(which);
        if (!topic) return;
        const auto id = topic->id;
        const auto found = peek(model::key_hash(id), [&](const auto& objects) {
            const auto* there = objects.topics.find(id);
            return there ? std::optional{*there} : std::nullopt;
        });
        if (!found) return;
        const bool unfinished = range
                                && metadata::is_unfinished(
                                  found->state, *range);
        auto next = metadata::next_step(found->state, unfinished ? 1 : 0);
        if (!next && range)
            next = metadata::next_step(
              found->state, found->policy_version, *range);
        if (!next) return;
        switch (*next) {
        case metadata::workflow_step::seal_range:
            return step(metadata::seal_range{range->id}, of);
        case metadata::workflow_step::delete_range:
            return step(metadata::delete_range{range->id}, of);
        case metadata::workflow_step::topic_sealed:
            return step(metadata::topic_sealed{id}, of);
        case metadata::workflow_step::purge_topic:
            return step(metadata::purge_topic{id}, of);
        case metadata::workflow_step::update_range_policy:
            return step(
              metadata::update_range_policy{
                range->id, found->policy_version, found->policy},
              of);
        }
    }

    [[nodiscard]] std::uint32_t vnode_of_name(const std::string& name) const {
        const auto held = named(name);
        return vnode(model::key_hash(model::name_key{tenant_, held}));
    }

    template<typename Told>
    void fly(
      std::uint32_t at,
      vnode_checker::handle which,
      seastar::future<Told> told) {
        ++report_.commands;
        flying_.push_back(
          {at, which, std::move(told), std::exchange(abort_, nullptr), asks_});
        // Few at a time, so that what they may have done can be told.
        while (flying_.size() > 4 && !plane_->down()) {
            wait_for(flying_.front());
            hear();
        }
        if (left_open_ > 2 && !plane_->down()) rest();
    }
    void create(request what, std::uint32_t of) {
        const auto name = std::get<std::string>(what.what);
        what.vnode = vnode_of_name(name);
        // Of the fewest segments, so that no ledger is ever full of them.
        const metadata::topic_creation body{
          .request = what.id, .name = named(name), .policy = policy()};
        const auto which = checkers_[what.vnode].ask(
          {what.id,
           metadata::create_topic{
             identity<model::topic_id>(ids_),
             tenant_,
             named(name),
             identity<model::range_id>(ids_),
             whole_policy(),
             {}}});
        asked_.push_back(what);
        fly(
          what.vnode, which, ask(of, [body](auto& service, const auto& terms) {
              return service.create(body, terms);
          }));
    }
    void change(const request& what, std::uint32_t of) {
        const auto body = std::get<metadata::change_body>(what.what);
        const auto which = checkers_[what.vnode].ask(
          std::visit(
            [&](const auto& one) { return asked_of_vnode{what.id, one}; },
            body));
        asked_.push_back(what);
        fly(
          what.vnode,
          which,
          ask(of, [id = what.id, body](auto& service, const auto& terms) {
              return service.change(id, body, terms);
          }));
        if (!flying_.empty())
            flying_.back().writes = std::visit(
              [](const auto& one) { return requires { one.range; }; }, body);
    }
    void alter(const request& what, std::uint32_t of) {
        const auto body = std::get<metadata::topic_alteration>(what.what);
        const auto which = checkers_[what.vnode].ask({what.id, body});
        asked_.push_back(what);
        fly(
          what.vnode, which, ask(of, [body](auto& service, const auto& terms) {
              return service.alter(body, terms)
                .then([](metadata::alteration_outcome told) -> command_outcome {
                    if (!told) return std::unexpected(told.error());
                    return told->answer;
                });
          }));
    }
    void ask_again(request what, std::uint32_t of) {
        if (std::holds_alternative<std::string>(what.what))
            create(std::move(what), of);
        else if (std::holds_alternative<metadata::topic_alteration>(what.what))
            alter(what, of);
        else
            change(what, of);
    }
    template<typename Step>
    void step(const Step& what, std::uint32_t of) {
        const auto at = [&] {
            if constexpr (requires { what.range; })
                return vnode(model::key_hash(what.range));
            else
                return vnode(model::key_hash(what.topic));
        }();
        const auto which = checkers_[at].ask({{}, what});
        fly(at, which, ask(of, [what](auto& service, const auto& terms) {
                return service.step(what, terms.abort);
            }));
        if constexpr (requires { what.range; })
            if (!flying_.empty()) flying_.back().writes = true;
    }
    // Records are kept for as long as time passes in some steps, and not in
    // others.
    static constexpr std::uint64_t minute = 60'000'000'000;
    static model::topic_policy_values policy() {
        model::topic_policy_values of;
        of.name(model::policy_field::segment_lifetime, minute);
        of.name(model::policy_field::retention_time, minute);
        return of;
    }
    // As the broker fills it in.
    static model::topic_policy whole_policy() {
        auto of = model::standard_topic_policy;
        of.name(model::policy_field::segment_lifetime, minute);
        of.name(model::policy_field::retention_time, minute);
        of.assign(model::policy_field::retry_window, minute);
        return model::topic_policy::make(of).value();
    }

    void wait_for(const flight& one) {
        const auto there = [&one] {
            return std::visit(
              [](const auto& told) { return told.available(); }, one.told);
        };
        for (std::uint64_t steps = 0; !there(); ++steps) {
            if (steps == 200'000) throw broken{"hang", "a call has no answer"};
            plane_->step();
        }
    }
    // Until nothing is under way, what a caller left included: it has happened
    // by then, or never will.
    void rest() {
        settle();
        plane_->quiet();
        if (plane_->down()) return;
        for (auto& one : checkers_)
            one.life_ended();
        left_open_ = 0;
    }
    // Every answer that has come.
    void hear() {
        for (auto one = flying_.begin(); one != flying_.end();) {
            const bool told = std::visit(
              [&](auto& told) {
                  if (!told.available()) return false;
                  judge(*one, told.get());
                  return true;
              },
              one->told);
            one = told ? flying_.erase(one) : std::next(one);
        }
    }
    template<typename Told>
    void judge(const flight& one, const Told& told) {
        auto& by = checkers_[one.vnode];
        if (told)
            ++report_.answered;
        else
            ++report_.open;
        if (!told && one.gone) ++left_open_;
        if (!told && !one.gone && !ending_ && !plane_->down())
            throw broken{
              "refused",
              "a call has no answer, outcome "
                + std::to_string(static_cast<int>(told.error()))
                + at_vnode(one.vnode)};
        if (!by.answered(one.which, told))
            throw broken{"answer", by.why() + at_vnode(one.vnode)};
        if constexpr (std::is_same_v<Told, command_outcome>) {
            if (
              one.writes && told
              && told->result == model::metadata_result::applied)
                ++report_.written;
            if (
              !one.writes && told
              && (told->result == model::metadata_result::applied || told->result == model::metadata_result::same_request)
              && !told->topic().is_nil())
                learn(told->topic());

        } else if (told && *told) {
            learn((*told)->id);
        }
    }
    static std::string at_vnode(std::uint32_t of) {
        return " (vnode " + std::to_string(of) + ")";
    }

    // What a client knows of a topic: its identity, and its epoch as one that
    // looked last would have it.
    struct seen_topic final {
        model::topic_id id;
        std::uint64_t epoch, version;
    };
    void learn(const model::topic_id& id) {
        if (!std::ranges::contains(topics_, id)) topics_.push_back(id);
    }
    const seen_topic* known(std::uint8_t of) {
        if (topics_.empty()) return nullptr;
        // The newest most of the time.
        const auto id = topics_[topics_.size() - 1 - of % 4 % topics_.size()];
        const auto& state = checkers_[vnode(model::key_hash(id))].state();
        const auto found = state.topics().find(id);
        const bool there = found != state.topics().end();
        seen_ = {
          id,
          there ? found->second.epoch : 1,
          there ? found->second.version : 1};
        return &seen_;
    }

    void settle() {
        while (!flying_.empty()) {
            wait_for(flying_.front());
            hear();
        }
    }
    void snapshot(std::uint32_t number) {
        const auto of = number % how_.shards;
        plane_->on(of, [this, of, number] {
            const auto group = plane_->at(of).log()->group(
              {raft::group_kind::vnode, number});
            // A shard writes one at a time.
            if (!group || *writing_[of]) return;
            *writing_[of] = true;
            static_cast<void>(
              plane_->at(of).snapshots()->write(*group).then_wrapped(
                [writing = writing_[of], told = told_](auto end) {
                    *writing = false;
                    if (end.failed()) {
                        end.ignore_ready_future();
                        ++told->refused;
                        return;
                    }
                    const auto how = end.get();
                    told->marked += how == raft::snapshot_end::marked ? 1 : 0;
                    told->refused += how == raft::snapshot_end::refused ? 1 : 0;
                }));
        });
    }

    // What the objects of each vnode are, without their group's time.
    std::vector<std::string> objects() {
        std::vector<std::string> all;
        for (std::uint32_t number = 0; number != how_.ring; ++number)
            all.push_back(plane_->on(number % how_.shards, [&] {
                return metadata::testing::objects_of(
                  *plane_->at(number % how_.shards)
                     .machine()
                     .objects({raft::group_kind::vnode, number}));
            }));
        return all;
    }
    // Everything that is there is as the answers leave it, and holds together.
    void look() {
        std::vector<const metadata::group_objects*> vnodes;
        std::vector<const metadata::testing::state_model*> models;
        for (std::uint32_t number = 0; number != how_.ring; ++number) {
            const auto* found = plane_->on(number % how_.shards, [&] {
                return plane_->at(number % how_.shards)
                  .machine()
                  .objects({raft::group_kind::vnode, number});
            });
            auto& by = checkers_[number];
            if (!found) throw broken{"state", "no vnode" + at_vnode(number)};
            if (!by.is_seen(*found))
                throw broken{"state", by.why() + at_vnode(number)};
            vnodes.push_back(found);
            models.push_back(&by.state());
        }
        if (
          const auto why = metadata::testing::misexamined(vnodes, models);
          !why.empty())
            throw broken{"examined", why};
        if (plane_->failures != 0)
            throw broken{
              "failed", "a journal with its device sound, " + plane_->failure};
        if (told_->refused != 0)
            throw broken{"failed", "a snapshot with room for it"};
        plane_->settle();
        metadata::planned_load planned;
        served_.resize(how_.shards);
        for (std::uint32_t of = 0; of != how_.shards; ++of) {
            // As the objects have it, whatever was counted.
            metadata::planned_load own;
            std::uint64_t held = 0;
            std::uint32_t groups = 1;
            // As the model says it, whatever was counted.
            metadata::object_counts counts;
            std::uint64_t producers = 0;
            for (std::uint32_t number = of; number < how_.ring;
                 number += how_.shards, ++groups) {
                own += vnodes[number]->planned(how_.shards);
                held += vnodes[number]->held();
                counts.topics += models[number]->topics().size();
                for (const auto& [id, one] : models[number]->ranges()) {
                    counts.ranges += one.state != model::range_state::sealed
                                       ? 1U
                                       : 0U;
                    counts.segments += one.segments.size();
                }
                producers += models[number]->producers().size();
            }
            const auto rest = metadata::group_machine::at_rest(groups).value();
            own.own += rest;
            plane_->on(of, [&] {
                const auto& machine = plane_->at(of).machine();
                if (machine.state().promised() != byte_count{})
                    throw broken{"ledger", "a promise is left"};
                if (machine.state().held().value() != held + rest)
                    throw broken{"ledger", "the state's account"};
                if (machine.planned() != own)
                    throw broken{"ledger", "what a shard is planned for"};
                const auto told = plane_->at(of).metrics();
                if (
                  metadata::object_counts{
                    told.topics, told.ranges, told.segments}
                    != counts
                  || told.producers != producers
                  || told.state_bytes != held + rest)
                    throw broken{"ledger", "what the metrics say there is"};
                const auto now = machine.newest().nanoseconds();
                if (now < served_[of])
                    throw broken{"state", "a shard's time went back"};
                served_[of] = now;
            });
            planned += own;
        }
        const auto ledger = plane_->on(
          0, [&] { return plane_->requests(0).ledger()->planned(); });
        if (ledger != planned)
            throw broken{
              "ledger",
              "the ledger has " + std::to_string(ledger.own) + " and "
                + std::to_string(ledger.shared) + ", the state "
                + std::to_string(planned.own) + " and "
                + std::to_string(planned.shared)};
    }

    // After each start.
    void count() {
        ++report_.lives;
        for (std::uint32_t number = 0; number != how_.ring; ++number)
            plane_->on(number % how_.shards, [&] {
                const auto group = plane_->at(number % how_.shards)
                                     .log()
                                     ->group({raft::group_kind::vnode, number});
                if (group && (*group)->snapshot()) ++report_.loaded;
            });
    }
    // Nothing that is under way is owed an answer from here to the next start.
    void end_life(bool well) {
        ending_ = true;
        left_open_ = 0;
        if (well)
            plane_->close();
        else
            plane_->power_back();
        settle();
        for (auto& one : checkers_)
            one.life_ended();
    }
    [[nodiscard]] bool start_again() {
        if (!plane_->try_start()) return false;
        ending_ = false;
        plane_->events_left.reset();
        count();
        look();
        return true;
    }

    void restart() {
        rest();
        if (plane_->down()) return come_back();
        // The power stays while the state is looked at, and may go in the stop.
        const auto cut = std::exchange(plane_->events_left, std::nullopt);
        look();
        const auto before = objects();
        plane_->events_left = cut;
        end_life(true);
        if (plane_->down() || !start_again()) return come_back();
        if (objects() != before)
            throw broken{
              "restart", "a start makes other objects than there were"};
    }
    // With calls still on their way, each of which is told what became of it.
    void stop_at_once() {
        end_life(true);
        if (plane_->down() || !start_again()) return come_back();
    }
    void come_back() {
        do {
            // All that were waiting are told as their shards end.
            end_life(false);
            // What a journal and its snapshots met with no power is no fault.
            plane_->failures = 0;
            marked_ += told_->marked;
            told_ = seastar::make_lw_shared<snapshots_told>();
            ++report_.crashes;
            if (!cut_again_.empty()) {
                plane_->events_left = cut_again_.back();
                cut_again_.pop_back();
            }
        } while (!start_again());
    }
    void end() {
        report_.snapshots += marked_ + told_->marked;
        for (const auto& one : checkers_)
            for (const auto& [id, topic] : one.state().topics())
                report_.topics.push_back(
                  topic.name + " "
                  + std::to_string(static_cast<int>(topic.state)) + " "
                  + std::to_string(topic.epoch));
        std::ranges::sort(report_.topics);
        plane_->close();
        ++report_.lives;
    }

    metadata_history_how how_;
    std::span<const std::uint8_t> calls_;
    metadata_history_report& report_;
    std::unique_ptr<metadata_plane> plane_;
    draws ids_;
    model::tenant_id tenant_;
    std::vector<vnode_checker> checkers_;
    std::list<flight> flying_;
    std::vector<request> asked_;
    std::vector<model::topic_id> topics_;
    std::vector<model::producer_id> producers_;
    seen_topic seen_{};
    std::optional<metadata::range> found_;
    // Of each shard, whether it writes a snapshot.
    std::vector<seastar::lw_shared_ptr<bool>> writing_;
    struct snapshots_told final {
        std::uint64_t marked{0}, refused{0};
    };
    seastar::lw_shared_ptr<snapshots_told> told_
      = seastar::make_lw_shared<snapshots_told>();
    std::uint64_t marked_{0};
    // Of the call that is being made.
    seastar::lw_shared_ptr<seastar::abort_source> abort_;
    std::uint32_t asks_{0};
    // Those whose caller left, since nothing was under way.
    std::uint32_t left_open_{0};
    std::vector<act> acts_;
    // The moments at which the next starts are cut.
    std::vector<std::uint64_t> cut_again_;
    // The shards end, and with them whatever is under way.
    bool ending_{false};
    // Of each shard, the time it had served by the last look.
    std::vector<std::uint64_t> served_;
};
} // namespace

namespace {
template<typename Run>
metadata_history_report reported(
  const metadata_history_how& how,
  std::span<const std::uint8_t> calls,
  Run&& run) {
    metadata_history_report report;
    std::optional<history> one;
    try {
        one.emplace(how, calls, report);
        run(*one);
    } catch (const broken& what) {
        report.word = what.word();
        report.about = what.what();
    } catch (const std::length_error& much) {
        report.word = "limit";
        report.about = much.what();
    } catch (const scheduler_liveness_error& hung) {
        report.word = "hang";
        report.about = hung.what();
    } catch (const std::exception& failure) {
        report.word = "threw";
        report.about = failure.what();
    }
    return report;
}
} // namespace

metadata_history_report run_metadata_history(
  const metadata_history_how& how, std::span<const std::uint8_t> calls) {
    return reported(how, calls, [](history& one) { one.run(); });
}
metadata_history_report
run_metadata_order(storage::testing::choice_stack& choices, bool all) {
    return reported(
      {.shards = 2, .ring = 1, .units = 2, .slow = true},
      {},
      [&](history& one) { one.order(choices, all); });
}

metadata_history_report
run_metadata_history(std::span<const std::uint8_t> bytes) {
    const auto at = [&bytes](std::size_t index) -> std::uint8_t {
        return index < bytes.size() ? bytes[index] : std::uint8_t{0};
    };
    constexpr std::array<std::uint16_t, 3> shards{1, 2, 4};
    constexpr std::array<std::uint32_t, 2> rings{1, 4};
    return run_metadata_history(
      {.shards = shards[at(0) % shards.size()],
       .ring = rings[at(1) % rings.size()],
       .units = at(2) % 3 == 0 ? 1U : 4U,
       .files = 8U + at(3) % 3U,
       .kept = static_cast<std::uint8_t>(at(4) % 5 * 25),
       .mixed = at(7) != 0,
       .slow = at(5) % 2 == 1,
       .seed = 1U + at(6) + 256U * at(7)},
      bytes.size() <= 8 ? std::span<const std::uint8_t>{} : bytes.subspan(8));
}

} // namespace kwaque::simulation::testing
