#include "src/metadata/capacity.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/metadata/state_account.h"
#include "src/model/topic_name.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/time.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>

namespace kwaque::metadata {

capacity_ledger::capacity_ledger(std::span<const shard> of) {
    shards_.reserve(of.size());
    for (const auto& one : of) {
        shards_.push_back({one.room.value(), one.planned.own});
        shared_ += one.planned.shared;
    }
}

byte_count capacity_ledger::left(std::uint32_t of) const noexcept {
    const auto& one = shards_[of];
    const auto planned = one.own + part_of(shared_);
    return byte_count{one.room > planned ? one.room - planned : 0};
}
byte_count capacity_ledger::left_of_own(std::uint32_t of) const noexcept {
    const auto& one = shards_[of];
    // Topics whose names are spread evenly need two thirds at the most, of two
    // shards and with the fewest segments.
    const auto most = shards_.size() == 1 ? one.room : one.room / 4 * 3;
    return byte_count{most > one.own ? most - one.own : 0};
}
byte_count capacity_ledger::least_left() const noexcept {
    auto least = left(0);
    for (std::uint32_t i = 1; i != shards_.size(); ++i)
        least = std::min(least, left(i));
    return least;
}
planned_load capacity_ledger::planned() const noexcept {
    planned_load all{.shared = shared_};
    for (const auto& one : shards_)
        all.own += one.own;
    return all;
}

std::expected<void, state_account::shortage> capacity_ledger::check(
  std::uint32_t of, const planned_load& load) const noexcept {
    assert_current();
    std::uint64_t most = 0;
    state_account::shortage lacking{};
    const auto look = [&](byte_count needed, byte_count left) {
        if (needed <= left || needed.value() - left.value() <= most) return;
        most = needed.value() - left.value();
        lacking = {needed, left};
    };
    const auto everywhere = part_of(shared_ + load.shared) - part_of(shared_);
    for (std::uint32_t i = 0; i != shards_.size(); ++i)
        look(byte_count{everywhere + (i == of ? load.own : 0)}, left(i));
    look(byte_count{load.own}, left_of_own(of));
    if (most != 0) return std::unexpected(lacking);
    return {};
}
std::expected<void, state_account::shortage>
capacity_ledger::take(std::uint32_t of, const planned_load& load) noexcept {
    if (auto fits = check(of, load); !fits) return fits;
    shards_[of].own += load.own;
    shared_ += load.shared;
    return {};
}
void capacity_ledger::change(std::uint32_t of, const plan_change& by) noexcept {
    assert_current();
    const auto turned = [](std::uint64_t& sum, std::int64_t with) {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-LEDGER"},
          with >= 0 || sum >= static_cast<std::uint64_t>(-with),
          "a shard gave the ledger back more than it was told of");
        sum += static_cast<std::uint64_t>(with);
    };
    turned(shards_[of].own, by.own);
    turned(shared_, by.shared);
}

reservations::user::user(reservations& of, owned_name name)
  : of_(&of)
  , at_(of.names_.find(name)) {
    if (at_ == of.names_.end())
        at_ = of.names_.try_emplace(std::move(name)).first;
    ++at_->second.users;
}

reservations::ticket::~ticket() {
    of_->assert_current();
    of_->on_their_way_ -= taken_;
    if (taken_ != planned_load{}) of_->changed();
}

reservations::reservations(providers with, const planned_load& planned) noexcept
  : with_(std::move(with))
  , planned_(planned)
  , ledger_(planned) {}

reservations::~reservations() {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-METADATA-RESERVATIONS-ENDED"},
      names_.empty() && on_their_way_ == planned_load{} && teller_.available(),
      "what a shard reserved went before its commands did");
}

void reservations::start() { teller_ = keep_told(); }

seastar::future<> reservations::stop() noexcept {
    stopping_ = true;
    changed();
    return std::exchange(teller_, seastar::make_ready_future<>());
}

seastar::future<runtime::result<reservations::ticket_ptr>>
reservations::begin(model::name_key name, proposal_terms terms) {
    return begin(owned_name{name.tenant, std::string{name.name}}, terms);
}
seastar::future<runtime::result<reservations::ticket_ptr>>
reservations::begin(model::topic_id topic, proposal_terms terms) {
    // No name is of the nil tenant, so none is ever in the way of one of these.
    const auto octets = topic.bytes();
    return begin(
      owned_name{{}, std::string{octets.begin(), octets.end()}}, terms);
}
seastar::future<runtime::result<reservations::ticket_ptr>>
reservations::begin(owned_name name, proposal_terms terms) {
    assert_current();
    user mine{*this, std::move(name)};
    const auto granted = terms.deadline
                           ? co_await mine.turn().wait(
                               1, terms.abort, with_.deadlines, *terms.deadline)
                           : co_await mine.turn().wait(1, terms.abort);
    if (!granted) co_return runtime::failure(granted.error());
    runtime::unit_queue::units turn{mine.turn(), 1};
    co_return std::make_unique<ticket>(*this, std::move(mine), std::move(turn));
}

seastar::future<reservations::providers::answer> reservations::take(
  ticket& of, planned_load load, proposal_terms terms) noexcept {
    assert_current();
    auto given = co_await with_.ask(load, true, terms);
    if (given && *given) {
        // The ledger counts both already.
        ledger_ += load;
        on_their_way_ += load;
        of.taken_ += load;
    }
    co_return given;
}

void reservations::plan(const planned_load& now) noexcept {
    planned_ = now;
    if (due() != plan_change{}) changed();
}

seastar::future<> reservations::keep_told() {
    // By which the ledger is asked again, where it was not found.
    std::optional<runtime::monotonic_time> again;
    while (!stopping_) {
        const auto by = due();
        if (by == plan_change{} || again) {
            waiting self;
            static_cast<void>(co_await self.enlist(
              idle_,
              nullptr,
              &with_.deadlines,
              std::exchange(again, std::nullopt)));
            continue;
        }
        const planned_load told{
          static_cast<std::uint64_t>(by.own),
          static_cast<std::uint64_t>(by.shared)};
        ledger_ += told;
        telling_ = true;
        const auto heard = co_await with_.tell(by);
        telling_ = false;
        if (heard) continue;
        ledger_ -= told;
        again = with_.deadlines.now().checked_add(
          runtime::duration_of(tell_again_after));
    }
}

} // namespace kwaque::metadata
