#include "src/metadata/producer_expiry.h"

#include "src/base/invariant.h"
#include "src/metadata/apply.h"
#include "src/metadata/capacity.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_producer.h"
#include "src/metadata/proposer.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/raft/journal_types.h"
#include "src/runtime/time.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <new>
#include <optional>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
// How many groups a pass is in at once: their commands share writes.
constexpr std::size_t groups_at_once = 16;
constexpr std::uint32_t looked_at_once = 256;

// Ages above the least that a producer goes at, in quarters of a doubling, for
// as long as a clock goes.
constexpr std::uint64_t age_unit = least_idle_time.nanoseconds() / 4;
constexpr std::size_t ages = 4 * 28;
std::size_t place_of(std::uint64_t age) noexcept {
    const auto units = age / age_unit;
    const auto doublings = static_cast<std::size_t>(std::bit_width(units)) - 3;
    return 4 * doublings + (units >> doublings) - 4;
}
constexpr std::uint64_t least_age(std::size_t place) noexcept {
    return ((4 + place % 4) << (place / 4)) * age_unit;
}

std::uint64_t idle_time(const producer& of, model::served_time now) noexcept {
    return now > of.active_at ? now.nanoseconds() - of.active_at.nanoseconds()
                              : 0;
}
} // namespace

producer_expiry::producer_expiry(
  const group_machine& machine, proposer& proposes, providers with) noexcept
  : machine_(machine)
  , proposer_(proposes)
  , with_(std::move(with))
  , pause_(
      std::clamp(
        runtime::monotonic_duration{with_.expiration.nanoseconds() / 4},
        runtime::duration_of(shortest_pause),
        runtime::duration_of(longest_pause))) {}

producer_expiry::~producer_expiry() {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-METADATA-EXPIRY-ENDED"},
      running_.available(),
      "a shard's producers went before the pass over them ended");
}

void producer_expiry::start() {
    running_ = seastar::with_scheduling_group(
      with_.runs, [this] { return run(); });
}

void producer_expiry::make_room() noexcept {
    assert_current();
    if (!std::exchange(rests_, false)) return;
    while (!idle_.empty())
        static_cast<void>(idle_.front().tell({}));
}

seastar::future<> producer_expiry::stop() noexcept {
    assert_current();
    if (!stop_.abort_requested()) stop_.request_abort();
    co_await std::exchange(running_, seastar::make_ready_future<>());
    if (!with_.ask || until_) co_return;
    const auto now = with_.deadlines.now();
    until_ = now.checked_add(runtime::duration_of(stop_within)).value_or(now);
    try {
        pass keeps{
          .reason = expiry_reason::idle,
          .ask_from = least_idle_time,
          .gone_from = runtime::monotonic_duration::maximum(),
          .all_from = least_idle_time};
        co_await make(keeps);
    } catch (const std::bad_alloc&) {
        // Those that are not told of are as old as they were.
    }
}

seastar::future<> producer_expiry::run() {
    const auto in = [this](runtime::monotonic_duration rest) {
        const auto now = with_.deadlines.now();
        return now.checked_add(rest).value_or(now);
    };
    auto due = in(std::min(pause_, runtime::duration_of(first_after)));
    // Until their clients had time to come back, none is known to be idle.
    auto room = in(least_idle_time);
    while (!stop_.abort_requested()) {
        const auto now = with_.deadlines.now();
        const auto over = machine_.producers_over();
        const bool is_due = now >= due;
        if (!is_due && (over == 0 || now < room)) {
            waiting self;
            rests_ = over == 0;
            static_cast<void>(co_await self.enlist(
              idle_,
              &stop_,
              &with_.deadlines,
              over == 0 ? due : std::min(due, room)));
            rests_ = false;
            continue;
        }
        looked_nanoseconds_ = 0;
        const runtime::monotonic_duration half{
          with_.expiration.nanoseconds() / 2};
        pass what{
          .reason = expiry_reason::idle,
          .ask_from = half,
          .gone_from = with_.expiration,
          .all_from = half};
        try {
            ++statistics_.passes;
            if (!is_due) what = co_await pass_for(over);
            co_await make(what);
        } catch (const std::bad_alloc&) {
            // The next one finds the same, and may find memory.
        }
        if (what.gone != 0 && with_.removed)
            with_.removed(
              {.kind = command_kind::expire_producers,
               .reason = is_due ? decision_reason::idle
                                : decision_reason::memory,
               .range = {},
               .items = what.gone,
               .bytes = {},
               .from = {},
               .to = {}});
        if (is_due) due = in(pause_);
        room = in(
          std::max(
            runtime::duration_of(room_pause),
            runtime::monotonic_duration{20 * looked_nanoseconds_}));
    }
}

std::vector<raft::group_id> producer_expiry::groups() const {
    std::vector<raft::group_id> all;
    machine_.each([&](const raft::group_id& id, const group_objects& of) {
        if (of.producers.size() != 0) all.push_back(id);
    });
    return all;
}

template<typename Take>
seastar::future<> producer_expiry::look(
  raft::group_id group, std::optional<model::producer_id> after, Take take) {
    for (bool more = true; more && !ended();) {
        const auto began = with_.deadlines.now();
        std::uint32_t looked = 0;
        more = false;
        machine_.objects(group)->producers.each(
          after, [&](const model::producer_id& id, const producer& of) {
              if (looked++ == looked_at_once) {
                  more = true;
                  return false;
              }
              after = id;
              return take(of);
          });
        looked_nanoseconds_ += with_.deadlines.now().nanoseconds()
                               - began.nanoseconds();
        co_await seastar::coroutine::maybe_yield();
    }
}

seastar::future<producer_expiry::pass>
producer_expiry::pass_for(std::uint64_t oldest) {
    std::array<std::uint64_t, ages> found{};
    const auto now = machine_.served();
    const auto all = groups();
    for (const auto& group : all)
        co_await look(group, std::nullopt, [&](const producer& of) {
            const auto age = idle_time(of, now);
            if (age >= least_idle_time.nanoseconds())
                ++found[std::min(place_of(age), ages - 1)];
            return true;
        });
    pass made{
      .reason = expiry_reason::memory,
      .ask_from = least_idle_time,
      .gone_from = least_idle_time,
      .all_from = least_idle_time};
    std::uint64_t older = 0;
    for (auto place = ages; place-- != 0; older += found[place]) {
        if (older + found[place] < oldest) continue;
        const runtime::monotonic_duration from{least_age(place)};
        made.ask_from = made.gone_from = from;
        made.all_from = runtime::monotonic_duration{least_age(place + 1)};
        made.left = oldest - older;
        break;
    }
    co_return made;
}

seastar::future<> producer_expiry::make(pass& what) {
    auto all = groups();
    co_await seastar::max_concurrent_for_each(
      all, groups_at_once, [this, &what](raft::group_id group) {
          return make_in(group, what);
      });
}

seastar::future<> producer_expiry::make_in(raft::group_id group, pass& what) {
    std::optional<model::producer_id> last;
    for (bool more = true; more && !ended();)
        more = co_await make_some(group, what, last);
}

seastar::future<bool> producer_expiry::make_some(
  raft::group_id group, pass& what, std::optional<model::producer_id>& last) {
    std::vector<idle_producer> found;
    std::vector<producer_at> seen;
    const auto now = machine_.served();
    co_await look(group, last, [&](const producer& of) {
        last = of.id;
        const auto age = idle_time(of, now);
        const bool asked
          = age >= what.all_from.nanoseconds()
            || (what.left != 0 && age >= what.ask_from.nanoseconds());
        if (!asked) return true;
        found.push_back({of.id, runtime::monotonic_duration{age}});
        seen.push_back({of.id, of.epoch});
        return found.size() != command_producers_max;
    });
    const bool more = found.size() == command_producers_max;
    // Those that are counted are taken here, in one turn: the other groups
    // looked at theirs meanwhile.
    std::size_t kept_places = 0;
    std::uint64_t counted = 0;
    for (std::size_t i = 0; i != found.size(); ++i) {
        if (found[i].idle < what.all_from) {
            if (counted == what.left) continue;
            ++counted;
        }
        found[kept_places] = found[i];
        seen[kept_places++] = seen[i];
    }
    found.resize(kept_places);
    seen.resize(kept_places);
    what.left -= counted;
    if (found.empty()) co_return more;
    statistics_.asked += found.size();
    in_use used;
    if (with_.ask) {
        const auto told = co_await with_.ask(found);
        // Whoever cannot be asked about is not known to be idle.
        if (!told) {
            what.left += counted;
            co_return false;
        }
        used = *told;
    }
    producers_active kept;
    expire_producers going{.reason = what.reason, .idle = what.gone_from};
    for (std::size_t i = 0; i != found.size(); ++i) {
        if (used[i]) {
            kept.producers.push_back(found[i].id);
            if (found[i].idle < what.all_from) ++what.left;
        } else if (found[i].idle >= what.gone_from) {
            going.producers.push_back(seen[i]);
        }
    }
    statistics_.kept += kept.producers.size();
    // At once, so that nobody comes into use between the two for longer than a
    // write takes. No producer is in both.
    const auto one = [&](bool any, command_body body) {
        return any ? commit(group, std::move(body))
                   : seastar::make_ready_future<std::optional<std::uint64_t>>(
                       std::uint64_t{0});
    };
    const bool keeps = !kept.producers.empty(), goes = !going.producers.empty();
    const auto [said, gone] = co_await seastar::when_all_succeed(
      one(keeps, std::move(kept)), one(goes, std::move(going)));
    what.gone += gone.value_or(0);
    statistics_.gone += gone.value_or(0);
    co_return more && said && gone;
}

seastar::future<std::optional<std::uint64_t>>
producer_expiry::commit(raft::group_id group, command_body what) {
    proposal_terms terms{.abort = &stop_};
    if (until_) terms = {.deadline = until_};
    const auto told = co_await proposer_.commit(
      group, std::move(what), std::nullopt, terms);
    if (!told || told->result != model::metadata_result::applied)
        co_return std::nullopt;
    co_return told->number();
}

} // namespace kwaque::metadata
