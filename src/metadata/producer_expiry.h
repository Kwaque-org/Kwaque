#pragma once

#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/proposer.h"
#include "src/model/identity.h"
#include "src/raft/journal_types.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/runtime/waiting.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/util/noncopyable_function.hh>

#include <boost/intrusive/list.hpp>

#include <bitset>
#include <chrono>
#include <cstdint>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::metadata {

// One that the state has not heard of for so long.
struct idle_producer final {
    model::producer_id id;
    runtime::monotonic_duration idle;
};
struct expiry_statistics final {
    // Those asked about, those that were in use, and those removed.
    std::uint64_t passes{0}, asked{0}, kept{0}, gone{0};
};

// Removes the producers of a shard's groups that nobody uses any more, and says
// in the groups' logs which are in use, so that no start and no change of
// leader has them idle since the last one.
//
// A pass asks about those alone that the state has not heard of for long: half
// of the expiration, or where producers have to make room for others as long as
// the ones that were idle the longest. The shards say which of them have a
// stream open, or had one since the state heard of them; a producer is then
// said to be in use before others go. One that was removed too soon loses
// nothing but its epoch: what it wrote is resolved without it, and its identity
// is never made again.
class producer_expiry final : public runtime::shard_affine {
public:
    using in_use = std::bitset<command_producers_max>;
    using asking = seastar::noncopyable_function<
      seastar::future<runtime::result<in_use>>(std::vector<idle_producer>)>;
    using telling
      = seastar::noncopyable_function<void(const decision&) noexcept>;
    struct providers final {
        runtime::deadlines_handle deadlines;
        // How long one is kept that is not used.
        runtime::monotonic_duration expiration;
        // Of producers of one vnode, no more than a command has, which are in
        // use or were within the time that each states. It ends by itself,
        // soon, also while the broker stops. Where no shard has any to use,
        // there is nobody to ask.
        asking ask;
        // Told what a pass removed, once for all of it.
        telling removed;
        seastar::scheduling_group runs;
    };
    // The first pass comes no sooner after a start than clients come back, and
    // no later than the time that would be lost with the process is kept.
    static constexpr std::chrono::minutes first_after{5};
    static constexpr std::chrono::seconds shortest_pause{15};
    static constexpr std::chrono::hours longest_pause{6};
    // Those of the last minute never make room.
    static constexpr std::chrono::seconds room_pause{1};
    // How long a stop takes to say which are in use, for the next life.
    static constexpr std::chrono::seconds stop_within{1};

    // Both outlive it.
    producer_expiry(const group_machine&, proposer&, providers with) noexcept;
    producer_expiry(const producer_expiry&) = delete;
    producer_expiry& operator=(const producer_expiry&) = delete;
    producer_expiry(producer_expiry&&) = delete;
    producer_expiry& operator=(producer_expiry&&) = delete;
    ~producer_expiry();

    void start();
    // Some have to go before others have room: at once, but no sooner than a
    // second after the last time, and never for more than a twentieth of the
    // shard's time.
    void make_room() noexcept;
    // What was proposed goes on. Says of those that were used since the state
    // heard of them that they are: whoever starts next has nobody to ask, and a
    // use that is not in the log is forgotten, as it is in a crash.
    [[nodiscard]] seastar::future<> stop() noexcept;

    [[nodiscard]] const expiry_statistics& statistics() const noexcept {
        return statistics_;
    }
    // The time between two passes that nobody asks for.
    [[nodiscard]] runtime::monotonic_duration pause() const noexcept {
        return pause_;
    }

private:
    struct waiting final : runtime::waiter<void> {};
    struct pass final {
        expiry_reason reason;
        // Those asked about, and of these those that go if they are not in use.
        runtime::monotonic_duration ask_from, gone_from;
        // Of those younger than that, as many as `left` may still go; of the
        // others all.
        runtime::monotonic_duration all_from;
        std::uint64_t left{0}, gone{0};
    };

    seastar::future<> run();
    seastar::future<> make(pass&);
    seastar::future<> make_in(raft::group_id, pass&);
    // Of the group's producers above `last`, no more than a command has.
    // Answers whether there may be others after them.
    seastar::future<bool>
    make_some(raft::group_id, pass&, std::optional<model::producer_id>& last);
    // For so many to go, those that were idle the longest, to within a quarter
    // of their age.
    seastar::future<pass> pass_for(std::uint64_t oldest);
    // Of a group's producers above `after`, in their order, until `take`
    // answers false. Yields in between, and counts the time that it took.
    template<typename Take>
    seastar::future<>
    look(raft::group_id, std::optional<model::producer_id> after, Take);
    [[nodiscard]] std::vector<raft::group_id> groups() const;
    // How many it was applied to, or nothing where it was not.
    seastar::future<std::optional<std::uint64_t>>
      commit(raft::group_id, command_body);
    [[nodiscard]] bool ended() const noexcept {
        return until_ ? with_.deadlines.now() >= *until_
                      : stop_.abort_requested();
    }

    const group_machine& machine_;
    proposer& proposer_;
    providers with_;
    runtime::monotonic_duration pause_;
    seastar::abort_source stop_;
    // Of what a stop still does.
    std::optional<runtime::monotonic_time> until_;
    boost::intrusive::list<waiting, boost::intrusive::constant_time_size<false>>
      idle_;
    // Whether it waits with nothing to make room for.
    bool rests_{false};
    // That looks at the table took since the last pass began.
    std::uint64_t looked_nanoseconds_{0};
    seastar::future<> running_{seastar::make_ready_future<>()};
    expiry_statistics statistics_;
};

} // namespace kwaque::metadata
