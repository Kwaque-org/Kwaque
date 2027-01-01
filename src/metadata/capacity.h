#pragma once

#include "src/base/units.h"
#include "src/metadata/state_account.h"
#include "src/model/identity.h"
#include "src/model/topic_name.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/runtime/waiting.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/util/noncopyable_function.hh>

#include <boost/intrusive/list.hpp>

#include <chrono>
#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kwaque::metadata {

// How long the caller of a command waits. One that was accepted by then goes
// on.
struct proposal_terms final {
    seastar::abort_source* abort{nullptr};
    std::optional<runtime::monotonic_time> deadline{};
};

// A change of what is planned for.
struct plan_change final {
    std::int64_t own{0}, shared{0};
    bool operator==(const plan_change&) const = default;
};

// What the ranges of a broker may come to hold of its metadata, against what
// its shards have for it. One of the broker's shards has it, so that of
// requests that meet, on whichever shards they run, no more are let in than
// fit.
//
// What a range is planned to hold is mostly closed segments that it has not
// closed yet: a bound on what is held now would let in topics that stop every
// roll of their shards days later. And a topic lies where its name says, on one
// shard, so a bound on the sum would let one shard be planned past what it has;
// and one that its own topics may fill would leave the others' no room for what
// they need on every shard.
class capacity_ledger final : public runtime::shard_affine {
public:
    struct shard final {
        // What its ranges may be planned for, and what it is planned to hold,
        // which may be more at a start: then nothing is let in until it is not.
        byte_count room;
        planned_load planned;
    };
    // Of every shard, in their order.
    explicit capacity_ledger(std::span<const shard>);

    // Room for a load of a shard's, on that one and in the others, at once; or
    // what is lacking where the most is.
    [[nodiscard]] std::expected<void, state_account::shortage>
    take(std::uint32_t of, const planned_load&) noexcept;
    [[nodiscard]] std::expected<void, state_account::shortage>
    check(std::uint32_t of, const planned_load&) const noexcept;
    // What a shard's state came to be planned for, or no longer is. It is told
    // of what happened, so nothing is refused here.
    void change(std::uint32_t of, const plan_change&) noexcept;

    // On that shard, and of it to the topics that lie there.
    [[nodiscard]] byte_count left(std::uint32_t of) const noexcept;
    [[nodiscard]] byte_count left_of_own(std::uint32_t of) const noexcept;
    // On the shard that has the least.
    [[nodiscard]] byte_count least_left() const noexcept;
    // Of all.
    [[nodiscard]] planned_load planned() const noexcept;

private:
    [[nodiscard]] std::uint64_t part_of(std::uint64_t shared) const noexcept {
        return (shared + shards_.size() - 1) / shards_.size();
    }
    struct held final {
        std::uint64_t room, own;
    };
    std::vector<held> shards_;
    std::uint64_t shared_{0};
};

// What the commands that are on their way on one shard took of the ledger for
// what the state is to be planned for, and the shard's part of the ledger.
//
// A creation has its name to itself, and an alteration that asks for more its
// topic, until its command was applied or never will
// be: another of the same name waits for it, and is then answered by what
// became of it, not by whether both would have fitted. What it took of the
// ledger is the state's from the moment that it is applied, and is given back
// if it is not, whether or not its caller still waits.
class reservations final : public runtime::shard_affine {
    struct waiting final : runtime::waiter<void> {};
    // A name that some have or wait for, one after another.
    struct place final {
        runtime::unit_queue turn{1};
        std::uint32_t users{0};
    };
    struct owned_name final {
        model::tenant_id tenant;
        std::string name;
    };
    struct by_name final {
        using is_transparent = void;
        [[nodiscard]] bool
        operator()(const auto& one, const auto& other) const noexcept {
            return one.tenant != other.tenant
                     ? one.tenant.canonical_less(other.tenant)
                     : std::string_view{one.name}
                         < std::string_view{other.name};
        }
    };
    using names = std::map<owned_name, place, by_name>;
    // Keeps a name's place, which goes with its last user.
    class user final {
    public:
        user(reservations& of, owned_name);
        user(user&& other) noexcept
          : of_(std::exchange(other.of_, nullptr))
          , at_(other.at_) {}
        user& operator=(user&&) = delete;
        user(const user&) = delete;
        user& operator=(const user&) = delete;
        ~user() {
            if (of_ && --at_->second.users == 0) of_->names_.erase(at_);
        }
        [[nodiscard]] runtime::unit_queue& turn() const noexcept {
            return at_->second.turn;
        }

    private:
        reservations* of_;
        names::iterator at_;
    };

public:
    // Goes with the command, which may outlast its caller.
    class ticket final {
    public:
        ticket(
          reservations& of, user name, runtime::unit_queue::units turn) noexcept
          : of_(&of)
          , name_(std::move(name))
          , turn_(std::move(turn)) {}
        ticket(const ticket&) = delete;
        ticket& operator=(const ticket&) = delete;
        ticket(ticket&&) = delete;
        ticket& operator=(ticket&&) = delete;
        ~ticket();

    private:
        friend class reservations;
        reservations* of_;
        user name_;
        runtime::unit_queue::units turn_;
        planned_load taken_;
    };
    using ticket_ptr = std::unique_ptr<ticket>;

    // How the shard reaches the ledger. Neither throws; one that found no
    // ledger says so.
    struct providers final {
        using answer
          = runtime::result<std::expected<void, state_account::shortage>>;
        // Takes as much, or only asks whether it would fit. The terms are those
        // of the wait for its turn: what may have been taken is known.
        seastar::noncopyable_function<seastar::future<answer>(
          const planned_load&, bool take, const proposal_terms&) noexcept>
          ask;
        seastar::noncopyable_function<seastar::future<runtime::result<void>>(
          const plan_change&) noexcept>
          tell;
        runtime::deadlines_handle deadlines;
    };
    // How long a ledger that was not found is left alone.
    static constexpr std::chrono::seconds tell_again_after{1};

    // `planned` is what the ledger has of the shard already.
    reservations(providers, const planned_load& planned) noexcept;
    ~reservations();
    reservations(const reservations&) = delete;
    reservations& operator=(const reservations&) = delete;
    reservations(reservations&&) = delete;
    reservations& operator=(reservations&&) = delete;

    // Keeps the ledger told of the state's changes from here on.
    void start();
    // Every ticket is gone before.
    [[nodiscard]] seastar::future<> stop() noexcept;

    // Waits until no creation of the name is on its way, and has it to itself
    // from then on.
    [[nodiscard]] seastar::future<runtime::result<ticket_ptr>>
      begin(model::name_key, proposal_terms);
    // The same of a topic's alteration that asks for more: of its copies, each
    // is answered by what became of the one before it.
    [[nodiscard]] seastar::future<runtime::result<ticket_ptr>>
      begin(model::topic_id, proposal_terms);
    [[nodiscard]] seastar::future<providers::answer>
    take(ticket&, planned_load, proposal_terms) noexcept;
    [[nodiscard]] seastar::future<providers::answer>
    check(const planned_load& load, const proposal_terms& terms) noexcept {
        return with_.ask(load, false, terms);
    }

    // What the shard's state is planned for now.
    void plan(const planned_load& now) noexcept;
    // Whether the ledger has been told of all that there is.
    [[nodiscard]] bool told() const noexcept {
        return due() == plan_change{} && !telling_;
    }

private:
    [[nodiscard]] plan_change due() const noexcept {
        return {
          static_cast<std::int64_t>(
            planned_.own + on_their_way_.own - ledger_.own),
          static_cast<std::int64_t>(
            planned_.shared + on_their_way_.shared - ledger_.shared)};
    }
    void changed() noexcept {
        while (!idle_.empty())
            static_cast<void>(idle_.front().tell({}));
    }
    seastar::future<> keep_told();
    seastar::future<runtime::result<ticket_ptr>>
      begin(owned_name, proposal_terms);

    providers with_;
    // Of the state, of the tickets, and what the ledger has of both.
    planned_load planned_, on_their_way_, ledger_;
    names names_;
    // The teller, while there is nothing to tell or nobody to be told.
    boost::intrusive::list<waiting, boost::intrusive::constant_time_size<false>>
      idle_;
    seastar::future<> teller_{seastar::make_ready_future<>()};
    bool telling_{false}, stopping_{false};
};

} // namespace kwaque::metadata
