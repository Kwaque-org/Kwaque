#pragma once

#include "src/base/invariant.h"
#include "src/raft/journal_types.h"

#include <boost/intrusive/options.hpp>
#include <boost/intrusive/set.hpp>
#include <boost/intrusive/set_hook.hpp>

#include <cstddef>
#include <iterator>
#include <memory>
#include <utility>

namespace kwaque::raft {

// Values of a group's log, each in force from its index until the next one's.
// A place is allocated by whoever will add it, before anything depends on it:
// adding one, and every removal, allocates nothing and cannot fail.
template<typename T>
class log_history final {
    using hook = boost::intrusive::set_base_hook<
      boost::intrusive::optimize_size<true>,
      boost::intrusive::link_mode<boost::intrusive::normal_link>>;

public:
    struct place final : hook {
        place(log_index at, T of) noexcept(
          std::is_nothrow_move_constructible_v<T>)
          : from(at)
          , value(std::move(of)) {}
        place(const place&) = delete;
        place& operator=(const place&) = delete;
        place(place&&) = delete;
        place& operator=(place&&) = delete;
        ~place() = default;

        // Not changed once the place is in a history.
        log_index from;
        T value;
    };
    using place_ptr = std::unique_ptr<place>;

    log_history() noexcept = default;
    log_history(const log_history&) = delete;
    log_history& operator=(const log_history&) = delete;
    log_history(log_history&&) = delete;
    log_history& operator=(log_history&&) = delete;
    ~log_history() {
        truncate_new(log_index{0}, [](const place&) noexcept {});
    }

    // Requires an index above every one held.
    void add(place_ptr added) noexcept {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-LOG-HISTORY-ORDER"},
          places_.empty() || places_.rbegin()->from < added->from,
          "a value was added at or before the last one's index");
        places_.push_back(*added.release());
    }

    [[nodiscard]] bool empty() const noexcept { return places_.empty(); }
    [[nodiscard]] std::size_t size() const noexcept { return places_.size(); }
    [[nodiscard]] const place* last() const noexcept {
        return places_.empty() ? nullptr : &*places_.rbegin();
    }
    // The value in force at `index`, or none before the first.
    [[nodiscard]] const place* at_or_before(log_index index) const noexcept {
        const auto after = places_.upper_bound(index, order{});
        return after == places_.begin() ? nullptr : &*std::prev(after);
    }
    // The next value to come into force after `index`.
    [[nodiscard]] const place* after(log_index index) const noexcept {
        const auto found = places_.upper_bound(index, order{});
        return found == places_.end() ? nullptr : &*found;
    }

    // Drops the values from `index` on. `dropped` is told each and may not
    // throw.
    template<typename Dropped>
    void truncate_new(log_index index, Dropped&& dropped) noexcept {
        places_.erase_and_dispose(
          places_.lower_bound(index, order{}),
          places_.end(),
          disposer<Dropped>{dropped});
    }
    // Drops the oldest values, at most `most` of them, while the one after is
    // in force at `index` too: the value at `index` stays. False while more are
    // left to drop.
    template<typename Dropped>
    bool truncate_old(
      log_index index, std::size_t most, Dropped&& dropped) noexcept {
        for (;; --most) {
            if (places_.size() < 2) return true;
            const auto first = places_.begin();
            if (std::next(first)->from > index) return true;
            if (most == 0) return false;
            places_.erase_and_dispose(first, disposer<Dropped>{dropped});
        }
    }
    // Drops the oldest values before `index`, at most `most` of them, whether
    // or not another is in force there. False while more are left to drop.
    template<typename Dropped>
    bool
    drop_before(log_index index, std::size_t most, Dropped&& dropped) noexcept {
        for (;; --most) {
            const auto first = places_.begin();
            if (first == places_.end() || first->from >= index) return true;
            if (most == 0) return false;
            places_.erase_and_dispose(first, disposer<Dropped>{dropped});
        }
    }

private:
    // The set derives from it.
    struct order {
        bool operator()(const place& a, const place& b) const noexcept {
            return a.from < b.from;
        }
        bool operator()(const place& a, log_index b) const noexcept {
            return a.from < b;
        }
        bool operator()(log_index a, const place& b) const noexcept {
            return a < b.from;
        }
    };
    template<typename Dropped>
    struct disposer final {
        std::remove_reference_t<Dropped>& dropped;
        void operator()(place* gone) const noexcept {
            dropped(std::as_const(*gone));
            delete gone;
        }
    };

    boost::intrusive::set<
      place,
      boost::intrusive::base_hook<hook>,
      boost::intrusive::compare<order>>
      places_;
};

} // namespace kwaque::raft
