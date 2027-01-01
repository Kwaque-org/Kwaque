#pragma once

#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/metadata/state_account.h"
#include "src/model/metadata_group.h"

#include <absl/container/btree_map.h>

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

namespace kwaque::metadata {

// What a group keeps in a table: found by the names of its type.
template<typename T>
concept table_object = std::copy_constructible<T> && requires(const T& of) {
    // Its encoding in a snapshot.
    { encoded_bytes(of) } noexcept -> std::same_as<byte_count>;
    // What it allocates beside itself, charged, its containers at the most
    // that they take for what they hold.
    { allocated_bytes(of) } noexcept -> std::same_as<byte_count>;
};

namespace detail {
// A leaf of an ordered tree of `Slot`s, charged.
template<typename Slot>
struct tree_leaf final {
    static_assert(alignof(Slot) <= sizeof(void*));
    static constexpr std::uint64_t head = 16;
    static constexpr auto places = std::max<std::uint64_t>(
      (256 - head) / sizeof(Slot), 4);
    static constexpr auto bytes = head + places * sizeof(Slot);
    static constexpr auto charge = kwaque::bytes::charge(byte_count{bytes});
};
// What a place in such a tree is charged: a share of a leaf that is half full,
// and a fifth more for the nodes above. Of keys that come and go at random, as
// identities do, a few hundred or more were never found to take more.
template<typename Slot>
[[nodiscard]] constexpr byte_count tree_place_charge() noexcept {
    using leaf = tree_leaf<Slot>;
    return byte_count{
      (12 * leaf::charge.value() + 5 * leaf::places - 1) / (5 * leaf::places)};
}
// What fewer may take above that: a leaf and an inner node.
template<typename Slot>
[[nodiscard]] constexpr byte_count tree_nodes_charge() noexcept {
    using leaf = tree_leaf<Slot>;
    return byte_count{
      leaf::charge.value()
      + bytes::charge(
          byte_count{leaf::bytes + (leaf::places + 1) * sizeof(void*)})
          .value()};
}
template<typename Key>
using table_slot = std::pair<const Key, std::unique_ptr<int>>;
template<typename Key>
[[nodiscard]] constexpr byte_count table_place_charge() noexcept {
    return tree_place_charge<table_slot<Key>>();
}
} // namespace detail

// What there is of a table's objects, for whoever counts them.
struct object_tally final {
    std::uint64_t open{0}, parts{0};
    object_tally& operator+=(const object_tally& more) noexcept {
        open += more.open;
        parts += more.parts;
        return *this;
    }
    object_tally& operator-=(const object_tally& less) noexcept {
        open -= less.open;
        parts -= less.parts;
        return *this;
    }
    bool operator==(const object_tally&) const = default;
};

// What the objects of a table take.
struct table_bytes final {
    // In a snapshot, those a walk keeps apart.
    std::uint64_t encoded{0};
    // There too, what they hold that a class of its own has.
    std::uint64_t listed{0};
    // In memory at the most, those a walk keeps among them.
    std::uint64_t held{0};
    // What is planned for them beside themselves, of a kind that has such.
    planned_load planned{};
    // How many are open, and what they are made up of, of a kind that has such.
    object_tally tally{};

    table_bytes& operator+=(const table_bytes& more) noexcept {
        encoded += more.encoded;
        listed += more.listed;
        held += more.held;
        planned += more.planned;
        tally += more.tally;
        return *this;
    }
    table_bytes& operator-=(const table_bytes& less) noexcept {
        encoded -= less.encoded;
        listed -= less.listed;
        held -= less.held;
        planned -= less.planned;
        tally -= less.tally;
        return *this;
    }
    bool operator==(const table_bytes&) const = default;
};

// A group's objects of one class, in the order of their keys. An object stays
// where it is for as long as it is in the table.
//
// A walk reads the table as it was when the walk began, while commands go on to
// change it: an object that one changes or erases is kept as it was, but where
// the walk has passed it, or where a later command than the walk's made it. So
// what a walk costs is what is changed ahead of it, and nothing is copied but
// that. There is one walk at a time.
//
// After an allocation that was refused a table is only to be destroyed, and may
// lose some of its nodes then.
template<
  std::equality_comparable Key,
  table_object T,
  std::strict_weak_order<const Key&, const Key&> Less>
class object_table final {
    struct object final {
        T value;
        // Of the command that last wrote it.
        model::log_index written;
    };
    using tree = absl::btree_map<Key, std::unique_ptr<object>, Less>;

public:
    // What an object is charged. A command that writes one adds no more than
    // this and nodes() to a table, whatever was there: the one before it is
    // kept at most. Of a kind that shares what it holds with the copy that a
    // walk keeps, that is charged for what it alone has, which grows as the
    // object is changed on.
    [[nodiscard]] static byte_count charge(const T& of) noexcept {
        return charge(allocated_bytes(of));
    }
    // One that allocates so much beside itself.
    [[nodiscard]] static constexpr byte_count
    charge(byte_count allocated) noexcept {
        return byte_count{
          bytes::charge(byte_count{sizeof(object)}).value() + allocated.value()
          + detail::table_place_charge<Key>().value()};
    }

    // What a table is charged beside its objects while it has any, and as much
    // again while it keeps some for a walk.
    [[nodiscard]] static constexpr byte_count nodes() noexcept {
        return detail::tree_nodes_charge<detail::table_slot<Key>>();
    }

    // Of one object.
    [[nodiscard]] static table_bytes bytes_of(const T& of) noexcept {
        return {
          encoded_bytes(of).value(),
          listed(of),
          charge(of).value(),
          planned(of),
          tally(of)};
    }

    object_table() = default;
    object_table(const object_table&) = delete;
    object_table& operator=(const object_table&) = delete;
    object_table(object_table&&) = delete;
    object_table& operator=(object_table&&) = delete;
    ~object_table() = default;

    [[nodiscard]] std::size_t size() const noexcept { return now_.size(); }
    [[nodiscard]] table_bytes bytes() const noexcept {
        auto all = bytes_;
        if (!now_.empty()) all.held += nodes().value();
        if (walk_ && !walk_->kept.empty()) all.held += nodes().value();
        return all;
    }
    [[nodiscard]] const T* find(const Key& key) const noexcept {
        const auto held = now_.find(key);
        return held == now_.end() ? nullptr : &held->second->value;
    }
    // Gives `take` each object above `after`, or from the first, in the order
    // of the keys, until it answers false.
    template<std::predicate<const Key&, const T&> Take>
    void each(const std::optional<Key>& after, Take&& take) const {
        for (auto at = first(now_, after); at != now_.end(); ++at)
            if (!take(at->first, std::as_const(at->second->value))) return;
    }

    // By the command at `by`, which is after every one before. They answer
    // whether there was no such key, or one.
    bool insert(const Key& key, T value, model::log_index by) {
        const auto at = now_.lower_bound(key);
        if (at != now_.end() && at->first == key) return false;
        written(by);
        auto made = std::make_unique<object>(std::move(value), by);
        add(now_.emplace_hint(at, key, std::move(made))->second->value);
        return true;
    }
    template<std::invocable<T&> Change>
    bool change(const Key& key, model::log_index by, Change&& change) {
        const auto at = now_.find(key);
        if (at == now_.end()) return false;
        written(by);
        auto& held = *at->second;
        if (walked_later(key, held)) {
            const auto [kept, is_new] = walk_->kept.emplace(
              key, std::make_unique<object>(copy_of(held.value), held.written));
            bytes_.held += charge_kept(kept->second->value).value();
        }
        const auto* copy = kept_beside(key);
        const auto before = copy ? charge_kept(copy->value).value() : 0;
        remove(held.value);
        std::forward<Change>(change)(held.value);
        add(held.value);
        if (copy) bytes_.held += charge_kept(copy->value).value() - before;
        held.written = by;
        return true;
    }
    bool erase(const Key& key) {
        const auto at = now_.find(key);
        if (at == now_.end()) return false;
        erase_at(at);
        return true;
    }
    // Erases the objects above `after` that `which` takes until it answers
    // false, or so many. Answers how many went.
    template<std::predicate<const Key&> Which>
    std::size_t erase_while(const Key& after, std::size_t most, Which&& which) {
        std::size_t gone = 0;
        auto at = now_.upper_bound(after);
        for (; gone != most && at != now_.end() && which(at->first); ++gone)
            at = erase_at(at);
        return gone;
    }

    // Begins a walk over the objects as they are now, the command at `at` the
    // last that was applied.
    void begin_walk(model::log_index at) {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-WALK"},
          !walk_ && newest_ <= at,
          "a walk was begun beside another, or as of before the last command");
        walk_.emplace(at, now_.size());
    }
    [[nodiscard]] bool walked() const noexcept { return walk_.has_value(); }
    // How many there were as the walk began.
    [[nodiscard]] std::size_t walk_size() const noexcept { return walk_->size; }
    // As each(), of the objects as they were.
    template<std::predicate<const Key&, const T&> Take>
    void each_walked(const std::optional<Key>& after, Take&& take) const {
        const auto& kept = walk_->kept;
        auto now = first(now_, after);
        auto old = first(kept, after);
        for (;;) {
            while (now != now_.end() && now->second->written > walk_->at)
                ++now;
            const bool from_kept
              = old != kept.end()
                && (now == now_.end() || Less{}(old->first, now->first));
            if (!from_kept && now == now_.end()) return;
            auto& next = from_kept ? old : now;
            if (!take(next->first, std::as_const(next->second->value))) return;
            ++next;
        }
    }
    // One of them.
    [[nodiscard]] const T* find_walked(const Key& key) const noexcept {
        if (const auto kept = walk_->kept.find(key); kept != walk_->kept.end())
            return &kept->second->value;
        const auto held = now_.find(key);
        return held == now_.end() || held->second->written > walk_->at
                 ? nullptr
                 : &held->second->value;
    }
    // The walk is done with the objects up to that key: none is kept for it any
    // more.
    void pass(const Key& through) noexcept {
        // The key may be of one that goes.
        walk_->passed = through;
        auto& kept = walk_->kept;
        const auto end = kept.upper_bound(through);
        for (auto at = kept.begin(); at != end; ++at)
            bytes_.held -= charge_kept(at->second->value).value();
        kept.erase(kept.begin(), end);
    }
    void end_walk() noexcept {
        if (!walk_) return;
        for (const auto& [key, kept] : walk_->kept)
            bytes_.held -= charge_kept(kept->value).value();
        walk_.reset();
    }

private:
    struct walk final {
        model::log_index at;
        std::size_t size{0};
        std::optional<Key> passed{};
        // As they were, of the objects changed or erased since.
        tree kept{};
    };

    [[nodiscard]] static typename tree::const_iterator
    first(const tree& of, const std::optional<Key>& after) {
        return after ? of.upper_bound(*after) : of.begin();
    }
    [[nodiscard]] bool
    walked_later(const Key& key, const object& held) const noexcept {
        return walk_ && held.written <= walk_->at
               && (!walk_->passed || Less{}(*walk_->passed, key));
    }
    // One that a walk took for its own would be shown twice, or not at all.
    void written(model::log_index by) noexcept {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-WALK-ORDER"},
          !walk_ || walk_->at < by,
          "an object was written by a command that a walk is after");
        newest_ = std::max(newest_, by);
    }
    typename tree::iterator erase_at(typename tree::iterator at) {
        remove(at->second->value);
        if (walked_later(at->first, *at->second)) {
            bytes_.held += charge_kept(at->second->value).value();
            walk_->kept.emplace(at->first, std::move(at->second));
            return now_.erase(at);
        }
        const auto* copy = kept_beside(at->first);
        const auto before = copy ? charge_kept(copy->value).value() : 0;
        const auto next = now_.erase(at);
        if (copy) bytes_.held += charge_kept(copy->value).value() - before;
        return next;
    }
    // The copy that a walk keeps of an object that is there, where the two may
    // have something in common.
    [[nodiscard]] const object* kept_beside(const Key& key) const noexcept {
        if constexpr (!shares) return nullptr;
        if (!walk_) return nullptr;
        const auto at = walk_->kept.find(key);
        return at == walk_->kept.end() ? nullptr : at->second.get();
    }
    static constexpr bool shares = requires(T& of) {
        { shared_copy(of) } -> std::same_as<T>;
        { copied_bytes(of) } noexcept -> std::same_as<byte_count>;
    };
    [[nodiscard]] static T copy_of(T& of) {
        if constexpr (shares)
            return shared_copy(of);
        else
            return of;
    }
    [[nodiscard]] static byte_count charge_kept(const T& of) noexcept {
        if constexpr (shares)
            return charge(copied_bytes(of));
        else
            return charge(of);
    }
    [[nodiscard]] static std::uint64_t listed(const T& of) noexcept {
        if constexpr (requires {
                          {
                              listed_bytes(of)
                          } noexcept -> std::same_as<byte_count>;
                      })
            return listed_bytes(of).value();
        else
            return 0;
    }
    void add(const T& of) noexcept { bytes_ += bytes_of(of); }
    void remove(const T& of) noexcept { bytes_ -= bytes_of(of); }
    [[nodiscard]] static planned_load planned(const T& of) noexcept {
        if constexpr (requires {
                          {
                              planned_for(of)
                          } noexcept -> std::same_as<planned_load>;
                      })
            return planned_for(of);
        else
            return {};
    }

    [[nodiscard]] static object_tally tally(const T& of) noexcept {
        if constexpr (requires {
                          {
                              tally_of(of)
                          } noexcept -> std::same_as<object_tally>;
                      })
            return tally_of(of);
        else
            return {};
    }

    tree now_;
    table_bytes bytes_;
    model::log_index newest_;
    std::optional<walk> walk_;
};

} // namespace kwaque::metadata
