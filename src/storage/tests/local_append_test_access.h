#pragma once

#include "src/runtime/waiting.h"
#include "src/storage/local_append.h"

#include <seastar/core/coroutine.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/noncopyable_function.hh>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <utility>

namespace kwaque::storage {
class local_append_test_access final {
public:
    // A request's turn in its attachment's acceptance order, taken as
    // acceptance takes it and counted in its slot until dropped.
    class held_order final {
    public:
        held_order(const held_order&) = delete;
        held_order& operator=(const held_order&) = delete;
        held_order(held_order&&) = delete;
        held_order& operator=(held_order&&) = delete;
        ~held_order() {
            units_.return_all();
            --*ordered_;
            left_();
        }

    private:
        friend class local_append_test_access;
        held_order(
          runtime::unit_queue& order,
          std::uint32_t& ordered,
          seastar::noncopyable_function<void()> left)
          : units_(order, 1)
          , ordered_(&ordered)
          , left_(std::move(left)) {}
        runtime::unit_queue::units units_;
        std::uint32_t* ordered_;
        // Tells the owner, as a request leaving its order does.
        seastar::noncopyable_function<void()> left_;
    };
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static seastar::future<std::unique_ptr<held_order>> hold_order(
      local_append<Backend, Owner, Clock>& owner, local_append_target target) {
        auto& slot = *owner.slots_[target.slot_];
        ++slot.ordered;
        if (auto turn = co_await slot.order->wait(1); !turn) {
            --slot.ordered;
            throw std::runtime_error("an order was broken while held for");
        }
        co_return std::unique_ptr<held_order>{new held_order{
          *slot.order, slot.ordered, [&owner, &slot] { owner.vacated(slot); }}};
    }
    // The slot an attachment occupies, and whether a slot is free for the
    // next attach: detached, its loop returned and its order unheld.
    static std::uint32_t slot_of(local_append_target target) noexcept {
        return target.slot_;
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static bool
    slot_free(local_append<Backend, Owner, Clock>& owner, std::uint32_t slot) {
        return owner.slots_[slot]->free();
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static bool loop_returned(
      local_append<Backend, Owner, Clock>& owner, std::uint32_t slot) {
        return !owner.slots_[slot]->looping;
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t order_units(
      local_append<Backend, Owner, Clock>& owner, std::uint32_t slot) {
        return owner.slots_[slot]->order->available_units();
    }
    // Holds the formation entrance as a formation in progress holds it:
    // requests accepted meanwhile join one forming group.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static seastar::future<runtime::unit_queue::units>
    hold_formation(local_append<Backend, Owner, Clock>& owner) {
        if (auto granted = co_await owner.form_lock_.wait(1); !granted)
            throw std::runtime_error("the formation entrance was broken");
        co_return runtime::unit_queue::units{owner.form_lock_, 1};
    }
    // Holds an attachment's freeze as a formation holds it, from taking its
    // forming set until the freeze settles: a request for it meanwhile
    // waits, and is told when the hold is let go.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static auto hold_freeze(
      local_append<Backend, Owner, Clock>& owner, local_append_target target) {
        auto& slot = *owner.slots_[target.slot_];
        slot.freezing = true;
        return seastar::defer([&slot] noexcept {
            slot.freezing = false;
            local_append<Backend, Owner, Clock>::tell_frozen(slot);
        });
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t order_waiters(
      local_append<Backend, Owner, Clock>& owner, local_append_target target) {
        return owner.slots_[target.slot_]->order->waiters();
    }
    // The requests waiting on an attachment's freeze or for room in its
    // forming set.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t frozen_waiters(
      local_append<Backend, Owner, Clock>& owner, local_append_target target) {
        std::size_t waiting = 0;
        for ([[maybe_unused]] const auto& node :
             owner.slots_[target.slot_]->frozen)
            ++waiting;
        return waiting;
    }
    // The admission family's free units, requests and bytes, and the waits
    // queued for bytes.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::pair<std::size_t, std::size_t>
    admission_free(local_append<Backend, Owner, Clock>& owner) {
        return {
          owner.admitted_->requests.available_units(),
          owner.admitted_->bytes.available_units()};
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t
    admission_waiters(local_append<Backend, Owner, Clock>& owner) {
        return owner.admitted_->bytes.waiters();
    }
    // The shard's free forming places, and the requests waiting for one.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::pair<std::size_t, std::size_t>
    places(local_append<Backend, Owner, Clock>& owner) {
        return {owner.places_.available_units(), owner.places_.waiters()};
    }
    // Takes every free forming place, as forming members hold them: a
    // request holding units that heads its order meanwhile waits for one.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static runtime::unit_queue::units
    hold_places(local_append<Backend, Owner, Clock>& owner) {
        const auto free = owner.places_.available_units();
        auto taken = runtime::try_get_units(owner.places_, free);
        if (!taken) throw std::runtime_error("the forming places were taken");
        return std::move(*taken);
    }
    // Whether an attachment refuses every later request: a forming set that
    // held a request with admission units failed before its group froze.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static bool latched(
      local_append<Backend, Owner, Clock>& owner, local_append_target target) {
        return owner.slots_[target.slot_]->latched;
    }
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static wal_group_commit&
    commit(local_append<Backend, Owner, Clock>& owner) {
        return owner.commit_;
    }
    // The segments the owner holds a slot for.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t
    slots(const local_append<Backend, Owner, Clock>& owner) noexcept {
        return owner.slots_.size();
    }
    // Asks every attachment for a sync through its newest frozen group, as
    // sync() asks one.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static void sync_all(local_append<Backend, Owner, Clock>& owner) {
        for (const auto& slot : owner.slots_)
            if (slot->writer) owner.request_sync(*slot);
    }
};
} // namespace kwaque::storage
