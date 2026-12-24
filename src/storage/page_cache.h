#pragma once

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/runtime/abort_subscription.h"
#include "src/runtime/error.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/waiting.h"
#include "src/storage/cache_policy.h"
#include "src/storage/local_paths.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include <boost/intrusive/avl_set.hpp>
#include <boost/intrusive/list.hpp>

#include <concepts>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <iterator>
#include <memory>
#include <new>
#include <optional>
#include <type_traits>
#include <utility>

namespace kwaque::storage {

inline constexpr std::uint32_t default_cache_load_slots = 16;
inline constexpr std::uint32_t maximum_cache_load_slots = 64;

// The least a cache is made with: it has two queues, and neither is the whole
// of it.
inline constexpr byte_count minimum_cache_capacity{2};
struct page_cache_config final {
    // The most the cache is charged at once, loads included. Values not yet
    // used twice share a tenth of it; one that large is not kept.
    byte_count capacity{};
    std::uint32_t load_slots{default_cache_load_slots};
    [[nodiscard]] runtime::result<void> validate() const noexcept;
};

struct page_cache_snapshot final {
    // Bytes charged now, of `capacity`: for entries in their objects'
    // indexes, entries out of them that are still held, and loads in flight.
    std::uint64_t capacity{0}, bytes{0};
    // Loads started, callers that waited for a load in flight, loads their
    // reader funded, and requests refused for want of room.
    std::uint64_t loads{0}, waits{0}, uncached{0}, refused{0};
    // Bytes of values not yet used twice and of values that were, entries
    // only remembered, and values evicted for room.
    std::uint64_t small_bytes{0}, main_bytes{0}, remembered{0}, evicted{0};
};

template<typename Value>
class cache_ref;
template<typename Value>
class cache_hold;
template<typename Value>
class cache_load;
template<typename Value>
class cache_slot;
template<typename Key, typename Value>
class cache_index;
template<typename Value>
class cache_join;
class page_cache;

namespace detail {

[[nodiscard]] runtime::operation_error cache_error(errc) noexcept;

// Loads a value once, on the cache's behalf: it owns what it reads through,
// and no caller can end it.
template<typename Loader, typename Value>
concept cache_loader
  = std::is_nothrow_move_constructible_v<Loader>
    && requires(Loader& loader, seastar::abort_source& stop) {
           {
               loader(stop)
           } -> std::same_as<seastar::future<runtime::result<Value>>>;
       };

// Its entry is charged exactly what it holds once its load ends.
template<typename Value>
concept priced_value = requires(const Value& value) {
    { value.charge() } noexcept -> std::same_as<byte_count>;
};

struct cache_account;
struct cache_admission;
class cache_entry;

// The operations of one entry type.
struct cache_entry_kind final {
    // Takes the entry out of its object's index.
    void (*unlink)(cache_entry&) noexcept;
    // Gives its value up.
    void (*discard)(cache_entry&) noexcept;
    // Ends it and frees it.
    void (*destroy)(cache_entry&) noexcept;
};

// One caller's wait, in its own frame: waiting allocates nothing. Told once,
// by the load's end or the caller's release.
struct cache_waiter final
  : boost::intrusive::list_base_hook<
      boost::intrusive::link_mode<boost::intrusive::auto_unlink>> {
    seastar::promise<std::optional<runtime::operation_error>> told;
};

// One cached value's place. It lives until it is out of its object's index
// and nothing holds it; its bytes are given back then. A remembered entry's
// value was evicted before a second use, so its return is recognized.
class cache_entry : public runtime::shard_affine {
public:
    cache_entry(const cache_entry&) = delete;
    cache_entry& operator=(const cache_entry&) = delete;

    // What the cache is charged for it: its value and itself, or itself
    // alone once it is only remembered. Nothing for an entry its reader
    // funds.
    [[nodiscard]] byte_count cost() const noexcept { return byte_count{cost_}; }
    [[nodiscard]] bool funded() const noexcept { return funding_.has_value(); }
    [[nodiscard]] std::uint32_t holders() const noexcept { return holders_; }
    [[nodiscard]] bool loading() const noexcept { return loading_; }
    // Whether the load in flight is the cache's own, which later readers wait
    // for; an owner-led load is not.
    [[nodiscard]] bool fetching() const noexcept {
        return loading_ && fetched_;
    }
    void fetched() noexcept { fetched_ = true; }
    [[nodiscard]] bool resident() const noexcept { return resident_; }

    void hold() noexcept {
        assert_current();
        ++holders_;
    }
    void release() noexcept {
        assert_current();
        if (--holders_ == 0 && !resident_) destroy();
    }
    void installed() noexcept { resident_ = true; }
    // The value will hold `backing`, for a load still in flight: more is
    // admitted (evicting), less given back; refused as an admission is,
    // changing nothing.
    [[nodiscard]] runtime::result<void> resize(std::uint64_t backing) noexcept;
    // Out of its object's index, which has let go of it already.
    void retired() noexcept;
    // Takes it out of its object's index, if it is in it.
    void retire() noexcept;

    void enlist(cache_waiter& waiting) noexcept;
    // Ends the load and tells every waiter. A value is kept by the cache; a
    // failure, a funded value, or one outliving its object or cache is not. An
    // unexpected exception reaches every waiter as it is.
    void settle(
      std::optional<runtime::operation_error> failed,
      std::exception_ptr thrown = {}) noexcept;
    // The policy's question and its verdict: see cache_evictor.
    [[nodiscard]] bool evicted_from(cache_queue from) noexcept;

private:
    // Beside what follows it, so that a hit touches one cache line.
    std::uint32_t holders_{0};

public:
    cache_hook hook;

protected:
    cache_entry(
      cache_admission&& admitted, const cache_entry_kind& kind) noexcept;
    // Ended by its own type alone: see cache_entry_kind.
    ~cache_entry();

private:
    // The end of an entry out of its index that nothing holds.
    void destroy() noexcept;

    const cache_entry_kind* kind_;
    seastar::lw_shared_ptr<cache_account> account_;
    // The reservation of the reader that funds it, when the cache does not.
    std::optional<workload_reservation> funding_;
    boost::intrusive::
      list<cache_waiter, boost::intrusive::constant_time_size<false>>
        waiters_;
    std::uint64_t cost_;
    // What the entry itself is charged, without its value.
    std::uint32_t shell_;
    bool resident_{false};
    bool loading_{true};
    bool fetched_{false};
};

struct cache_evict final {
    bool operator()(cache_entry& entry, cache_queue from) noexcept {
        return entry.evicted_from(from);
    }
};
struct cache_entry_cost final {
    std::uint64_t operator()(const cache_entry& entry) noexcept {
        return entry.cost().value();
    }
};
using cache_queues = cache_policy<
  cache_entry,
  &cache_entry::hook,
  cache_evict,
  cache_entry_cost>;

// Shared with every entry: one released after its cache is gone still gives
// its bytes back.
struct cache_account final : runtime::shard_affine {
    cache_account(workload_reservation held, std::uint64_t capacity) noexcept;
    ~cache_account();
    // Evicts until `need` more bytes fit, or nothing more can go within one
    // request's work.
    void make_room(std::uint64_t need) noexcept;
    // Lets every entry the queues hold go, in bounded steps.
    [[nodiscard]] seastar::future<> release();

    // The capacity, admitted once for the cache's whole life.
    workload_reservation held;
    std::uint64_t capacity;
    std::uint64_t used{0};
    std::uint64_t loads{0}, waits{0}, uncached{0}, refused{0}, evicted{0};
    cache_queues queues;
    bool stopped{false};
};

// An entry's bytes, taken before the entry exists and given back unless an
// entry takes them.
struct cache_admission final {
    explicit cache_admission(const cache_hook* remembered) noexcept
      : remembered(remembered != nullptr ? *remembered : cache_hook{}) {}
    cache_admission(cache_admission&&) noexcept = default;
    cache_admission& operator=(cache_admission&&) = delete;
    cache_admission(const cache_admission&) = delete;
    cache_admission& operator=(const cache_admission&) = delete;
    ~cache_admission() {
        if (account) account->used -= cost;
    }
    seastar::lw_shared_ptr<cache_account> account;
    std::optional<workload_reservation> funding;
    // What the entry this one replaces was remembered by.
    cache_hook remembered;
    std::uint64_t cost{0};
    std::uint32_t shell{0};
    // Reads of the value that are known to be still to come.
    std::uint32_t expected{0};
};

template<typename Value>
struct cached : cache_entry {
    static_assert(std::is_nothrow_move_constructible_v<Value>);
    static_assert(std::is_nothrow_destructible_v<Value>);
    cached(cache_admission&& admitted, const cache_entry_kind& kind) noexcept
      : cache_entry(std::move(admitted), kind) {}

    [[nodiscard]] cache_join<Value>
    join(seastar::abort_source& caller) noexcept {
        return cache_join<Value>{*this, caller};
    }

    std::optional<Value> value;

protected:
    ~cached() = default;
};

// The one place that knows an entry's type.
template<typename Entry>
inline constexpr cache_entry_kind entry_kind{
  .unlink =
    [](cache_entry& entry) noexcept { static_cast<Entry&>(entry).unlink(); },
  .discard =
    [](cache_entry& entry) noexcept {
        static_cast<Entry&>(entry).value.reset();
    },
  .destroy =
    [](cache_entry& entry) noexcept { delete &static_cast<Entry&>(entry); },
};

template<typename Value>
struct slot_entry final : cached<Value> {
    slot_entry(cache_admission&& admitted, slot_entry*& place) noexcept
      : cached<Value>(std::move(admitted), entry_kind<slot_entry>)
      , home(&place) {
        place = this;
        this->installed();
    }
    void unlink() noexcept { *home = nullptr; }
    slot_entry** home;
};

template<typename Key, typename Value>
struct keyed_entry final : cached<Value> {
    static_assert(std::is_nothrow_copy_constructible_v<Key>);
    using tree_hook = boost::intrusive::avl_set_member_hook<
      boost::intrusive::link_mode<boost::intrusive::auto_unlink>>;
    keyed_entry(cache_admission&& admitted, const Key& key) noexcept
      : cached<Value>(std::move(admitted), entry_kind<keyed_entry>)
      , key(key) {}
    void unlink() noexcept { link.unlink(); }
    tree_hook link;
    Key key;
};

} // namespace detail

// A held value stays where and what it was, and charged: a value in use is
// never evicted. Never empty when a lookup returned it as found.
template<typename Value>
class cache_ref final {
public:
    cache_ref() noexcept = default;
    cache_ref(const cache_ref& other) noexcept
      : entry_(other.entry_) {
        if (entry_) entry_->hold();
    }
    cache_ref(cache_ref&& other) noexcept
      : entry_(std::exchange(other.entry_, nullptr)) {}
    cache_ref& operator=(const cache_ref& other) noexcept {
        if (this != &other) *this = cache_ref{other};
        return *this;
    }
    cache_ref& operator=(cache_ref&& other) noexcept {
        if (this != &other) {
            reset();
            entry_ = std::exchange(other.entry_, nullptr);
        }
        return *this;
    }
    ~cache_ref() { reset(); }

    explicit operator bool() const noexcept { return entry_ != nullptr; }
    [[nodiscard]] const Value& operator*() const noexcept {
        return *entry_->value;
    }
    [[nodiscard]] const Value* operator->() const noexcept {
        return &*entry_->value;
    }
    // The value, when the entry has one: nothing for an empty reference and
    // for an entry whose load has not ended.
    [[nodiscard]] const Value* value() const noexcept {
        return entry_ != nullptr && entry_->value ? &*entry_->value : nullptr;
    }
    void reset() noexcept {
        if (auto* held = std::exchange(entry_, nullptr)) held->release();
    }
    // Marks a use of the value, for whoever was given it by a lookup that
    // is not one: see cache_index::floor().
    void use() const noexcept { entry_->hook.touch(); }
    [[nodiscard]] bool funded() const noexcept { return entry_->funded(); }

private:
    friend struct detail::cached<Value>;
    friend class cache_slot<Value>;
    friend class cache_load<Value>;
    friend class cache_join<Value>;
    template<typename Key, typename Other>
    friend class cache_index;
    explicit cache_ref(detail::cached<Value>& held) noexcept
      : entry_(&held) {
        held.hold();
    }
    detail::cached<Value>* entry_{nullptr};
};

// One caller's wait for a load, held in its frame: waiting allocates nothing,
// and it is neither copied nor moved. `caller` releases this caller alone; an
// unexpected exception of the load is rethrown.
template<typename Value>
class [[nodiscard]] cache_join final {
public:
    using output = runtime::result<cache_ref<Value>>;

    cache_join(const cache_join&) = delete;
    cache_join& operator=(const cache_join&) = delete;
    cache_join(cache_join&&) = delete;
    cache_join& operator=(cache_join&&) = delete;
    ~cache_join() = default;

    [[nodiscard]] bool await_ready() const noexcept {
        return !told_ || told_->await_ready();
    }
    template<typename Promise>
    void await_suspend(std::coroutine_handle<Promise> caller) noexcept {
        told_->await_suspend(caller);
    }
    output await_resume() {
        if (!told_) return std::move(*answered_);
        if (const auto failed = told_->await_resume())
            return output{runtime::failure(*failed)};
        return output{std::move(held_)};
    }

private:
    friend struct detail::cached<Value>;
    friend class cache_slot<Value>;
    template<typename Key, typename Other>
    friend class cache_index;

    explicit cache_join(output answered) noexcept
      : answered_(std::move(answered)) {}
    cache_join(
      detail::cached<Value>& loading, seastar::abort_source& caller) noexcept
      : held_(loading) {
        // Held and listed before anything suspends: the waiter needs no
        // second lookup, whatever becomes of the entry meanwhile.
        loading.enlist(waiting_);
        told_.emplace(waiting_.told.get_future());
        leaving_ = runtime::subscribe(
          caller, [this](const std::optional<std::exception_ptr>&) noexcept {
              if (!waiting_.is_linked()) return;
              waiting_.unlink();
              waiting_.told.set_value(detail::cache_error(errc::aborted));
          });
    }

    std::optional<output> answered_;
    cache_ref<Value> held_;
    // Before what waits on it: a promise outlives its future here.
    detail::cache_waiter waiting_;
    std::optional<seastar::internal::
                    awaiter<false, std::optional<runtime::operation_error>>>
      told_;
    seastar::optimized_optional<seastar::abort_source::subscription> leaving_;
};

// An entry held for its charge, not its value: keeps a part of the value
// charged for whoever was given it.
template<typename Value>
class cache_hold final {
public:
    cache_hold() noexcept = default;
    // NOLINTNEXTLINE(google-explicit-constructor,hicpp-explicit-conversions)
    cache_hold(cache_ref<Value> held) noexcept
      : held_(std::move(held)) {}

    explicit operator bool() const noexcept { return static_cast<bool>(held_); }
    [[nodiscard]] const Value* value() const noexcept { return held_.value(); }
    void reset() noexcept { held_.reset(); }
    void use() const noexcept { held_.use(); }
    [[nodiscard]] bool funded() const noexcept { return held_.funded(); }

private:
    cache_ref<Value> held_;
};

// The one load of an entry: it ends once, with the value or why not, telling
// every waiter. Dropped without either, it fails with `closed`.
template<typename Value>
class cache_load final {
public:
    cache_load(cache_load&& other) noexcept
      : entry_(std::exchange(other.entry_, nullptr)) {}
    cache_load& operator=(cache_load&& other) noexcept {
        if (this != &other) {
            if (entry_) end(detail::cache_error(errc::closed));
            entry_ = std::exchange(other.entry_, nullptr);
        }
        return *this;
    }
    cache_load(const cache_load&) = delete;
    cache_load& operator=(const cache_load&) = delete;
    ~cache_load() {
        if (entry_) end(detail::cache_error(errc::closed));
    }

    // `value` holds no more than the load was admitted for.
    void publish(Value value) && noexcept {
        entry_->value.emplace(std::move(value));
        end(std::nullopt);
    }
    // The same, and the value held for the load's own caller.
    [[nodiscard]] cache_ref<Value> publish_held(Value value) && noexcept {
        cache_ref<Value> held{*entry_};
        entry_->value.emplace(std::move(value));
        end(std::nullopt);
        return held;
    }
    void fail(runtime::operation_error why) && noexcept { end(why); }
    void fail(std::exception_ptr thrown) && noexcept {
        end(std::nullopt, std::move(thrown));
    }

    // The value will hold `backing`; see cache_entry::resize().
    [[nodiscard]] runtime::result<void> resize(byte_count backing) noexcept {
        return entry_->resize(backing.value());
    }
    // The entry held before its load ends, charged for whoever was given part
    // early; it has no value until the load publishes one.
    [[nodiscard]] cache_hold<Value> hold() const noexcept {
        return cache_hold<Value>{cache_ref<Value>{*entry_}};
    }
    void fetched() noexcept { entry_->fetched(); }

private:
    friend class cache_slot<Value>;
    template<typename Key, typename Other>
    friend class cache_index;
    explicit cache_load(detail::cached<Value>& loading) noexcept
      : entry_(&loading) {
        loading.hold();
    }
    void end(
      std::optional<runtime::operation_error> failed,
      std::exception_ptr thrown = {}) noexcept {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-CACHE-LOAD-LIVE"},
          entry_ != nullptr,
          "a cache load ended twice");
        auto* loaded = std::exchange(entry_, nullptr);
        loaded->settle(failed, std::move(thrown));
        loaded->release();
    }
    detail::cached<Value>* entry_;
};

// A bounded shard-local cache of immutable values, each loaded once and found
// only through its object's own index (cache_slot or cache_index). Admitted
// once for its capacity; an entry's whole cost is taken before its load and
// given back when it is out of its index and unheld. Nothing waits for bytes:
// it evicts what was not used again and is not held, or refuses, and the
// reader loads under its own reservation. Loads are the cache's own work, in
// bounded slots. stop() is joined before destruction; `budget` outlives the
// cache, and entries and their holders may outlive it.
class page_cache final : public runtime::shard_affine {
public:
    [[nodiscard]] static runtime::result<std::unique_ptr<page_cache>>
    make(workload_budget& budget, page_cache_config config);
    // What make() reserves of `budget`: its whole capacity, the cache and its
    // account.
    [[nodiscard]] static runtime::result<byte_count>
    charge(const workload_budget& budget, const page_cache_config& config);
    page_cache(const page_cache&) = delete;
    page_cache& operator=(const page_cache&) = delete;
    ~page_cache();

    [[nodiscard]] page_cache_snapshot snapshot() const noexcept;
    // The cache's charge for one allocation of `requested` bytes.
    [[nodiscard]] runtime::result<byte_count>
    allocation_charge(byte_count requested) const noexcept {
        assert_current();
        return budget_.allocation_charge(requested);
    }

    // One of the load slots, for a read of the cache's own budget that fills
    // nothing here, so that no more such reads run at once than loads would.
    class read_turn final {
    private:
        friend class page_cache;
        read_turn(
          seastar::gate::holder entered,
          runtime::unit_queue::units held) noexcept
          : entered_(std::move(entered))
          , held_(std::move(held)) {}
        // Declared first: the stop waits until the slot went back.
        seastar::gate::holder entered_;
        runtime::unit_queue::units held_;
    };
    // Waits for it in arrival order with the loads; `abort`, when given, or the
    // stop ends the wait. It goes back when dropped.
    [[nodiscard]] seastar::future<runtime::result<read_turn>>
    take_turn(seastar::abort_source* abort);

    // Refuses what comes next, ends slot waits, joins loads and lets every
    // value go in bounded steps; held values live on until released. Called
    // once.
    [[nodiscard]] seastar::future<> stop();

    // A load refused for room: queue_full (none now) or out_of_range (too large
    // to keep). Its reader may load it under its own reservation.
    [[nodiscard]] static constexpr bool unkept(errc code) noexcept {
        return code == errc::queue_full || code == errc::out_of_range;
    }
    // A lent value's entry, at most 2 KiB (cache_slot::fetch_or_lend()), within
    // this in every charge profile.
    static constexpr std::uint64_t lent_entry_bytes = 4096;
    // A reservation from `lender` for a value of `backing` the cache has no
    // room for, and for its entry.
    [[nodiscard]] static runtime::result<workload_reservation>
    lend(workload_budget& lender, byte_count backing) noexcept {
        try {
            return lender.try_reserve(
              byte_count{backing.value() + lent_entry_bytes});
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::cache_error(errc::resource_exhausted));
        }
    }

private:
    template<typename Value>
    friend class cache_slot;
    template<typename Key, typename Value>
    friend class cache_index;
    using slot = runtime::unit_queue::units;
    page_cache(
      workload_budget& budget,
      seastar::lw_shared_ptr<detail::cache_account> account,
      std::uint32_t slots);

    // Takes an entry's cost, evicting for it; with `funding`, charged there
    // instead. queue_full: no room now; out_of_range: too large to keep.
    [[nodiscard]] runtime::result<detail::cache_admission> admit(
      byte_count backing,
      std::size_t entry_bytes,
      std::optional<workload_reservation> funding,
      std::uint32_t expected,
      const cache_hook* remembered);

    [[nodiscard]] std::optional<slot> try_slot() noexcept {
        if (stopped_) return std::nullopt;
        return runtime::try_get_units(slots_, 1);
    }

    // The value at `place`, held: from the load in flight, or from a load
    // this starts as the cache's own.
    template<typename Place, typename Loader>
    seastar::future<runtime::result<cache_ref<typename Place::value_type>>>
    fetch(
      Place place,
      byte_count backing,
      Loader loader,
      seastar::abort_source& caller,
      const workload_reservation* funding,
      std::uint32_t readers) {
        using output = runtime::result<cache_ref<typename Place::value_type>>;
        assert_current();
        if (!place.loading()) {
            // Joined by stop() until the load starts or the caller is turned
            // away: a caller waiting for a slot is still in the cache.
            auto entered = loads_.try_hold();
            if (!entered)
                co_return output{
                  runtime::failure(detail::cache_error(errc::closed))};
            auto taken = try_slot();
            if (!taken) {
                // stop() closes loads_, just entered, in the same step it sets
                // stopped_. In arrival order; the wait ends without a slot on
                // release or stop.
                if (auto waited = co_await slots_.wait(1, &caller); !waited)
                    co_return output{runtime::failure(
                      detail::cache_error(
                        caller.abort_requested() ? errc::aborted
                                                 : errc::closed))};
                taken.emplace(slots_, 1);
                // A caller released as the slot came gives it back.
                if (caller.abort_requested())
                    co_return output{
                      runtime::failure(detail::cache_error(errc::aborted))};
                // Whoever was let in meanwhile may have loaded it.
                if (auto hit = place.get()) co_return output{std::move(hit)};
            }
            if (!place.loading()) {
                auto led = place.lead(*this, backing, std::nullopt, readers);
                if (!led && funding != nullptr && unkept(led.error().code()))
                    led = place.lead(*this, backing, funding->share(), 0);
                if (!led) co_return output{runtime::failure(led.error())};
                // Listed before the load starts: a load that ends at once
                // has told its waiters by the time it returns.
                auto waiting = place.wait(caller);
                start(std::move(*led), std::move(loader), std::move(*taken));
                entered.reset();
                co_return co_await waiting;
            }
            // The slot goes back here: another caller's load is in flight.
        }
        // An owner-led load is not waited for: there is no room for the value.
        if (!place.fetching())
            co_return output{
              runtime::failure(detail::cache_error(errc::queue_full))};
        co_return co_await place.join(caller);
    }

    template<typename Place, typename Loader>
    bool prefetch(
      Place place, byte_count backing, Loader loader, std::uint32_t readers) {
        assert_current();
        if (place.ready() || place.loading()) return false;
        auto taken = try_slot();
        if (!taken) return false;
        auto led = place.lead(*this, backing, std::nullopt, readers);
        if (!led) return false;
        start(std::move(*led), std::move(loader), std::move(*taken));
        return true;
    }

    // A load that cannot start has failed, and its waiters are told.
    template<typename Value, typename Loader>
    void start(cache_load<Value>&& load, Loader loader, slot&& taken) {
        load.fetched();
        auto running = loads_.try_hold();
        if (!running) {
            std::move(load).fail(detail::cache_error(errc::closed));
            return;
        }
        try {
            // It runs to its first wait here, and by then holds all three.
            static_cast<void>(run<Value, Loader>(
              std::move(load),
              std::move(loader),
              std::move(taken),
              std::move(*running)));
        } catch (const std::bad_alloc&) {
            // No frame was made, so nothing was taken over.
            std::move(load).fail(detail::cache_error(errc::resource_exhausted));
        }
    }
    template<typename Value, typename Loader>
    seastar::future<> run(
      cache_load<Value>&& led,
      std::type_identity_t<Loader>&& loading,
      slot&& taken,
      seastar::gate::holder running) {
        // Taken over before anything suspends: whoever started this keeps
        // none of it, and may be gone when it ends.
        auto load = std::move(led);
        auto loader = std::move(loading);
        const auto held = std::move(taken);
        const auto joined = std::move(running);
        auto loaded = co_await seastar::coroutine::as_future(
          seastar::with_scheduling_group(
            group_, [this, &loader] { return loader(stop_); }));
        // A loader that throws has failed like any other: an exception of
        // an expected family as its code, and any other as itself.
        if (loaded.failed()) {
            auto thrown = loaded.get_exception();
            if (const auto code = detail::recognized(thrown))
                std::move(load).fail(detail::cache_error(code->code()));
            else
                std::move(load).fail(std::move(thrown));
            co_return;
        }
        auto value = loaded.get();
        if (!value) {
            std::move(load).fail(value.error());
            co_return;
        }
        if constexpr (detail::priced_value<Value>) {
            if (auto sized = load.resize(value->charge()); !sized) {
                std::move(load).fail(sized.error());
                co_return;
            }
        }
        std::move(load).publish(std::move(*value));
    }

    workload_budget& budget_;
    seastar::lw_shared_ptr<detail::cache_account> account_;
    seastar::scheduling_group group_;
    runtime::unit_queue slots_;
    seastar::gate loads_;
    // Requested at stop, and by nothing else: a load is no caller's to end.
    seastar::abort_source stop_;
    bool stopped_{false};
};

// An object's one cached value: empty, loading or ready. A failed load leaves
// it empty. Destroying it lets the entry go; held values and loads in flight
// end for their holders and waiters.
template<typename Value>
class cache_slot final {
public:
    cache_slot() noexcept = default;
    cache_slot(const cache_slot&) = delete;
    cache_slot& operator=(const cache_slot&) = delete;
    ~cache_slot() { drop(); }

    [[nodiscard]] bool empty() const noexcept {
        return entry_ == nullptr || (!entry_->loading() && !entry_->value);
    }
    [[nodiscard]] bool loading() const noexcept {
        return entry_ && entry_->loading();
    }
    // The value, held, when it is ready. This is a use of it.
    [[nodiscard]] cache_ref<Value> get() noexcept {
        if (entry_ == nullptr || !entry_->value) return {};
        entry_->hook.touch();
        return cache_ref<Value>{*entry_};
    }

    // The value, held: at once, or after its load, started if none is in
    // flight. `loader` owns what it uses and may outlive this caller. A value
    // the cache cannot keep is still loaded under `funding`, shared, and never
    // kept.
    template<typename Loader>
    requires detail::cache_loader<Loader, Value>
    [[nodiscard]] seastar::future<runtime::result<cache_ref<Value>>> fetch(
      page_cache& cache,
      byte_count backing,
      Loader loader,
      seastar::abort_source& caller,
      const workload_reservation* funding = nullptr,
      std::uint32_t readers = 0) {
        using output = runtime::result<cache_ref<Value>>;
        if (auto hit = get())
            return seastar::make_ready_future<output>(std::move(hit));
        if (caller.abort_requested())
            return seastar::make_ready_future<output>(
              runtime::failure(detail::cache_error(errc::aborted)));
        return cache.fetch(
          place{*this}, backing, std::move(loader), caller, funding, readers);
    }
    // As fetch(), but a value the cache cannot keep loads under a reservation
    // `lender` lends (page_cache::lend()).
    template<typename Loader>
    requires detail::cache_loader<Loader, Value>
             && std::copy_constructible<Loader>
    [[nodiscard]] seastar::future<runtime::result<cache_ref<Value>>>
    fetch_or_lend(
      page_cache& cache,
      byte_count backing,
      Loader loader,
      seastar::abort_source& caller,
      workload_budget& lender) {
        static_assert(2 * sizeof(entry) <= page_cache::lent_entry_bytes);
        auto loaded = co_await fetch(cache, backing, loader, caller);
        if (loaded || !page_cache::unkept(loaded.error().code()))
            co_return loaded;
        const auto funding = page_cache::lend(lender, backing);
        if (!funding) co_return loaded;
        co_return co_await fetch(
          cache, backing, std::move(loader), caller, &*funding);
    }

    // Starts an empty slot's load; its cost is taken first and a refusal
    // changes nothing. `readers`: reads known to be still to come, for which
    // the value is kept; once they all came it goes before other values.
    [[nodiscard]] runtime::result<cache_load<Value>> lead(
      page_cache& cache,
      byte_count backing,
      std::optional<workload_reservation> funding = std::nullopt,
      std::uint32_t readers = 0) {
        std::optional<cache_hook> remembered;
        if (entry_) {
            if (entry_->loading() || entry_->value)
                return runtime::failure(
                  detail::cache_error(errc::already_exists));
            // What it remembers passes to the entry that replaces it.
            remembered.emplace(entry_->hook);
            entry_->retire();
        }
        auto admitted = cache.admit(
          backing,
          sizeof(entry),
          std::move(funding),
          readers,
          remembered ? &*remembered : nullptr);
        if (!admitted) return runtime::failure(admitted.error());
        entry* made = nullptr;
        try {
            made = new entry{std::move(*admitted), entry_};
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::cache_error(errc::resource_exhausted));
        }
        return cache_load<Value>{*made};
    }

    // The value after the load in flight, each caller waiting in its own frame;
    // a use. Refused with not_found when the slot is empty.
    [[nodiscard]] cache_join<Value>
    join(seastar::abort_source& caller) noexcept {
        using output = runtime::result<cache_ref<Value>>;
        if (empty())
            return cache_join<Value>{
              output{runtime::failure(detail::cache_error(errc::not_found))}};
        entry_->hook.touch();
        if (!entry_->loading())
            return cache_join<Value>{output{cache_ref<Value>{*entry_}}};
        if (caller.abort_requested())
            return cache_join<Value>{
              output{runtime::failure(detail::cache_error(errc::aborted))}};
        return entry_->join(caller);
    }

    // Lets the entry go, whatever its state.
    void drop() noexcept {
        if (entry_) entry_->retire();
    }

private:
    friend class page_cache;
    using entry = detail::slot_entry<Value>;
    struct place final {
        using value_type = Value;
        cache_slot& at;
        [[nodiscard]] cache_ref<Value> get() const noexcept { return at.get(); }
        [[nodiscard]] bool loading() const noexcept { return at.loading(); }
        [[nodiscard]] bool fetching() const noexcept {
            return at.entry_ != nullptr && at.entry_->fetching();
        }
        [[nodiscard]] auto join(seastar::abort_source& caller) const {
            return at.join(caller);
        }
        // The wait of the caller that asked for the load: asking is not a
        // second use.
        [[nodiscard]] auto wait(seastar::abort_source& caller) const {
            return at.entry_->join(caller);
        }
        [[nodiscard]] auto lead(
          page_cache& cache,
          byte_count backing,
          std::optional<workload_reservation> funding,
          std::uint32_t readers) const {
            return at.lead(cache, backing, std::move(funding), readers);
        }
    };
    entry* entry_{nullptr};
};

// An object's cached values in key order; each key is a cache_slot.
template<typename Key, typename Value>
class cache_index final {
public:
    cache_index() noexcept = default;
    cache_index(const cache_index&) = delete;
    cache_index& operator=(const cache_index&) = delete;
    ~cache_index() { clear(); }

    // Whether it holds no entry, not even one it only remembers.
    [[nodiscard]] bool empty() const noexcept { return entries_.empty(); }
    [[nodiscard]] bool loading(const Key& key) const noexcept {
        const auto found = entries_.find(key);
        return found != entries_.end() && found->loading();
    }
    // Whether `key` holds a value or the load of one. Not a use of either.
    [[nodiscard]] bool holds(const Key& key) const noexcept {
        const auto found = entries_.find(key);
        return found != entries_.end() && (found->loading() || found->value);
    }
    // The value under `key`, held, when it is ready. This is a use of it.
    [[nodiscard]] cache_ref<Value> get(const Key& key) noexcept {
        const auto found = entries_.find(key);
        if (found == entries_.end() || !found->value) return {};
        found->hook.touch();
        return cache_ref<Value>{*found};
    }
    // The value under the greatest key at or below `key`, held when ready; a
    // use unless the caller says otherwise.
    [[nodiscard]] cache_ref<Value>
    floor(const Key& key, bool use = true) noexcept {
        auto after = entries_.upper_bound(key);
        if (after == entries_.begin()) return {};
        --after;
        if (!after->value) return {};
        if (use) after->hook.touch();
        return cache_ref<Value>{*after};
    }

    // As cache_slot::fetch(), for the key.
    template<typename Loader>
    requires detail::cache_loader<Loader, Value>
    [[nodiscard]] seastar::future<runtime::result<cache_ref<Value>>> fetch(
      page_cache& cache,
      const Key& key,
      byte_count backing,
      Loader loader,
      seastar::abort_source& caller,
      const workload_reservation* funding = nullptr,
      std::uint32_t readers = 0) {
        using output = runtime::result<cache_ref<Value>>;
        if (auto hit = get(key))
            return seastar::make_ready_future<output>(std::move(hit));
        if (caller.abort_requested())
            return seastar::make_ready_future<output>(
              runtime::failure(detail::cache_error(errc::aborted)));
        return cache.fetch(
          place{*this, key},
          backing,
          std::move(loader),
          caller,
          funding,
          readers);
    }

    // Prefetch: starts a load for nobody when a slot and the bytes are free
    // now. True when a load was started.
    template<typename Loader>
    requires detail::cache_loader<Loader, Value>
    bool prefetch(
      page_cache& cache,
      const Key& key,
      byte_count backing,
      Loader loader,
      std::uint32_t readers = 0) {
        return cache.prefetch(
          place{*this, key}, backing, std::move(loader), readers);
    }

    // As cache_slot::lead(), for the key.
    [[nodiscard]] runtime::result<cache_load<Value>> lead(
      page_cache& cache,
      const Key& key,
      byte_count backing,
      std::optional<workload_reservation> funding = std::nullopt,
      std::uint32_t readers = 0) {
        std::optional<cache_hook> remembered;
        if (const auto found = entries_.find(key); found != entries_.end()) {
            if (found->loading() || found->value)
                return runtime::failure(
                  detail::cache_error(errc::already_exists));
            // What it remembers passes to the entry that replaces it.
            remembered.emplace(found->hook);
            found->retire();
        }
        // Admission evicts, and what it evicts may be this index's own.
        auto admitted = cache.admit(
          backing,
          sizeof(entry),
          std::move(funding),
          readers,
          remembered ? &*remembered : nullptr);
        if (!admitted) return runtime::failure(admitted.error());
        entry* made = nullptr;
        try {
            made = new entry{std::move(*admitted), key};
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::cache_error(errc::resource_exhausted));
        }
        // Found only now: making room may have changed the index.
        typename set::insert_commit_data spot;
        entries_.insert_check(key, spot);
        entries_.insert_commit(*made, spot);
        made->installed();
        return cache_load<Value>{*made};
    }

    // As cache_slot::join(), for the key.
    [[nodiscard]] cache_join<Value>
    join(const Key& key, seastar::abort_source& caller) noexcept {
        using output = runtime::result<cache_ref<Value>>;
        const auto found = entries_.find(key);
        if (found == entries_.end() || (!found->loading() && !found->value))
            return cache_join<Value>{
              output{runtime::failure(detail::cache_error(errc::not_found))}};
        found->hook.touch();
        if (!found->loading())
            return cache_join<Value>{output{cache_ref<Value>{*found}}};
        if (caller.abort_requested())
            return cache_join<Value>{
              output{runtime::failure(detail::cache_error(errc::aborted))}};
        return found->join(caller);
    }

    void drop(const Key& key) noexcept {
        const auto found = entries_.find(key);
        if (found != entries_.end()) found->retire();
    }
    // Lets every entry at or above `from` go, and with them the entry below
    // unless `below` says of its value that it ends before `from`. An entry
    // below that has no value yet goes too.
    template<typename Below>
    requires std::is_nothrow_invocable_r_v<bool, Below&, const Value&>
    void truncate(const Key& from, Below below) noexcept {
        auto first = entries_.lower_bound(from);
        if (first != entries_.begin()) {
            const auto before = std::prev(first);
            // rule out if possible, otherwise always be pessimistic
            if (!before->value || !below(*before->value)) first = before;
        }
        while (first != entries_.end()) {
            auto& gone = *first;
            ++first;
            gone.retire();
        }
    }
    // Lets every entry go in bounded steps; held values live on until released.
    // Nothing is added meanwhile.
    [[nodiscard]] seastar::future<> clear_gently() {
        // It restarts from the beginning of the index at each scheduling
        // point, so that no position in it lives across one.
        while (!entries_.empty()) {
            do {
                entries_.begin()->retire();
            } while (!entries_.empty() && !seastar::need_preempt());
            co_await seastar::coroutine::maybe_yield();
        }
    }
    // Lets every entry go at once.
    void clear() noexcept {
        entries_.clear_and_dispose(
          [](entry* gone) noexcept { gone->retired(); });
    }

private:
    friend class page_cache;
    using entry = detail::keyed_entry<Key, Value>;
    struct key_of final {
        using type = Key;
        const Key& operator()(const entry& held) const noexcept {
            return held.key;
        }
    };
    // Looked into far more often than it changes.
    using set = boost::intrusive::avl_set<
      entry,
      boost::intrusive::
        member_hook<entry, typename entry::tree_hook, &entry::link>,
      boost::intrusive::key_of_value<key_of>,
      boost::intrusive::constant_time_size<false>>;
    // One key, looked up again at each use.
    struct place final {
        using value_type = Value;
        cache_index& at;
        Key key;
        [[nodiscard]] cache_ref<Value> get() const noexcept {
            return at.get(key);
        }
        [[nodiscard]] bool loading() const noexcept { return at.loading(key); }
        [[nodiscard]] bool fetching() const noexcept {
            const auto found = at.entries_.find(key);
            return found != at.entries_.end() && found->fetching();
        }
        [[nodiscard]] bool ready() const noexcept {
            const auto found = at.entries_.find(key);
            return found != at.entries_.end() && found->value.has_value();
        }
        [[nodiscard]] auto join(seastar::abort_source& caller) const {
            return at.join(key, caller);
        }
        // The wait of the caller that asked for the load: asking is not a
        // second use.
        [[nodiscard]] auto wait(seastar::abort_source& caller) const {
            return at.entries_.find(key)->join(caller);
        }
        [[nodiscard]] auto lead(
          page_cache& cache,
          byte_count backing,
          std::optional<workload_reservation> funding,
          std::uint32_t readers) const {
            return at.lead(cache, key, backing, std::move(funding), readers);
        }
    };
    set entries_;
};

} // namespace kwaque::storage
