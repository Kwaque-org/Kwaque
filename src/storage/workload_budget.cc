#include "src/storage/workload_budget.h"

#include "src/base/allocation.h"
#include "src/base/invariant.h"
#include "src/bytes/allocation_profile.h"

#include <seastar/core/semaphore.hh>

#include <algorithm>
#include <initializer_list>
#include <limits>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <utility>

namespace kwaque::storage {
namespace {
runtime::operation_error budget_error(errc code) noexcept {
    return runtime::operation_error{code, runtime::operation_kind::resource};
}

runtime::operation_error buffer_cost_error(std::error_code source) noexcept {
    for (const auto code : {errc::invalid_argument, errc::out_of_range}) {
        if (source == code) return budget_error(code);
    }
    KWAQUE_INVARIANT(
      invariant_id{"KQ-STORAGE-ALLOCATION-COST"},
      false,
      "buffer cost query returned an unexpected error category");
}
// Includes the shared allocation's control words and alignment.
constexpr std::uint64_t reservation_allocation_bound = 512;
} // namespace

namespace detail {
struct workload_budget_state final : runtime::shard_affine {
    workload_budget_state(
      resource::workload_handle value,
      workload_budget_limits bounds,
      bytes::allocation_charge_fn profile)
      : lease(std::move(value))
      , limits(bounds)
      , charge(profile)
      , workload_memory(&lease.memory_admission())
      , group(lease.scheduling_group())
      , tasks(bounds.tasks)
      , local_bytes(bounds.bytes.value())
      , handles(bounds.handles) {}
    ~workload_budget_state() { assert_current(); }
    resource::workload_handle lease;
    workload_budget_limits limits;
    bytes::allocation_charge_fn charge;
    seastar::semaphore* workload_memory;
    seastar::scheduling_group group;
    seastar::semaphore tasks, local_bytes, handles;
    std::uint64_t accepted{0}, rejected{0};
    // The most units held at once: raised where units are taken, never
    // where they return.
    std::uint64_t peak_tasks{0}, peak_bytes{0}, peak_handles{0};
    bool closed{false};
    [[nodiscard]] std::uint64_t held_tasks() const noexcept {
        return limits.tasks - static_cast<std::uint64_t>(tasks.current());
    }
    [[nodiscard]] std::uint64_t held_bytes() const noexcept {
        return limits.bytes.value()
               - static_cast<std::uint64_t>(local_bytes.current());
    }
    [[nodiscard]] std::uint64_t held_handles() const noexcept {
        return limits.handles - static_cast<std::uint64_t>(handles.current());
    }
    void raise_peaks() noexcept {
        peak_tasks = std::max(peak_tasks, held_tasks());
        peak_bytes = std::max(peak_bytes, held_bytes());
        peak_handles = std::max(peak_handles, held_handles());
    }
};

struct workload_reservation_state final : runtime::shard_affine {
    workload_reservation_state(
      seastar::lw_shared_ptr<workload_budget_state> owner,
      seastar::semaphore_units<> task,
      seastar::semaphore_units<> local,
      seastar::semaphore_units<> workload,
      seastar::semaphore_units<> handle,
      byte_count charged,
      byte_count retained)
      : owner(std::move(owner))
      , task(std::move(task))
      , local(std::move(local))
      , workload(std::move(workload))
      , handle(std::move(handle))
      , charged(charged)
      , retained(retained) {}
    ~workload_reservation_state() {
        assert_current();
        if (released) {
            task.return_all();
            local.return_all();
            workload.return_all();
            handle.return_all();
            released();
        }
    }
    // Units die before the lease and its semaphores, even after budget
    // teardown.
    seastar::lw_shared_ptr<workload_budget_state> owner;
    seastar::semaphore_units<> task, local, workload, handle;
    byte_count charged, retained;
    // Run once the allowance returned, when the last share is dropped.
    seastar::noncopyable_function<void() noexcept> released;
};
static_assert(
  sizeof(workload_reservation_state) + 64 <= reservation_allocation_bound);
} // namespace detail

workload_reservation::workload_reservation(
  seastar::lw_shared_ptr<detail::workload_reservation_state> value) noexcept
  : state_(std::move(value)) {}
workload_reservation::workload_reservation(
  workload_reservation&& other) noexcept {
    if (other.state_) other.state_->assert_current();
    state_ = std::move(other.state_);
}
workload_reservation&
workload_reservation::operator=(workload_reservation&& other) noexcept {
    if (state_) state_->assert_current();
    if (other.state_) other.state_->assert_current();
    if (this != &other) state_ = std::move(other.state_);
    return *this;
}
workload_reservation::~workload_reservation() {
    if (state_) state_->assert_current();
}
workload_reservation workload_reservation::share() const noexcept {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-STORAGE-RESERVATION-LIVE"},
      bool(state_),
      "cannot share a moved reservation");
    state_->assert_current();
    return workload_reservation{state_};
}
byte_count workload_reservation::bytes() const noexcept {
    if (state_) state_->assert_current();
    return state_ ? state_->charged : byte_count{};
}
byte_count workload_reservation::retained_bytes() const noexcept {
    if (state_) state_->assert_current();
    return state_ ? state_->retained : byte_count{};
}
bool workload_reservation::exclusive() const noexcept {
    if (!state_) return false;
    state_->assert_current();
    return state_.use_count() == 1;
}

runtime::result<void>
workload_reservation::try_acquire_handles(std::uint32_t count) {
    if (!state_) return runtime::failure(budget_error(errc::closed));
    state_->assert_current();
    auto& owner = *state_->owner;
    const auto reject = [&owner](errc code) {
        ++owner.rejected;
        return runtime::failure(budget_error(code));
    };
    if (owner.closed) return reject(errc::closed);
    if (count == 0 || state_->handle.count() != 0)
        return reject(errc::invalid_argument);
    if (count > owner.limits.handles) return reject(errc::out_of_range);
    auto units = seastar::try_get_units(owner.handles, count);
    if (!units) return reject(errc::queue_full);
    state_->handle = std::move(*units);
    owner.raise_peaks();
    return {};
}
runtime::result<void>
workload_reservation::adopt(workload_reservation&& other) {
    if (!state_ || !other.state_)
        return runtime::failure(budget_error(errc::closed));
    state_->assert_current();
    other.state_->assert_current();
    auto& from = *other.state_;
    if (
      state_ == other.state_ || state_->owner != from.owner || !exclusive()
      || !other.exclusive() || from.handle.count() != 0 || from.released)
        return runtime::failure(budget_error(errc::invalid_argument));
    // The other state's control allocation is freed below, so only its
    // requested allowance stays charged.
    const auto overhead = from.charged.value() - from.retained.value();
    from.local.return_units(overhead);
    from.workload.return_units(overhead);
    state_->local.adopt(std::move(from.local));
    state_->workload.adopt(std::move(from.workload));
    state_->charged = byte_count{
      state_->charged.value() + from.retained.value()};
    state_->retained = byte_count{
      state_->retained.value() + from.retained.value()};
    other.state_ = nullptr;
    return {};
}

runtime::result<void> workload_reservation::on_release(
  seastar::noncopyable_function<void() noexcept> released) {
    if (!state_) return runtime::failure(budget_error(errc::closed));
    state_->assert_current();
    if (state_->released)
        return runtime::failure(budget_error(errc::invalid_argument));
    state_->released = std::move(released);
    return {};
}

workload_budget::workload_budget(
  resource::workload_handle lease,
  workload_budget_limits limits,
  bytes::allocation_charge_fn charge) {
    if (
      !charge || limits.tasks == 0 || limits.tasks > 65536
      || limits.handles == 0 || limits.handles > 65536
      || limits.bytes.value() == 0 || limits.bytes > lease.hard_budget()
      || limits.bytes.value() > seastar::semaphore::max_counter())
        throw std::invalid_argument("invalid storage workload budget");
    const auto overhead = charge(byte_count{reservation_allocation_bound});
    if (
      overhead.value() < reservation_allocation_bound
      || overhead.value() > maximum_contiguous_allocation_bytes
      || overhead >= limits.bytes)
        throw std::invalid_argument("invalid storage allocation profile");
    state_ = seastar::make_lw_shared<detail::workload_budget_state>(
      std::move(lease), limits, charge);
}
workload_budget::~workload_budget() {
    assert_current();
    close_admission();
}
void workload_budget::close_admission() noexcept {
    assert_current();
    state_->closed = true;
}
seastar::scheduling_group workload_budget::scheduling_group() const {
    assert_current();
    return state_->group;
}
runtime::result<byte_count>
workload_budget::allocation_charge(byte_count requested) const noexcept {
    assert_current();
    if (
      requested.value() == 0
      || requested.value() > maximum_contiguous_allocation_bytes)
        return runtime::failure(budget_error(errc::out_of_range));
    const auto served = state_->charge(requested);
    if (
      served < requested
      || served.value() > maximum_contiguous_allocation_bytes)
        return runtime::failure(budget_error(errc::out_of_range));
    return served;
}
workload_budget_snapshot workload_budget::snapshot() const noexcept {
    assert_current();
    return {
      .tasks = state_->held_tasks(),
      .bytes = state_->held_bytes(),
      .handles = state_->held_handles(),
      .accepted = state_->accepted,
      .rejected = state_->rejected,
      .peak_tasks = state_->peak_tasks,
      .peak_bytes = state_->peak_bytes,
      .peak_handles = state_->peak_handles};
}
workload_budget_limits workload_budget::limits() const noexcept {
    assert_current();
    return state_->limits;
}
bool workload_budget::owns(
  const workload_reservation& reservation) const noexcept {
    assert_current();
    if (reservation.state_) reservation.state_->assert_current();
    return reservation.state_ && reservation.state_->owner == state_;
}
bool workload_budget::shares_admission_with(
  const workload_budget& other) const noexcept {
    assert_current();
    other.assert_current();
    return state_ == other.state_
           || state_->workload_memory == other.state_->workload_memory;
}
runtime::result<byte_count>
workload_budget::reservation_charge(byte_count retained) const {
    assert_current();
    const auto overhead = state_->charge(
      byte_count{reservation_allocation_bound});
    const auto cost = retained.checked_add(overhead);
    if (!cost || *cost > state_->limits.bytes)
        return runtime::failure(budget_error(errc::out_of_range));
    return *cost;
}
runtime::result<workload_reservation>
workload_budget::try_reserve(byte_count retained) {
    assert_current();
    const auto reject = [this](errc code) {
        ++state_->rejected;
        return runtime::failure(budget_error(code));
    };
    if (state_->closed) return reject(errc::closed);
    const auto cost = reservation_charge(retained);
    if (!cost) return reject(cost.error().code());
    auto task = seastar::try_get_units(state_->tasks, 1);
    if (!task) return reject(errc::queue_full);
    auto local = seastar::try_get_units(state_->local_bytes, cost->value());
    if (!local) return reject(errc::queue_full);
    auto workload = seastar::try_get_units(
      *state_->workload_memory, cost->value());
    if (!workload) return reject(errc::queue_full);
    auto owned = seastar::make_lw_shared<detail::workload_reservation_state>(
      state_,
      std::move(*task),
      std::move(*local),
      std::move(*workload),
      seastar::semaphore_units<>{},
      *cost,
      retained);
    ++state_->accepted;
    state_->raise_peaks();
    return workload_reservation{std::move(owned)};
}
runtime::result<byte_count>
workload_budget::buffer_charge(const bytes::fragmented_buffer& buffer) const {
    assert_current();
    auto cost = buffer.allocation_cost(state_->charge);
    if (!cost) {
        return runtime::failure(buffer_cost_error(cost.error()));
    }
    if (
      cost->largest_allocation.value() > maximum_contiguous_allocation_bytes) {
        return runtime::failure(budget_error(errc::out_of_range));
    }
    auto total = cost->backing.checked_add(cost->descriptors);
    if (total) total = total->checked_add(cost->share_controls);
    if (!total) {
        return runtime::failure(budget_error(errc::out_of_range));
    }
    return *total;
}
runtime::result<workload_reservation> workload_budget::try_reserve_buffer(
  const bytes::fragmented_buffer& buffer, byte_count additional) {
    auto backing = buffer_charge(buffer);
    if (!backing) {
        ++state_->rejected;
        return runtime::failure(backing.error());
    }
    auto total = backing->checked_add(additional);
    if (!total) {
        ++state_->rejected;
        return runtime::failure(budget_error(errc::out_of_range));
    }
    return try_reserve(*total);
}

std::unique_ptr<workload_budget>
cut_budget(resource::workload_handle lease, workload_budget_limits limits) {
    return std::make_unique<workload_budget>(
      std::move(lease), limits, bytes::charge);
}

runtime::result<byte_count>
largest_chargeable(const workload_budget& budget, byte_count floor) noexcept {
    auto size = byte_count{maximum_contiguous_allocation_bytes};
    while (!budget.allocation_charge(size) && size > floor)
        size = byte_count{size.value() / 2};
    if (auto charged = budget.allocation_charge(size); !charged)
        return runtime::failure(charged.error());
    return size;
}

runtime::result<byte_count>
reservation_cost(const workload_budget& budget, byte_count retained) {
    // The state's own charge is below every budget's limit (the
    // constructor refuses a profile where it is not).
    const auto state = budget.reservation_charge(byte_count{});
    if (!state) return runtime::failure(state.error());
    const auto cost = retained.checked_add(*state);
    if (!cost) return runtime::failure(budget_error(errc::out_of_range));
    return *cost;
}

runtime::result<workload_charge> reservation_units(
  const workload_budget& budget, byte_count retained, std::uint32_t handles) {
    const auto cost = reservation_cost(budget, retained);
    if (!cost) return runtime::failure(cost.error());
    return workload_charge{*cost, 1, handles};
}

runtime::result<byte_count> chunked_allocation_charge(
  const workload_budget& budget,
  std::size_t count,
  std::size_t element) noexcept {
    if (count == 0 || element == 0) return byte_count{};
    const auto per = chunked_fragment_elements(element);
    // An element larger than a fragment makes no table of fragments.
    if (per == 0) return runtime::failure(budget_error(errc::invalid_argument));
    const auto fragments = (count + per - 1) / per;
    // The first fragment is reserved at its size; every later one is
    // allocated whole.
    const auto first = budget.allocation_charge(
      byte_count{std::min(count, per) * element});
    if (!first) return runtime::failure(first.error());
    auto total = *first;
    if (fragments > 1) {
        const auto whole = budget.allocation_charge(byte_count{per * element});
        if (!whole) return runtime::failure(whole.error());
        const auto rest = whole->checked_mul(fragments - 1);
        if (!rest) return runtime::failure(budget_error(errc::out_of_range));
        const auto sum = total.checked_add(*rest);
        if (!sum) return runtime::failure(budget_error(errc::out_of_range));
        total = *sum;
    }
    const auto list = budget.allocation_charge(
      byte_count{fragments * 3 * sizeof(void*)});
    if (!list) return runtime::failure(list.error());
    const auto sum = total.checked_add(*list);
    if (!sum) return runtime::failure(budget_error(errc::out_of_range));
    return *sum;
}

runtime::result<byte_count> chunked_tables_charge(
  const workload_budget& budget,
  std::initializer_list<chunked_table> tables) noexcept {
    byte_count total;
    for (const auto& table : tables) {
        const auto charged = chunked_allocation_charge(
          budget, table.count, table.element);
        if (!charged) return runtime::failure(charged.error());
        const auto sum = total.checked_add(*charged);
        if (!sum) return runtime::failure(budget_error(errc::out_of_range));
        total = *sum;
    }
    return total;
}

} // namespace kwaque::storage
