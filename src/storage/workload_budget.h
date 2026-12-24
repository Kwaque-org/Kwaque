#ifndef KWAQUE_SRC_STORAGE_WORKLOAD_BUDGET_H_
#define KWAQUE_SRC_STORAGE_WORKLOAD_BUDGET_H_

#include "src/base/allocation.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/resource/resource_manager.h"
#include "src/runtime/error.h"
#include "src/runtime/shard_affinity.h"

#include <seastar/core/shared_ptr.hh>
#include <seastar/util/noncopyable_function.hh>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <utility>

namespace kwaque::storage {

struct workload_budget_limits final {
    std::uint32_t tasks{64};
    byte_count bytes{64_MiB};
    std::uint32_t handles{64};
};

// What a budget holds now, and the most it held at once since it was made.
struct workload_budget_snapshot final {
    std::uint64_t tasks{0}, bytes{0}, handles{0}, accepted{0}, rejected{0};
    std::uint64_t peak_tasks{0}, peak_bytes{0}, peak_handles{0};
};

namespace detail {
struct workload_budget_state;
struct workload_reservation_state;
} // namespace detail

// The last alias releases admission. Sharing retains the same workload lease,
// including task/handle capacity, until the last output dies.
class workload_reservation final {
public:
    workload_reservation(workload_reservation&&) noexcept;
    workload_reservation& operator=(workload_reservation&&) noexcept;
    workload_reservation(const workload_reservation&) = delete;
    workload_reservation& operator=(const workload_reservation&) = delete;
    ~workload_reservation();
    [[nodiscard]] workload_reservation share() const noexcept;
    [[nodiscard]] byte_count bytes() const noexcept;
    // Excluding this reservation's own control allocation.
    [[nodiscard]] byte_count retained_bytes() const noexcept;
    // Required when transferring an allowance to fund new independent work.
    [[nodiscard]] bool exclusive() const noexcept;
    // No wait or new allocation; failure leaves the existing reservation owned.
    [[nodiscard]] runtime::result<void>
    try_acquire_handles(std::uint32_t count);
    // Only the requested allowance moves. No wait or new allocation; rejection
    // leaves both unchanged. A reservation with an on_release is never adopted.
    [[nodiscard]] runtime::result<void> adopt(workload_reservation&& other);
    // Runs `released` once its last share is dropped, after its allowance
    // returned. It must not throw.
    [[nodiscard]] runtime::result<void>
    on_release(seastar::noncopyable_function<void() noexcept> released);

private:
    friend class workload_budget;
    explicit workload_reservation(
      seastar::lw_shared_ptr<detail::workload_reservation_state>) noexcept;
    seastar::lw_shared_ptr<detail::workload_reservation_state> state_;
};

// Admission is nonwaiting: all units are obtained in order or rolled back
// before return. Never wait while holding resources the freeing path needs.
class workload_budget final : public runtime::shard_affine {
public:
    workload_budget(
      resource::workload_handle lease,
      workload_budget_limits limits,
      bytes::allocation_charge_fn charge);
    workload_budget(const workload_budget&) = delete;
    workload_budget& operator=(const workload_budget&) = delete;
    ~workload_budget();

    [[nodiscard]] runtime::result<workload_reservation>
    try_reserve(byte_count retained);
    [[nodiscard]] runtime::result<byte_count>
    allocation_charge(byte_count requested) const noexcept;
    [[nodiscard]] runtime::result<byte_count>
    buffer_charge(const bytes::fragmented_buffer&) const;
    [[nodiscard]] runtime::result<byte_count>
    reservation_charge(byte_count retained) const;
    [[nodiscard]] workload_budget_limits limits() const noexcept;
    [[nodiscard]] bool owns(const workload_reservation&) const noexcept;
    // The same budget, or two cut from one workload class, whose memory they
    // share.
    [[nodiscard]] bool
    shares_admission_with(const workload_budget&) const noexcept;
    [[nodiscard]] runtime::result<workload_reservation> try_reserve_buffer(
      const bytes::fragmented_buffer& buffer, byte_count additional = {});
    void close_admission() noexcept;
    [[nodiscard]] workload_budget_snapshot snapshot() const noexcept;
    [[nodiscard]] seastar::scheduling_group scheduling_group() const;

private:
    seastar::lw_shared_ptr<detail::workload_budget_state> state_;
};

// A budget of `limits` on `lease`, charging what the allocator serves
// (bytes::charge).
[[nodiscard]] std::unique_ptr<workload_budget>
cut_budget(resource::workload_handle lease, workload_budget_limits limits);

// What a table of `count` elements is charged. A fragment of a power-of-two
// element size fills exactly 128 KiB, which the debug and sanitizer charge
// model refuses; such a table is refused here, never later at an append.
[[nodiscard]] constexpr std::size_t
chunked_fragment_elements(std::size_t element) noexcept {
    return std::bit_floor(maximum_contiguous_allocation_bytes / element);
}
[[nodiscard]] runtime::result<byte_count> chunked_allocation_charge(
  const workload_budget& budget,
  std::size_t count,
  std::size_t element) noexcept;
// What such tables cost together, each of `count` elements of `element` bytes.
struct chunked_table final {
    std::size_t count, element;
};
[[nodiscard]] runtime::result<byte_count> chunked_tables_charge(
  const workload_budget& budget,
  std::initializer_list<chunked_table> tables) noexcept;
// The largest power of two from the contiguous ceiling down to `floor` whose
// served charge fits the ceiling. The debug and sanitizer profile prices a
// whole 128 KiB above it, so it is half that there.
[[nodiscard]] runtime::result<byte_count>
largest_chargeable(const workload_budget& budget, byte_count floor) noexcept;
// What one reservation of `retained` bytes costs `budget`, its own state
// included (workload_budget::reservation_charge()), whether or not the
// budget could hold it: a static charge that exceeds a budget is a figure
// to compare, not a refusal.
[[nodiscard]] runtime::result<byte_count>
reservation_cost(const workload_budget& budget, byte_count retained);

// What a static charge holds of a budget at once in each of the budget's
// units: its bytes, the task each reservation takes for as long as it lives
// (workload_budget::try_reserve()) and the handles those reservations hold
// (workload_reservation::try_acquire_handles()). Charges held at once add;
// of charges never held at once, either() bounds whichever is.
struct workload_charge final {
    byte_count bytes;
    std::uint64_t tasks{0}, handles{0};
    bool operator==(const workload_charge&) const = default;
};
[[nodiscard]] constexpr workload_charge
operator+(const workload_charge& a, const workload_charge& b) noexcept {
    return {
      byte_count{a.bytes.value() + b.bytes.value()},
      a.tasks + b.tasks,
      a.handles + b.handles};
}
// `count` of `charge` held at once.
[[nodiscard]] constexpr workload_charge
operator*(std::uint64_t count, const workload_charge& charge) noexcept {
    return {
      byte_count{count * charge.bytes.value()},
      count * charge.tasks,
      count * charge.handles};
}
// The larger of each unit of charges never held at once.
[[nodiscard]] constexpr workload_charge
either(std::initializer_list<workload_charge> charges) noexcept {
    workload_charge most;
    for (const auto& charge : charges) {
        most.bytes = std::max(most.bytes, charge.bytes);
        most.tasks = std::max(most.tasks, charge.tasks);
        most.handles = std::max(most.handles, charge.handles);
    }
    return most;
}
// One reservation of `retained` bytes that holds `handles` handles: its
// cost (reservation_cost()), its task and its handles.
[[nodiscard]] runtime::result<workload_charge> reservation_units(
  const workload_budget& budget,
  byte_count retained,
  std::uint32_t handles = 0);

} // namespace kwaque::storage

#endif // KWAQUE_SRC_STORAGE_WORKLOAD_BUDGET_H_
