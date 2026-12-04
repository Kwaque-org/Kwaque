#pragma once

#include "src/base/allocation.h"
#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/runtime/error.h"
#include "src/storage/workload_budget.h"

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

namespace kwaque::storage {

// A table of at most `capacity` elements, made once, in fragments that each
// stay one allocation in every charge profile and are each reserved at their
// final size when it is made, so that nothing a push or a drop does
// allocates or frees. One pass drops the elements a predicate names and
// keeps the rest in the order they were added. Elements are copied in place,
// where nothing may throw. A table moved from is empty, with no capacity.
template<typename T>
class fragment_table final {
    static_assert(
      std::is_nothrow_copy_constructible_v<T>
      && std::is_nothrow_copy_assignable_v<T>);

public:
    // The most elements one fragment holds: its bytes and what the debug
    // and sanitizer charge profiles add to them stay within one allocation.
    static constexpr std::size_t fragment_elements
      = (maximum_contiguous_allocation_bytes
         - maximum_allocation_overhead_bytes)
        / sizeof(T);
    static_assert(fragment_elements != 0);

    fragment_table() noexcept = default;
    fragment_table(fragment_table&& other) noexcept
      : fragments_(std::exchange(other.fragments_, {}))
      , per_(std::exchange(other.per_, 1))
      , capacity_(std::exchange(other.capacity_, 0))
      , size_(std::exchange(other.size_, 0)) {}
    fragment_table& operator=(fragment_table&& other) noexcept {
        if (this != &other) {
            fragments_ = std::exchange(other.fragments_, {});
            per_ = std::exchange(other.per_, 1);
            capacity_ = std::exchange(other.capacity_, 0);
            size_ = std::exchange(other.size_, 0);
        }
        return *this;
    }
    fragment_table(const fragment_table&) = delete;
    fragment_table& operator=(const fragment_table&) = delete;
    ~fragment_table() = default;

    // What a table of `capacity` elements is charged: each fragment and
    // their list.
    [[nodiscard]] static runtime::result<byte_count>
    charge(const workload_budget& budget, std::uint32_t capacity) noexcept {
        if (capacity == 0) return byte_count{};
        const auto [fragments, per] = shaped(capacity);
        const auto each = budget.allocation_charge(byte_count{per * sizeof(T)});
        const auto list = budget.allocation_charge(
          byte_count{fragments * sizeof(std::vector<T>)});
        if (!each) return runtime::failure(each.error());
        if (!list) return runtime::failure(list.error());
        const auto all = each->checked_mul(fragments);
        const auto sum = all ? all->checked_add(*list) : std::nullopt;
        if (!sum)
            return runtime::failure(
              runtime::operation_error{
                errc::out_of_range, runtime::operation_kind::resource});
        return *sum;
    }
    // A native allocation failure throws.
    [[nodiscard]] static fragment_table make(std::uint32_t capacity) {
        fragment_table made;
        if (capacity == 0) return made;
        const auto [fragments, per] = shaped(capacity);
        made.fragments_.reserve(fragments);
        for (std::size_t i = 0; i != fragments; ++i) {
            made.fragments_.emplace_back();
            made.fragments_.back().reserve(per);
        }
        made.per_ = per;
        made.capacity_ = capacity;
        return made;
    }

    [[nodiscard]] std::uint32_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] std::uint32_t size() const noexcept { return size_; }
    [[nodiscard]] bool full() const noexcept { return size_ == capacity_; }
    [[nodiscard]] const T& operator[](std::uint32_t at) const noexcept {
        return fragments_[at / per_][at % per_];
    }
    // An element kept, to change in place.
    [[nodiscard]] T& operator[](std::uint32_t at) noexcept { return slot(at); }
    // Requires room. The fragment it lands in was reserved whole.
    void push(const T& value) noexcept {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-FRAGMENT-TABLE-ROOM"},
          size_ < capacity_,
          "an element was kept in a fixed table with no place for it");
        fragments_[size_ / per_].push_back(value);
        ++size_;
    }
    // Drops every element `dropped` names, in one pass, and says how many.
    template<typename Dropped>
    std::uint32_t drop(Dropped dropped) noexcept {
        std::uint32_t kept = 0;
        for (std::uint32_t at = 0; at != size_; ++at) {
            if (dropped((*this)[at])) continue;
            if (kept != at) slot(kept) = (*this)[at];
            ++kept;
        }
        // The last places first: no fragment frees what it reserved.
        for (auto at = size_; at != kept; --at)
            fragments_[(at - 1) / per_].pop_back();
        return std::exchange(size_, kept) - kept;
    }

    class iterator final {
    public:
        using iterator_category = std::forward_iterator_tag;
        using value_type = T;
        using difference_type = std::ptrdiff_t;
        using pointer = const T*;
        using reference = const T&;

        iterator() noexcept = default;
        iterator(const fragment_table* table, std::uint32_t at) noexcept
          : table_(table)
          , at_(at) {}
        reference operator*() const noexcept { return (*table_)[at_]; }
        pointer operator->() const noexcept { return &(*table_)[at_]; }
        iterator& operator++() noexcept {
            ++at_;
            return *this;
        }
        iterator operator++(int) noexcept {
            auto before = *this;
            ++at_;
            return before;
        }
        bool operator==(const iterator& other) const noexcept {
            return at_ == other.at_;
        }

    private:
        const fragment_table* table_{nullptr};
        std::uint32_t at_{0};
    };
    [[nodiscard]] iterator begin() const noexcept { return {this, 0}; }
    [[nodiscard]] iterator end() const noexcept { return {this, size_}; }

private:
    // How many fragments, and how many elements each, for `capacity`.
    [[nodiscard]] static std::pair<std::size_t, std::size_t>
    shaped(std::uint32_t capacity) noexcept {
        const auto fragments = (capacity + fragment_elements - 1)
                               / fragment_elements;
        return {fragments, (capacity + fragments - 1) / fragments};
    }
    [[nodiscard]] T& slot(std::uint32_t at) noexcept {
        return fragments_[at / per_][at % per_];
    }

    std::vector<std::vector<T>> fragments_;
    std::size_t per_{1};
    std::uint32_t capacity_{0}, size_{0};
};

} // namespace kwaque::storage
