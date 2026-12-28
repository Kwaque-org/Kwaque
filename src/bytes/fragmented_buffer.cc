#include "src/bytes/fragmented_buffer.h"

#include "src/base/error.h"
#include "src/base/units.h"

#include <seastar/core/deleter.hh>

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <ranges>
#include <utility>

namespace kwaque::bytes {

namespace {

[[nodiscard]] bool
add_would_overflow(std::uint64_t left, std::uint64_t right) noexcept {
    return right > std::numeric_limits<std::uint64_t>::max() - left;
}

[[nodiscard]] result<void> add_allocation_charge(
  buffer_allocation_cost& cost,
  byte_count& category,
  byte_count& total,
  byte_count requested,
  allocation_charge_fn charge) noexcept {
    if (requested.value() == 0) {
        return {};
    }
    const auto charged = charge(requested);
    if (charged < requested) {
        return failure(errc::invalid_argument);
    }
    const auto next_category = category.checked_add(charged);
    const auto next_total = total.checked_add(charged);
    if (!next_category || !next_total) {
        return failure(errc::out_of_range);
    }
    category = *next_category;
    total = *next_total;
    cost.largest_allocation = std::max(cost.largest_allocation, charged);
    return {};
}

[[nodiscard]] result<byte_count> descriptor_allocation_bytes(
  std::uint64_t count, std::size_t descriptor_size) noexcept {
    if (count > std::numeric_limits<std::uint64_t>::max() / descriptor_size) {
        return failure(errc::out_of_range);
    }
    return byte_count{count * descriptor_size};
}

// Deep copies use exact small allocations, then lower-bound powers of two
// capped at the process-wide contiguous-allocation ceiling.
[[nodiscard]] constexpr std::uint64_t
deep_copy_allocation_size(std::uint64_t remaining) noexcept {
    constexpr std::uint64_t max_small_allocation = 16_KiB;
    constexpr std::uint64_t max_chunk_size
      = maximum_contiguous_allocation_bytes;
    if (remaining <= max_small_allocation) {
        return remaining;
    }
    return std::min(std::bit_floor(remaining), max_chunk_size);
}

} // namespace

fragmented_buffer::fragmented_buffer(
  fragment_storage fragments,
  byte_count size,
  byte_count retained_bytes) noexcept
  : fragments_(std::move(fragments))
  , size_(size)
  , retained_bytes_(retained_bytes) {}

fragmented_buffer::fragmented_buffer(fragmented_buffer&& other) noexcept
  : fragments_(std::move(other.fragments_))
  , size_(std::exchange(other.size_, byte_count{}))
  , retained_bytes_(std::exchange(other.retained_bytes_, byte_count{})) {
    other.fragments_.clear();
    other.invalidate_presentation();
}

fragmented_buffer&
fragmented_buffer::operator=(fragmented_buffer&& other) noexcept {
    if (this != &other) {
        fragments_ = std::move(other.fragments_);
        other.fragments_.clear();
        size_ = std::exchange(other.size_, byte_count{});
        retained_bytes_ = std::exchange(other.retained_bytes_, byte_count{});
        invalidate_presentation();
        other.invalidate_presentation();
    }
    return *this;
}

result<byte_count>
fragmented_buffer::total_size(const fragment_storage& fragments) noexcept {
    std::uint64_t total = 0;
    for (const auto& fragment : fragments) {
        const auto fragment_size = static_cast<std::uint64_t>(
          fragment.storage.size());
        if (add_would_overflow(total, fragment_size)) {
            return failure(errc::out_of_range);
        }
        total += fragment_size;
    }
    return byte_count{total};
}

void fragmented_buffer::drop_empty_fragments() {
    for (auto current = fragments_.begin(); current != fragments_.end();) {
        if (!current->storage.empty()) {
            ++current;
            continue;
        }
        retained_bytes_ = *retained_bytes_.checked_sub(current->retained_bytes);
        current = fragments_.erase(current, current + 1);
    }
}

result<fragmented_buffer>
fragmented_buffer::copy_from_fragment(const fragment_type& fragment) {
    return copy_from_fragments(std::span<const fragment_type>{&fragment, 1});
}

result<fragmented_buffer>
fragmented_buffer::copy_from_fragments(std::span<const fragment_type> source) {
    std::size_t fragment_count = 0;
    std::uint64_t total = 0;
    for (const auto& fragment : source) {
        if (fragment.empty()) {
            continue;
        }
        if (
          fragment.size() > maximum_contiguous_allocation_bytes
          || fragment_count == max_buffer_fragments) {
            return failure(errc::resource_exhausted);
        }
        ++fragment_count;
        const auto fragment_size = static_cast<std::uint64_t>(fragment.size());
        if (add_would_overflow(total, fragment_size)) {
            return failure(errc::out_of_range);
        }
        total += fragment_size;
        if (total > max_buffer_bytes.value()) {
            return failure(errc::resource_exhausted);
        }
    }

    fragment_storage fragments;
    fragments.reserve_back(fragment_count);
    for (const auto& fragment : source) {
        if (!fragment.empty()) {
            const byte_count size{static_cast<std::uint64_t>(fragment.size())};
            fragments.push_back(
              owned_fragment{
                .storage = fragment.clone(),
                .retained_bytes = size,
              });
        }
    }
    const byte_count size{total};
    return fragmented_buffer{std::move(fragments), size, size};
}

result<fragmented_buffer>
fragmented_buffer::copy_of(std::span<const char> bytes) {
    if (bytes.empty()) {
        return fragmented_buffer{};
    }
    if (bytes.size() > max_buffer_bytes.value()) {
        return failure(errc::resource_exhausted);
    }
    fragment_storage fragments;
    fragments.reserve_back(
      1U + (bytes.size() - 1U) / maximum_contiguous_allocation_bytes);
    std::size_t offset = 0;
    while (offset < bytes.size()) {
        const auto size = std::min(
          maximum_contiguous_allocation_bytes, bytes.size() - offset);
        fragment_type fragment{size};
        std::memcpy(fragment.get_write(), bytes.data() + offset, size);
        fragments.push_back(
          owned_fragment{
            .storage = std::move(fragment),
            .retained_bytes = byte_count{size},
          });
        offset += size;
    }
    const byte_count size{static_cast<std::uint64_t>(bytes.size())};
    return fragmented_buffer{std::move(fragments), size, size};
}

result<fragment_view> fragmented_buffer::fragment_at(std::size_t index) const {
    if (index >= fragments_.size()) {
        return failure(errc::out_of_range);
    }
    const auto& fragment = fragments_[index];
    return fragment_view{fragment.storage.get(), fragment.storage.size()};
}

result<byte_count>
fragmented_buffer::fragment_retained_bytes(std::size_t index) const {
    if (index >= fragments_.size()) {
        return failure(errc::out_of_range);
    }
    return fragments_[index].retained_bytes;
}

result<buffer_allocation_cost>
fragmented_buffer::allocation_cost(allocation_charge_fn charge) const noexcept {
    return allocation_cost(0, fragments_.size(), charge);
}

result<buffer_allocation_cost> fragmented_buffer::allocation_cost(
  std::size_t first,
  std::size_t count,
  allocation_charge_fn charge) const noexcept {
    if (charge == nullptr) {
        return failure(errc::invalid_argument);
    }
    if (first > fragments_.size() || count > fragments_.size() - first) {
        return failure(errc::out_of_range);
    }
    buffer_allocation_cost cost;
    byte_count total;
    if (first == 0) {
        const auto front = static_cast<std::uint64_t>(
          fragments_.front_free_capacity());
        const auto size = static_cast<std::uint64_t>(fragments_.size());
        const auto back = static_cast<std::uint64_t>(
          fragments_.back_free_capacity());
        if (
          add_would_overflow(front, size)
          || add_would_overflow(front + size, back)) {
            return failure(errc::out_of_range);
        }
        // devector::capacity() excludes relocation reserve, not allocated
        // storage.
        const auto descriptors = descriptor_allocation_bytes(
          front + size + back, sizeof(owned_fragment));
        if (!descriptors) {
            return failure(descriptors.error());
        }
        if (
          auto added = add_allocation_charge(
            cost, cost.descriptors, total, *descriptors, charge);
          !added) {
            return failure(added.error());
        }
    }
    for (std::size_t index = first; index < first + count; ++index) {
        const auto& fragment = fragments_[index];
        if (
          auto added = add_allocation_charge(
            cost, cost.backing, total, fragment.retained_bytes, charge);
          !added) {
            return failure(added.error());
        }
        if (
          auto added = add_allocation_charge(
            cost,
            cost.share_controls,
            total,
            byte_count{sizeof(seastar::free_deleter_impl)},
            charge);
          !added) {
            return failure(added.error());
        }
    }
    cost.fragments = item_count{count};
    return cost;
}

fragmented_buffer::fragment_position
fragmented_buffer::locate(byte_count offset) const noexcept {
    std::size_t index = 0;
    auto skip = offset.value();
    while (index < fragments_.size()
           && skip >= fragments_[index].storage.size()) {
        skip -= fragments_[index].storage.size();
        ++index;
    }
    return {index, static_cast<std::size_t>(skip)};
}

result<buffer_allocation_cost> fragmented_buffer::slice_allocation_cost(
  byte_count offset,
  byte_count length,
  allocation_charge_fn charge) const noexcept {
    if (charge == nullptr) {
        return failure(errc::invalid_argument);
    }
    const auto end = offset.checked_add(length);
    if (!end || *end > size_) {
        return failure(errc::out_of_range);
    }
    const auto at = length.value() == 0 ? fragment_position{} : locate(offset);
    return slice_allocation_cost_from(at.index, at.offset, length, charge);
}

result<buffer_allocation_cost> fragmented_buffer::slice_allocation_cost_from(
  std::size_t first,
  std::size_t offset,
  byte_count length,
  allocation_charge_fn charge) const noexcept {
    buffer_allocation_cost cost;
    if (length.value() == 0) {
        return cost;
    }
    byte_count total;
    std::uint64_t touched = 0;
    auto skip = offset;
    auto remaining = length.value();
    for (auto index = first; index < fragments_.size(); ++index) {
        const auto& fragment = fragments_[index];
        if (remaining == 0) {
            break;
        }
        const auto fragment_size = static_cast<std::uint64_t>(
          fragment.storage.size());
        if (
          auto added = add_allocation_charge(
            cost, cost.backing, total, fragment.retained_bytes, charge);
          !added) {
            return failure(added.error());
        }
        if (
          auto added = add_allocation_charge(
            cost,
            cost.share_controls,
            total,
            byte_count{sizeof(seastar::free_deleter_impl)},
            charge);
          !added) {
            return failure(added.error());
        }
        ++touched;
        remaining -= std::min(fragment_size - skip, remaining);
        skip = 0;
    }
    if (remaining != 0 || add_would_overflow(touched, touched)) {
        return failure(errc::out_of_range);
    }
    const bool whole = first == 0 && offset == 0 && length == size_;
    const auto descriptors = descriptor_allocation_bytes(
      whole ? touched : touched + touched, sizeof(owned_fragment));
    if (!descriptors) {
        return failure(descriptors.error());
    }
    // A whole-buffer share reserves exactly once. Partial slices can grow
    // their devector with old and new descriptor blocks live together.
    for (unsigned allocation = 0; allocation < (whole ? 1U : 2U);
         ++allocation) {
        if (
          auto added = add_allocation_charge(
            cost, cost.descriptors, total, *descriptors, charge);
          !added) {
            return failure(added.error());
        }
    }
    cost.fragments = item_count{touched};
    return cost;
}

result<fragmented_buffer>
fragmented_buffer::share(byte_count offset, byte_count length) {
    const auto end = offset.checked_add(length);
    if (!end || *end > size_) {
        return failure(errc::out_of_range);
    }
    if (length.value() == 0) {
        return fragmented_buffer{};
    }

    const auto at = locate(offset);
    return share_from(at.index, at.offset, length);
}

result<fragmented_buffer> fragmented_buffer::share_from(
  std::size_t first, std::size_t offset, byte_count length) {
    if (first == 0 && offset == 0 && length == size_) return share();
    fragment_storage shared;
    byte_count retained;
    std::uint64_t skip = offset;
    std::uint64_t remaining = length.value();
    for (auto index = first; index < fragments_.size(); ++index) {
        auto& fragment = fragments_[index];
        if (remaining == 0) {
            break;
        }
        const auto fragment_size = static_cast<std::uint64_t>(
          fragment.storage.size());
        const auto available = fragment_size - skip;
        const auto take = std::min(available, remaining);
        if (shared.size() == max_buffer_fragments) {
            return failure(errc::resource_exhausted);
        }
        shared.push_back(
          owned_fragment{
            .storage = fragment.storage.share(
              static_cast<std::size_t>(skip), static_cast<std::size_t>(take)),
            .retained_bytes = fragment.retained_bytes,
          });
        retained = *retained.checked_add(fragment.retained_bytes);
        skip = 0;
        remaining -= take;
    }
    if (remaining != 0) {
        return failure(errc::out_of_range);
    }
    return fragmented_buffer{std::move(shared), length, retained};
}

fragmented_buffer fragmented_buffer::copy() const {
    if (empty()) {
        return fragmented_buffer{};
    }

    const auto minimum_chunk = size_.value() / max_buffer_fragments
                               + static_cast<std::uint64_t>(
                                 size_.value() % max_buffer_fragments != 0);
    fragment_storage copied;
    std::size_t source_index = 0;
    std::size_t source_offset = 0;
    std::uint64_t remaining = size_.value();
    while (remaining != 0) {
        const auto allocation = std::min(
          remaining,
          std::max(deep_copy_allocation_size(remaining), minimum_chunk));
        fragment_type storage{static_cast<std::size_t>(allocation)};
        std::size_t written = 0;
        while (written < allocation) {
            const auto& source = fragments_[source_index].storage;
            const auto available = source.size() - source_offset;
            const auto span = std::min(
              available, static_cast<std::size_t>(allocation) - written);
            std::memcpy(
              storage.get_write() + written,
              source.get() + source_offset,
              span);
            written += span;
            source_offset += span;
            if (source_offset == source.size()) {
                ++source_index;
                source_offset = 0;
            }
        }
        copied.push_back(
          owned_fragment{
            .storage = std::move(storage),
            .retained_bytes = byte_count{allocation},
          });
        remaining -= allocation;
    }
    return fragmented_buffer{std::move(copied), size_, size_};
}

result<void> fragmented_buffer::trim_front(byte_count bytes) {
    if (bytes > size_) {
        return failure(errc::out_of_range);
    }
    if (bytes.value() == 0) {
        return {};
    }

    std::uint64_t remaining = bytes.value();
    std::size_t dropped = 0;
    byte_count released;
    for (auto& fragment : fragments_) {
        if (remaining == 0) {
            break;
        }
        const auto fragment_size = static_cast<std::uint64_t>(
          fragment.storage.size());
        if (remaining >= fragment_size) {
            remaining -= fragment_size;
            released = *released.checked_add(fragment.retained_bytes);
            ++dropped;
            continue;
        }
        fragment.storage.trim_front(static_cast<std::size_t>(remaining));
        remaining = 0;
    }
    while (dropped-- != 0) {
        fragments_.pop_front();
    }
    size_ = *size_.checked_sub(bytes);
    retained_bytes_ = *retained_bytes_.checked_sub(released);
    invalidate_presentation();
    // The untouched suffix is already canonical; rescanning it would make
    // repeated bounded front consumption quadratic.
    return {};
}

bool fragmented_buffer::overwrite(
  byte_count offset, std::span<const char> with) noexcept {
    auto at = offset.value();
    for (auto& fragment : fragments_) {
        const std::uint64_t size = fragment.storage.size();
        if (at < size) {
            if (with.size() > size - at) return false;
            std::ranges::copy(with, fragment.storage.get_write() + at);
            return true;
        }
        at -= size;
    }
    return at == 0 && with.empty();
}

result<void> fragmented_buffer::trim_back(byte_count bytes) {
    if (bytes > size_) {
        return failure(errc::out_of_range);
    }
    if (bytes.value() == 0) {
        return {};
    }

    std::uint64_t remaining = bytes.value();
    std::size_t dropped = 0;
    byte_count released;
    for (auto& fragment : std::views::reverse(fragments_)) {
        if (remaining == 0) {
            break;
        }
        const auto fragment_size = static_cast<std::uint64_t>(
          fragment.storage.size());
        if (remaining >= fragment_size) {
            remaining -= fragment_size;
            released = *released.checked_add(fragment.retained_bytes);
            ++dropped;
            continue;
        }
        fragment.storage.trim(
          static_cast<std::size_t>(fragment_size - remaining));
        remaining = 0;
    }
    while (dropped-- != 0) {
        fragments_.pop_back();
    }
    size_ = *size_.checked_sub(bytes);
    retained_bytes_ = *retained_bytes_.checked_sub(released);
    invalidate_presentation();
    return {};
}

result<scatter_batch> fragmented_buffer::export_scatter(
  std::size_t max_vectors, byte_count max_bytes, scatter_cursor& cursor) {
    if (max_vectors == 0 || max_bytes.value() == 0) {
        return failure(errc::invalid_argument);
    }
    if (
      cursor.owner_ != nullptr
      && (cursor.owner_ != this || cursor.generation_ != generation_)) {
        return failure(errc::invalid_argument);
    }
    if (generation_ == std::numeric_limits<std::uint64_t>::max()) {
        return failure(errc::resource_exhausted);
    }
    if (
      cursor.fragment_ > fragments_.size()
      || (cursor.fragment_ == fragments_.size() && cursor.offset_.value() != 0)) {
        return failure(errc::out_of_range);
    }

    const auto capacity = std::min(max_vectors, max_scatter_vectors);
    scatter_batch batch;
    std::uint64_t offset = cursor.offset().value();
    std::size_t index = cursor.fragment_;
    std::uint64_t budget = max_bytes.value();
    batch.ownership_.reserve(std::min(capacity, fragments_.size() - index));

    while (index < fragments_.size() && batch.ownership_.size() < capacity
           && budget > 0) {
        auto& fragment = fragments_[index];
        const auto fragment_size = static_cast<std::uint64_t>(
          fragment.storage.size());
        if (offset > fragment_size) {
            return failure(errc::out_of_range);
        }
        const auto available = fragment_size - offset;
        if (available == 0) {
            ++index;
            offset = 0;
            continue;
        }
        // A fragment wider than the remaining budget is exported in part; the
        // cursor then resumes inside it on the next batch.
        const auto span = std::min(available, budget);
        batch.ownership_.push_back(fragment.storage.share(
          static_cast<std::size_t>(offset), static_cast<std::size_t>(span)));
        // `span` is at most the remaining budget, so the accumulated count can
        // never exceed the caller's uint64_t byte cap.
        batch.bytes_ = byte_count{batch.bytes_.value() + span};
        budget -= span;
        offset += span;
        if (offset == fragment_size) {
            ++index;
            offset = 0;
        }
    }

    cursor.owner_ = this;
    cursor.generation_ = generation_;
    cursor.fragment_ = index;
    cursor.offset_ = byte_count{offset};
    batch.complete_ = index == fragments_.size();
    return batch;
}

result<fragmented_buffer::fragment_type>
fragmented_buffer::linearize(byte_count max_bytes) const {
    if (
      size_ > max_bytes
      || size_.value() > maximum_contiguous_allocation_bytes) {
        return failure(errc::resource_exhausted);
    }
    fragment_type linear{static_cast<std::size_t>(size_.value())};
    std::size_t written = 0;
    for (const auto& fragment : fragments_) {
        std::memcpy(
          linear.get_write() + written,
          fragment.storage.get(),
          fragment.storage.size());
        written += fragment.storage.size();
    }
    return linear;
}

result<byte_count>
fragmented_buffer::copy_to(std::span<char> destination) const {
    if (destination.size() < size_.value()) {
        return failure(errc::out_of_range);
    }
    std::size_t written = 0;
    for (const auto& fragment : fragments_) {
        std::memcpy(
          destination.data() + written,
          fragment.storage.get(),
          fragment.storage.size());
        written += fragment.storage.size();
    }
    return byte_count{static_cast<std::uint64_t>(written)};
}

std::size_t
fragmented_buffer::copy_prefix_to(std::span<char> destination) const noexcept {
    std::size_t written = 0;
    for (const auto& fragment : fragments_) {
        const auto count = std::min(
          fragment.storage.size(), destination.size() - written);
        std::memcpy(
          destination.data() + written, fragment.storage.get(), count);
        written += count;
        if (written == destination.size()) break;
    }
    return written;
}

result<seastar::net::packet> fragmented_buffer::copy_to_packet() const {
    // The transfer type records its total in an unsigned int: refuse rather
    // than silently truncate.
    if (size_.value() > std::numeric_limits<unsigned>::max()) {
        return failure(errc::out_of_range);
    }
    if (empty()) {
        return seastar::net::packet{};
    }
    // Coalesce hostile tiny-fragment layouts using the bounded deep-copy
    // policy.
    auto copied = copy();
    seastar::net::packet packet{copied.fragments_.size()};
    for (auto& fragment : copied.fragments_) {
        packet = seastar::net::packet(
          std::move(packet), std::move(fragment.storage));
    }
    return packet;
}

bool fragmented_buffer::content_equals(std::string_view bytes) const noexcept {
    if (bytes.size() != size_.value()) {
        return false;
    }
    std::size_t offset = 0;
    for (const auto& fragment : fragments_) {
        if (
          std::memcmp(
            bytes.data() + offset,
            fragment.storage.get(),
            fragment.storage.size())
          != 0) {
            return false;
        }
        offset += fragment.storage.size();
    }
    return true;
}

bool fragmented_buffer::content_equals(
  const fragmented_buffer& other) const noexcept {
    if (size_ != other.size_) {
        return false;
    }

    std::size_t left_index = 0;
    std::size_t right_index = 0;
    std::size_t left_offset = 0;
    std::size_t right_offset = 0;
    while (left_index < fragments_.size()
           && right_index < other.fragments_.size()) {
        const auto& left = fragments_[left_index];
        const auto& right = other.fragments_[right_index];
        const auto span = std::min(
          left.storage.size() - left_offset,
          right.storage.size() - right_offset);
        if (span == 0) {
            if (left.storage.size() == left_offset) {
                ++left_index;
                left_offset = 0;
            }
            if (right.storage.size() == right_offset) {
                ++right_index;
                right_offset = 0;
            }
            continue;
        }
        if (
          std::memcmp(
            left.storage.get() + left_offset,
            right.storage.get() + right_offset,
            span)
          != 0) {
            return false;
        }
        left_offset += span;
        right_offset += span;
    }
    return true;
}

} // namespace kwaque::bytes
