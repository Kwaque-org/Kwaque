#pragma once

#include "src/base/result.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"

#include <seastar/core/temporary_buffer.hh>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

namespace kwaque::bytes {

// A buffer remains representable using only bounded contiguous fragments.
inline constexpr byte_count max_builder_total_bytes{max_buffer_bytes};

struct fragmented_buffer_builder_config final {
    // Later allocations grow geometrically from here, so tiny appends cannot
    // produce a fragment each.
    byte_count initial_fragment_bytes{byte_count{512}};
    // Absolute ceiling on any single allocation; long appends continue in
    // further fragments.
    byte_count max_fragment_bytes{byte_count{128_KiB}};
    byte_count max_total_bytes{byte_count{64_MiB}};
    // Bounds backing allocations retained by tails and zero-copy published
    // fragments independently of their logical presented bytes.
    byte_count max_retained_bytes{byte_count{128_MiB}};
    std::size_t max_fragments{max_buffer_fragments};

    [[nodiscard]] result<void> validate() const noexcept;

    bool operator==(const fragmented_buffer_builder_config&) const = default;
};

// The only surface that mutates buffer content; finish() publishes it once,
// after which the bytes are immutable.
class fragmented_buffer_builder final {
public:
    using fragment_type = seastar::temporary_buffer<char>;

    // A donated fragment at or below this size is copied into spare tail
    // capacity instead of becoming its own link.
    static constexpr byte_count pack_copy_threshold{4_KiB};

    fragmented_buffer_builder();
    explicit fragmented_buffer_builder(fragmented_buffer_builder_config config);
    // Moves reset the source, which becomes finished.
    fragmented_buffer_builder(fragmented_buffer_builder&& other) noexcept;
    fragmented_buffer_builder&
    operator=(fragmented_buffer_builder&& other) noexcept;
    fragmented_buffer_builder(const fragmented_buffer_builder&) = delete;
    fragmented_buffer_builder&
    operator=(const fragmented_buffer_builder&) = delete;
    ~fragmented_buffer_builder() = default;

    [[nodiscard]] const fragmented_buffer_builder_config&
    config() const noexcept {
        return config_;
    }
    [[nodiscard]] byte_count size() const noexcept { return size_; }
    [[nodiscard]] byte_count retained_bytes() const noexcept {
        return retained_bytes_;
    }
    [[nodiscard]] bool empty() const noexcept { return size_.value() == 0; }
    [[nodiscard]] std::size_t fragment_count() const noexcept {
        return fragments_.size();
    }
    [[nodiscard]] bool finished() const noexcept { return finished_; }
    [[nodiscard]] byte_count tail_capacity() const noexcept;

    // Copies bytes in, filling spare tail capacity first, then further
    // fragments. A character array is refused because its span would include
    // the terminator.
    [[nodiscard]] result<void> append(std::span<const char> bytes);
    template<std::size_t N>
    result<void> append(const char (&literal)[N]) = delete;

    // Copies external storage into frozen builder ownership. Rejects a fragment
    // above max_fragment_bytes before changing the builder.
    [[nodiscard]] result<void>
    append_fragment_copy(const fragment_type& fragment);
    // Copy at most pack_copy_threshold bytes into existing tail room, then
    // splice the remaining owners. Failure leaves both unchanged; success
    // empties the source.
    [[nodiscard]] result<void> append_buffer(fragmented_buffer&& other);

    // Transfer exactly count complete leading fragment owners without copying.
    // Success removes that prefix from source; failure leaves both unchanged.
    [[nodiscard]] result<void>
    append_fragments(fragmented_buffer& source, item_count count);

    // Guarantees at least `bytes` of contiguous tail capacity, bounded by
    // max_fragment_bytes.
    [[nodiscard]] result<void> reserve(byte_count bytes);

    // Reserve descriptor storage before bounded splices; adds no bytes or
    // fragments.
    [[nodiscard]] result<void> reserve_fragments(item_count count);

    // Zero-copy, of bytes already appended: they never change, and the share
    // outlives the builder.
    [[nodiscard]] result<fragmented_buffer>
    share(byte_count offset, byte_count length);

    // Publishes the accumulated bytes without allocating. One-way: every later
    // append, reserve, or finish reports closed.
    [[nodiscard]] result<fragmented_buffer> finish();

private:
    struct rollback_point final {
        std::size_t fragments;
        std::uint64_t tail_used;
        std::uint64_t last_allocation;
        byte_count retained_bytes;
    };

    [[nodiscard]] result<void> ensure_appendable(byte_count incoming) noexcept;
    [[nodiscard]] result<void> grow_tail(std::uint64_t requested);
    void grow_tail_unchecked(std::uint64_t requested);
    // Insert before sealing the old tail, so allocation failure changes no
    // existing presentation.
    void push_fragment(
      fragmented_buffer::owned_fragment fragment, std::uint64_t used);
    // Trims the tail allocation to the bytes actually written so donated
    // fragments can follow it without exposing unwritten capacity.
    void seal_tail() noexcept;
    [[nodiscard]] rollback_point mark() const noexcept;
    // Restores the fragment list to a mark so a failed append leaves exactly
    // the content that preceded it.
    void rewind(const rollback_point& mark) noexcept;
    [[nodiscard]] std::uint64_t
    next_allocation(std::uint64_t requested) const noexcept;
    fragmented_buffer_builder_config config_;
    fragmented_buffer::fragment_storage fragments_;
    byte_count size_;
    byte_count retained_bytes_;
    std::uint64_t tail_used_{0};
    std::uint64_t last_allocation_{0};
    bool finished_{false};
};

} // namespace kwaque::bytes
