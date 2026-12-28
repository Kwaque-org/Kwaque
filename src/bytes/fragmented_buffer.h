#ifndef KWAQUE_SRC_BYTES_FRAGMENTED_BUFFER_H_
#define KWAQUE_SRC_BYTES_FRAGMENTED_BUFFER_H_

#include "src/base/allocation.h"
#include "src/base/result.h"
#include "src/base/units.h"

#include <seastar/core/temporary_buffer.hh>
#include <seastar/net/packet.hh>

#include <boost/container/devector.hpp>

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

namespace kwaque::runtime::detail {
class fragmented_buffer_io_access;
}

namespace kwaque::bytes {

class fragmented_buffer_parser;

// Structural ceilings for a published buffer. They bound the work any single
// buffer can impose on iteration, export, and parsing.
inline constexpr std::size_t max_buffer_fragments = 1024;
inline constexpr byte_count max_buffer_bytes{
  max_buffer_fragments * maximum_contiguous_allocation_bytes};
// Matches the supported Linux vectored-I/O limit.
inline constexpr std::size_t max_scatter_vectors = 1024;

// A stable, nonallocating, nondecreasing upper-bound function verified for the
// caller's allocator profile.
using allocation_charge_fn = byte_count (*)(byte_count) noexcept;

struct buffer_allocation_cost final {
    byte_count backing;
    byte_count descriptors;
    byte_count share_controls;
    byte_count largest_allocation;
    item_count fragments;

    bool operator==(const buffer_allocation_cost&) const = default;
};

// Cost queries cover recorded backing, descriptor capacity and possible raw
// deleter promotion; what an opaque native deleter retains is the producer's to
// account.

// A borrowed read-only window onto one fragment's bytes. Valid only while the
// buffer that produced it is alive and untrimmed.
class fragment_view final {
public:
    fragment_view() noexcept = default;
    fragment_view(const char* data, std::size_t size) noexcept
      : data_(data)
      , size_(size) {}

    [[nodiscard]] const char* data() const noexcept { return data_; }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
    [[nodiscard]] std::string_view bytes() const noexcept {
        return std::string_view{data_, size_};
    }

    bool operator==(const fragment_view&) const = default;

private:
    const char* data_{nullptr};
    std::size_t size_{0};
};

// Where a bounded scatter export stopped, so the next batch resumes exactly
// there. Moving from, replacing, or trimming the originating buffer invalidates
// the cursor.
class fragmented_buffer;

class scatter_cursor final {
public:
    scatter_cursor() noexcept = default;

    [[nodiscard]] std::size_t fragment() const noexcept { return fragment_; }
    [[nodiscard]] byte_count offset() const noexcept { return offset_; }

    bool operator==(const scatter_cursor&) const = default;

private:
    friend class fragmented_buffer;

    const fragmented_buffer* owner_{nullptr};
    std::uint64_t generation_{0};
    std::size_t fragment_{0};
    byte_count offset_{};
};

struct scatter_segment final {
    const char* data{nullptr};
    std::size_t size{0};

    bool operator==(const scatter_segment&) const = default;
};

class scatter_batch final {
public:
    class const_iterator final {
    public:
        using difference_type = std::ptrdiff_t;
        using value_type = scatter_segment;
        using reference = scatter_segment;
        using pointer = void;
        using iterator_category = std::input_iterator_tag;

        const_iterator() noexcept = default;

        [[nodiscard]] reference operator*() const noexcept {
            const auto& fragment = owner_->ownership_[index_];
            return scatter_segment{
              .data = fragment.get(), .size = fragment.size()};
        }
        const_iterator& operator++() noexcept {
            ++index_;
            return *this;
        }
        const_iterator operator++(int) noexcept {
            auto previous = *this;
            ++index_;
            return previous;
        }

        bool operator==(const const_iterator&) const = default;

    private:
        friend class scatter_batch;

        const_iterator(const scatter_batch* owner, std::size_t index) noexcept
          : owner_(owner)
          , index_(index) {}

        const scatter_batch* owner_{nullptr};
        std::size_t index_{0};
    };

    [[nodiscard]] scatter_segment operator[](std::size_t index) const noexcept {
        const auto& fragment = ownership_[index];
        return scatter_segment{.data = fragment.get(), .size = fragment.size()};
    }
    [[nodiscard]] const_iterator begin() const noexcept {
        return const_iterator{this, 0};
    }
    [[nodiscard]] const_iterator end() const noexcept {
        return const_iterator{this, ownership_.size()};
    }
    [[nodiscard]] std::size_t vector_count() const noexcept {
        return ownership_.size();
    }
    [[nodiscard]] byte_count bytes() const noexcept { return bytes_; }
    [[nodiscard]] bool complete() const noexcept { return complete_; }

private:
    friend class fragmented_buffer;

    std::vector<seastar::temporary_buffer<char>> ownership_;
    byte_count bytes_{};
    bool complete_{false};
};

// A move-only sequence of owning fragments whose bytes are immutable once
// published; a share or slice stays valid after the buffer it came from is
// destroyed. Never moved to another shard: an explicit deep copy carries its
// bytes there.
class fragmented_buffer final {
private:
    struct owned_fragment final {
        seastar::temporary_buffer<char> storage;
        byte_count retained_bytes;
    };
    using fragment_storage = boost::container::
      devector<owned_fragment, std::allocator<owned_fragment>>;
    // Default 1.6x growth with relocation below 90% occupancy keeps capacity
    // below twice the fragment ceiling. Exact reservations use fresh storage.
    static_assert(
      sizeof(owned_fragment) * 2U * max_buffer_fragments
      <= maximum_contiguous_allocation_bytes);

public:
    using fragment_type = seastar::temporary_buffer<char>;

    class const_iterator final {
    public:
        using difference_type = std::ptrdiff_t;
        using value_type = fragment_view;
        using reference = fragment_view;
        using pointer = void;
        using iterator_category = std::input_iterator_tag;

        const_iterator() noexcept = default;

        [[nodiscard]] reference operator*() const noexcept {
            return fragment_view{
              position_->storage.get(), position_->storage.size()};
        }
        const_iterator& operator++() noexcept {
            ++position_;
            return *this;
        }
        const_iterator operator++(int) noexcept {
            auto previous = *this;
            ++position_;
            return previous;
        }

        bool operator==(const const_iterator&) const = default;

    private:
        friend class fragmented_buffer;

        explicit const_iterator(
          fragment_storage::const_iterator position) noexcept
          : position_(position) {}

        fragment_storage::const_iterator position_{};
    };

    fragmented_buffer() noexcept = default;
    // Moves reset the source: a memberwise move would copy the total, so the
    // source would claim bytes it no longer holds.
    fragmented_buffer(fragmented_buffer&& other) noexcept;
    fragmented_buffer& operator=(fragmented_buffer&& other) noexcept;
    fragmented_buffer(const fragmented_buffer&) = delete;
    fragmented_buffer& operator=(const fragmented_buffer&) = delete;
    ~fragmented_buffer() = default;

    // External temporary buffers may have writable aliases, so they are copied
    // into frozen backing.
    [[nodiscard]] static result<fragmented_buffer>
    copy_from_fragment(const fragment_type& fragment);
    [[nodiscard]] static result<fragmented_buffer>
    copy_from_fragments(std::span<const fragment_type> fragments);
    // A character array is refused for the same reason as on the builder: its
    // span would include the terminator.
    [[nodiscard]] static result<fragmented_buffer>
    copy_of(std::span<const char> bytes);
    template<std::size_t N>
    static result<fragmented_buffer> copy_of(const char (&literal)[N]) = delete;

    [[nodiscard]] byte_count size() const noexcept { return size_; }
    [[nodiscard]] byte_count retained_bytes() const noexcept {
        return retained_bytes_;
    }
    [[nodiscard]] bool empty() const noexcept { return size_.value() == 0; }
    [[nodiscard]] std::size_t fragment_count() const noexcept {
        return fragments_.size();
    }
    [[nodiscard]] static constexpr std::size_t
    fragment_descriptor_size() noexcept {
        return sizeof(owned_fragment);
    }

    // Conservative charges under a nonnull verified profile function, without
    // allocating, sharing or changing the buffer. Aliases are not deduplicated.
    [[nodiscard]] result<buffer_allocation_cost>
    allocation_cost(allocation_charge_fn charge) const noexcept;

    // The range beginning at zero includes the descriptor allocation; sum
    // disjoint consecutive ranges to obtain the whole-buffer charge.
    [[nodiscard]] result<buffer_allocation_cost> allocation_cost(
      std::size_t first,
      std::size_t count,
      allocation_charge_fn charge) const noexcept;

    // Charges touched backing and potential share controls, excluding the
    // parent's descriptors. A zero-length slice has zero cost.
    [[nodiscard]] result<buffer_allocation_cost> slice_allocation_cost(
      byte_count offset,
      byte_count length,
      allocation_charge_fn charge) const noexcept;

    [[nodiscard]] result<fragment_view> fragment_at(std::size_t index) const;
    // The bytes of the allocation a fragment keeps alive: its own presented
    // bytes, or more when it presents part of a larger one.
    [[nodiscard]] result<byte_count>
    fragment_retained_bytes(std::size_t index) const;
    [[nodiscard]] const_iterator begin() const noexcept {
        return const_iterator{fragments_.cbegin()};
    }
    [[nodiscard]] const_iterator end() const noexcept {
        return const_iterator{fragments_.cend()};
    }

    // Zero-copy. Not const: taking a share converts fragment ownership to a
    // counted form.
    [[nodiscard]] fragmented_buffer share() {
        fragmented_buffer shared;
        shared.fragments_.reserve_back(fragments_.size());
        for (auto& fragment : fragments_) {
            shared.fragments_.emplace_back(
              fragment.storage.share(), fragment.retained_bytes);
        }
        shared.size_ = size_;
        shared.retained_bytes_ = retained_bytes_;
        return shared;
    }
    [[nodiscard]] result<fragmented_buffer>
    share(byte_count offset, byte_count length);

    // Deep copy of the presented bytes, coalesced into fresh allocator-sized
    // chunks.
    [[nodiscard]] fragmented_buffer copy() const;

    // Writes `with` over the bytes from `offset` on, which lie in one fragment;
    // false, with nothing written, if they do not. For what is known only once
    // the rest is made: its owner's alone, before any share or export of it.
    [[nodiscard]] bool
    overwrite(byte_count offset, std::span<const char> with) noexcept;

    // Fragments emptied by the adjustment are dropped.
    [[nodiscard]] result<void> trim_front(byte_count bytes);
    [[nodiscard]] result<void> trim_back(byte_count bytes);

    // At most max_vectors entries, never more than max_scatter_vectors, and
    // never more than max_bytes bytes, resuming from and advancing `cursor`.
    // The batch owns shared claims on every exported span, so it outlives
    // trims, moves and destruction of this buffer. Rejection leaves the cursor
    // unchanged.
    [[nodiscard]] result<scatter_batch> export_scatter(
      std::size_t max_vectors, byte_count max_bytes, scatter_cursor& cursor);

    // Contiguous conversion is always explicit and always bounded. Rejection
    // happens before any allocation.
    [[nodiscard]] result<fragment_type> linearize(byte_count max_bytes) const;
    [[nodiscard]] result<byte_count> copy_to(std::span<char> destination) const;
    // As much of the front as `destination` takes.
    std::size_t copy_prefix_to(std::span<char> destination) const noexcept;

    // Produces an independent native packet; the source and all published
    // shares remain immutable.
    [[nodiscard]] result<seastar::net::packet> copy_to_packet() const;

    [[nodiscard]] bool content_equals(std::string_view bytes) const noexcept;
    [[nodiscard]] bool
    content_equals(const fragmented_buffer& other) const noexcept;

private:
    friend class fragmented_buffer_builder;
    friend class fragmented_buffer_parser;
    friend class fragmented_buffer_test_access;
    friend class runtime::detail::fragmented_buffer_io_access;

    fragmented_buffer(
      fragment_storage fragments,
      byte_count size,
      byte_count retained_bytes) noexcept;

    [[nodiscard]] static result<byte_count>
    total_size(const fragment_storage& fragments) noexcept;
    struct fragment_position {
        std::size_t index;
        std::size_t offset;
    };
    [[nodiscard]] fragment_position locate(byte_count offset) const noexcept;
    // Caller has checked the logical extent and supplies a normalized position.
    [[nodiscard]] result<fragmented_buffer>
    share_from(std::size_t first, std::size_t offset, byte_count length);
    [[nodiscard]] result<buffer_allocation_cost> slice_allocation_cost_from(
      std::size_t first,
      std::size_t offset,
      byte_count length,
      allocation_charge_fn charge) const noexcept;
    void drop_empty_fragments();
    void invalidate_presentation() noexcept {
        // Never reuse a presentation number. At exhaustion the buffer remains
        // usable, but scatter export rejects both existing and fresh cursors.
        if (generation_ != std::numeric_limits<std::uint64_t>::max()) {
            ++generation_;
        }
    }

    fragment_storage fragments_;
    byte_count size_;
    byte_count retained_bytes_;
    std::uint64_t generation_{0};
};

} // namespace kwaque::bytes

#endif // KWAQUE_SRC_BYTES_FRAGMENTED_BUFFER_H_
