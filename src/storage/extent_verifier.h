#pragma once

#include "src/codec/xxh3.h"
#include "src/storage/footer_format.h"

#include <memory>

namespace kwaque::storage {
enum class extent_layout_kind { initial_append, rewrite };
// A deferred digest leaves hashing to a separate extent_digest_walk, so it
// can trail the CRC walk (and overlap I/O) while finish still requires both
// to cover the same complete byte stream.
enum class extent_integrity {
    crc32c,
    crc32c_and_digest,
    crc32c_and_deferred_digest
};

class extent_verifier;
struct resumed_extent;

// Where a CRC-only walk stands, enough to resume it without reading again.
struct extent_position final {
    storage::coverage expected;
    extent_layout_kind kind{extent_layout_kind::initial_append};
    model::range_logical_end logical;
    model::segment_relative_end physical;
    runtime::file_position position;
    std::optional<storage::coverage> last;
    boundary_times times;
    std::uint32_t count{0};
    std::uint32_t crc{0};
};

// The digest half of a deferred-digest walk: fed the same bytes in file order
// after the verifier accepted them; finish compares CRCs, so the digest covers
// exactly those bytes. One operation at a time; any failure closes it.
class extent_digest_walk final {
public:
    extent_digest_walk(extent_digest_walk&&) noexcept;
    extent_digest_walk& operator=(extent_digest_walk&&) = delete;
    extent_digest_walk(const extent_digest_walk&) = delete;
    extent_digest_walk& operator=(const extent_digest_walk&) = delete;
    ~extent_digest_walk();

    [[nodiscard]] seastar::future<codec::result<void>> add(
      const bytes::fragmented_buffer& stored,
      codec::cooperative_work& work,
      codec::field_context context = {});
    [[nodiscard]] runtime::file_position end() const noexcept { return end_; }
    [[nodiscard]] bool closed() const noexcept { return closed_; }
    void close() noexcept;

private:
    friend class extent_verifier;
    extent_digest_walk(
      runtime::file_position begin, codec::limits policy) noexcept;
    std::unique_ptr<codec::xxh3_128_hasher> hasher_;
    codec::limits policy_;
    runtime::file_position begin_, end_;
    std::uint32_t crc_{0};
    bool active_{false}, closed_{false};
};

// Bounded in-memory evidence over one extent: each object supplied once, in
// file order. Only family-4 data blocks count as records. Rewrite mode does
// not establish removal authority.
class extent_verifier final {
public:
    [[nodiscard]] static codec::result<extent_verifier> make(
      segment_history_context history,
      storage::coverage expected,
      const codec::limits& policy,
      extent_layout_kind kind = extent_layout_kind::initial_append,
      codec::field_context context = {},
      extent_integrity integrity = extent_integrity::crc32c);
    // Initial-append only: continues after a footer whose exact bytes an
    // independent record pinned, without reading the prefix again. CRC evidence
    // only: a prefix cannot seed an exact-byte digest.
    [[nodiscard]] static seastar::future<codec::result<resumed_extent>> resume(
      footer_expectation pinned,
      codec::immutable_object_digest digest,
      storage::coverage expected,
      bytes::fragmented_buffer&& source,
      codec::decode_budget memory,
      codec::cooperative_work& work,
      codec::field_context context = {});
    // A CRC-only walk continued where position() left it, under `policy`.
    [[nodiscard]] static codec::result<extent_verifier> resume(
      segment_history_context history,
      const extent_position& where,
      const codec::limits& policy,
      codec::field_context context = {});
    extent_verifier(const extent_verifier&) = delete;
    extent_verifier& operator=(const extent_verifier&) = delete;
    extent_verifier(extent_verifier&&) noexcept;
    extent_verifier& operator=(extent_verifier&&) = delete;

    // Between completed initial-append groups only; origins stay fixed. A
    // failure closes the walk without resetting its integrity.
    [[nodiscard]] codec::result<void> extend_expected(
      storage::coverage, codec::cooperative_work&, codec::field_context = {});

    // Consumes source before the first await. Keep this verifier alive and
    // unmoved, one call at a time; every failure after entry closes it, and no
    // partial prefix is usable. Digest mode needs the caller's reservation for
    // the native hash state; digest updates cannot roll back. The block is
    // checked as decode_segment_block() checks it, its records not decoded: one
    // from another broker needs what that contract says first.
    [[nodiscard]] seastar::future<codec::result<void>> add_block(
      bytes::fragmented_buffer&& source,
      model::batch_decode_expectation expected,
      codec::decode_budget memory,
      codec::cooperative_work& work,
      codec::field_context context = {});

    // Borrows the codec-minted owner through completion; equal policy and
    // placement reuse its validation.
    [[nodiscard]] seastar::future<codec::result<void>> add_block(
      const segment_block& source,
      model::batch_decode_expectation expected,
      codec::decode_budget memory,
      codec::cooperative_work& work,
      codec::field_context context = {});
    seastar::future<codec::result<void>> add_block(
      const segment_block&&,
      model::batch_decode_expectation,
      codec::decode_budget,
      codec::cooperative_work&,
      codec::field_context = {}) = delete;

    // Verifies an earlier footer as a complete envelope; references to other
    // than the current prefix are not followed and never enlarge coverage.
    [[nodiscard]] seastar::future<codec::result<void>> add_footer(
      bytes::fragmented_buffer&& source,
      codec::decode_budget memory,
      codec::cooperative_work& work,
      std::optional<verified_extent> referenced = std::nullopt,
      codec::field_context context = {});

    // A codec-owned footer, under the same reservation and lifetime rules.
    [[nodiscard]] seastar::future<codec::result<void>> add_footer(
      const encoded_durable_footer& source,
      codec::decode_budget memory,
      codec::cooperative_work& work,
      std::optional<verified_extent> referenced = std::nullopt,
      codec::field_context context = {});

    // Initial-append prefix evidence permits writing a group footer and then
    // continuing the same walk. Rewrite coverage is published only by finish,
    // because trailing removed spans cannot be inferred from a prefix.
    [[nodiscard]] codec::result<verified_extent> checkpoint(
      codec::cooperative_work& work, codec::field_context context = {});
    // Requires exactly the supplied coverage; success and failure both close
    // it. Empty rewritten coverage cannot make an empty durable footer.
    [[nodiscard]] codec::result<verified_extent>
    finish(codec::cooperative_work& work, codec::field_context context = {});
    // Initial-append only: finishes at the prefix accepted so far, for a walk
    // that knows only its end byte. Success and failure both close the
    // verifier.
    [[nodiscard]] codec::result<verified_extent> finish_prefix(
      codec::cooperative_work& work, codec::field_context context = {});
    // Deferred-digest walks only: once, before any bytes are supplied, start
    // the separate digest owner for this extent.
    [[nodiscard]] codec::result<extent_digest_walk>
    deferred_digest(codec::field_context context = {});
    // Deferred-digest walks: finish, after `digest` hashed exactly the bytes
    // this walk accepted (same end and CRC). Both close on every outcome.
    [[nodiscard]] codec::result<verified_extent> finish(
      codec::cooperative_work& work,
      extent_digest_walk&& digest,
      codec::field_context context = {});
    void close() noexcept;
    [[nodiscard]] bool closed() const noexcept {
        return state_ == state::closed;
    }
    // Where this walk stands: before the object an operation in progress
    // adds, else after the last one added. A CRC-only walk only, since a
    // digest's state cannot be resumed; never once closed.
    [[nodiscard]] codec::result<extent_position> position() const noexcept;

private:
    enum class state { open, active, closed };
    extent_verifier(
      segment_history_context history,
      storage::coverage expected,
      codec::limits policy,
      extent_layout_kind kind,
      extent_integrity integrity) noexcept;
    [[nodiscard]] boundary_fields prefix() const noexcept;
    [[nodiscard]] codec::result<void>
    ready(codec::cooperative_work& work, codec::field_context context);
    [[nodiscard]] seastar::future<codec::result<void>> add(
      bytes::fragmented_buffer&& source,
      codec::format_family family,
      model::batch_decode_expectation expected,
      codec::decode_budget memory,
      codec::cooperative_work& work,
      std::optional<verified_extent> referenced,
      codec::field_context context,
      const segment_block* typed = nullptr,
      const encoded_durable_footer* typed_footer = nullptr);
    segment_history_context history_;
    storage::coverage expected_;
    codec::limits policy_;
    extent_layout_kind kind_;
    extent_integrity integrity_;
    std::unique_ptr<codec::xxh3_128_hasher> hasher_;
    model::range_logical_end logical_;
    model::segment_relative_end physical_;
    runtime::file_position position_;
    std::optional<storage::coverage> last_;
    boundary_times times_;
    std::uint32_t count_{0};
    std::uint32_t crc_{0};
    state state_{state::open};
    bool digest_started_{false};
};

// A walk resumed after its pinned footer, and that footer.
struct resumed_extent final {
    extent_verifier verifier;
    durable_footer footer;
};
} // namespace kwaque::storage
