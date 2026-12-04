#pragma once

#include "src/storage/encoded_batch.h"
#include "src/storage/format_context.h"
#include "src/storage/format_size.h"

#include <seastar/util/noncopyable_function.hh>

namespace kwaque::storage {
namespace detail {
class wal_codec;
}

inline constexpr byte_count wal_prepare_fixed_bytes{168};

enum class wal_field : std::uint16_t {
    fixed_body = 192,
    incarnation,
    wal_position,
    cluster,
    topic,
    range,
    segment,
    generation,
    routing_epoch,
    physical_begin,
    segment_position,
    alignment,
    replay_profile,
    write_flags,
    assigned_bytes,
    padding,
    assigned_batch,
    append_time,
    max_record_time,
    target_certified_end,
    wal_certified_end,
};

// What the writer stamps on a PREPARE, beside what its child and context
// determine.
struct wal_prepare_stamps final {
    // The PREPARE is the last of its write: it alone pads, to the next
    // boundary. Every write ends with one that sets it.
    bool ends_write{false};
    // Broker time at assignment, at least 1 ns; the block made from this
    // PREPARE carries it.
    runtime::wall_time append_time;
    // The target segment's certified end when the group formed, between its
    // data start and the target position on its alignment; the block made
    // from this PREPARE carries it.
    runtime::file_position target_certified_end;
    // This WAL file's certified end when the PREPARE was encoded, between its
    // data start and the PREPARE's position on its alignment.
    runtime::file_position wal_certified_end;
    bool operator==(const wal_prepare_stamps&) const noexcept = default;
};

// Independently pinned file lifetimes and positions. WAL alignment governs its
// own envelope; target alignment/profile/data_start come from the segment
// header. The target layout may differ from the child's original append
// binding. routing_epoch must agree with the original child binding, not a new
// route.
struct wal_prepare_expectation final {
    wal_write_context wal;
    // The end of the WAL file's header, on its alignment.
    runtime::file_position wal_data_start;
    segment_write_context target;
    runtime::file_position target_data_start;
    model::range_routing_epoch routing_epoch;
    model::batch_decode_expectation batch;
    replay_profile profile{replay_profile::v1};
    storage_profile target_profile{storage_profile::v1};
};

// Independent target and child policy, before assigning any WAL position.
struct wal_child_expectation final {
    segment_write_context target;
    runtime::file_position target_data_start;
    model::range_routing_epoch routing_epoch;
    model::batch_decode_expectation batch;
    replay_profile profile{replay_profile::v1};
    storage_profile target_profile{storage_profile::v1};
};

// Shared scalar checks used by preparation and the consuming codec. Exact-byte
// validation under the supplied batch policy remains separately required.
[[nodiscard]] codec::result<void> validate_wal_child_context(
  assigned_batch_info,
  const wal_child_expectation&,
  codec::field_context context = {});

// Borrowed scalar/layout preflight, used before reserving a complete group.
// It does not encode or attest to semantic validation under a narrower policy;
// validate the exact child separately with encoded_assigned_batch::validate.
// The consuming encoder repeats these same context/layout leaves. Placement
// says whether the PREPARE ends its write.
[[nodiscard]] codec::result<aligned_envelope_layout> preflight_wal_prepare(
  const encoded_assigned_batch&,
  const wal_prepare_expectation&,
  envelope_placement,
  const codec::limits&,
  codec::envelope_extent_limits owner_limits,
  codec::field_context context = {});

// One fully validated PREPARE payload. The exact family-2 child, including its
// codec and optional extensions, remains owned; outer envelope extensions are
// validated but not retained by this value. wal_extent describes the complete
// input envelope. No replay, persistence, completed-result or ACK is implied.
// Moves/extraction empty the child's bytes; scalar context remains readable.
class wal_prepare final {
public:
    wal_prepare(const wal_prepare&) = delete;
    wal_prepare& operator=(const wal_prepare&) = delete;
    wal_prepare(wal_prepare&&) noexcept = default;
    wal_prepare& operator=(wal_prepare&&) noexcept = default;
    [[nodiscard]] wal_write_context wal() const noexcept { return wal_; }
    [[nodiscard]] segment_write_context target() const noexcept {
        return target_;
    }
    [[nodiscard]] model::range_routing_epoch routing_epoch() const noexcept {
        return routing_;
    }
    [[nodiscard]] replay_profile profile() const noexcept { return profile_; }
    [[nodiscard]] storage_profile target_profile() const noexcept {
        return target_profile_;
    }
    [[nodiscard]] model::file_byte_span wal_extent() const noexcept {
        return extent_;
    }
    [[nodiscard]] wal_prepare_stamps stamps() const noexcept { return stamps_; }
    [[nodiscard]] const encoded_assigned_batch& batch() const& noexcept {
        return batch_;
    }
    const encoded_assigned_batch& batch() const&& = delete;
    [[nodiscard]] encoded_assigned_batch release_batch() && noexcept {
        return std::move(batch_);
    }
    // A copy whose child's bytes are its own, in fragments of at most
    // `fragment` bytes (encoded_assigned_batch::copy()): what decoding this
    // PREPARE established holds of the copy unchanged. Throws bad_alloc.
    [[nodiscard]] codec::result<wal_prepare> copy(byte_count fragment) const;

private:
    friend class detail::wal_codec;
    wal_prepare(const wal_prepare& facts, encoded_assigned_batch batch) noexcept
      : wal_(facts.wal_)
      , target_(facts.target_)
      , routing_(facts.routing_)
      , profile_(facts.profile_)
      , target_profile_(facts.target_profile_)
      , extent_(facts.extent_)
      , stamps_(facts.stamps_)
      , batch_(std::move(batch)) {}
    wal_prepare(
      const wal_prepare_expectation& expected,
      model::file_byte_span extent,
      wal_prepare_stamps stamps,
      encoded_assigned_batch batch) noexcept
      : wal_(expected.wal)
      , target_(expected.target)
      , routing_(expected.routing_epoch)
      , profile_(expected.profile)
      , target_profile_(expected.target_profile)
      , extent_(extent)
      , stamps_(stamps)
      , batch_(std::move(batch)) {}
    wal_write_context wal_;
    segment_write_context target_;
    model::range_routing_epoch routing_;
    replay_profile profile_;
    storage_profile target_profile_;
    model::file_byte_span extent_;
    wal_prepare_stamps stamps_;
    encoded_assigned_batch batch_;
};

struct decoded_wal_prepare final {
    wal_prepare value;
    codec::decode_budget remaining;
};

// Consumes the child before the first await, including failure/cancellation.
// Outer coroutine allocation failure precedes transfer. parent_remaining
// includes this child's backing/metadata and new fixed/padding/envelope
// staging; other live/native/frame costs are excluded. The exact child is never
// recompressed. Narrower semantic limits require revalidation of the same
// bytes. Work/abort/allocator profile stay stable and exclusive until joined
// completion.
[[nodiscard]] seastar::future<codec::result<bytes::fragmented_buffer>>
encode_wal_prepare(
  encoded_assigned_batch&& child,
  wal_prepare_expectation expected,
  wal_prepare_stamps stamps,
  codec::cooperative_work& work,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  codec::field_context context = {});

// The fixed fields of one PREPARE whose envelope integrity, versions and scalar
// syntax were checked. They are what the bytes say, not independent context:
// they may select context, never prove it.
struct wal_prepare_claims final {
    model::wal_incarnation_id incarnation;
    runtime::file_position wal_position;
    storage_alignment alignment;
    replay_profile profile;
    segment_context target;
    model::range_routing_epoch routing_epoch;
    model::segment_relative_end physical_begin;
    runtime::file_position target_position;
    // Each stamp no later than the position it was stamped at, and the WAL
    // stamp on the WAL alignment; data starts are checked on resolution.
    wal_prepare_stamps stamps;
    runtime::wall_time max_record_time;
};

// Returns the expectation for one PREPARE's claims, or a failure that the
// resolving decode returns unchanged.
using wal_prepare_resolver = seastar::noncopyable_function<seastar::future<
  codec::result<wal_prepare_expectation>>(const wal_prepare_claims&)>;

// As decode_wal_prepare, with the expectation chosen from the PREPARE's own
// claims inside the same envelope transaction, so its body is read and
// checksummed once. resolve runs once, after integrity and scalar syntax and
// before any contextual comparison or child decode. Every field is then
// compared with the returned expectation. Fields the resolver copies from the
// claims stay claims: the child decode checks the routing epoch against the
// child's own binding, and target placement is left to its reconciler.
// resolve stays alive, unmoved and exclusive until joined completion.
[[nodiscard]] seastar::future<codec::result<decoded_wal_prepare>>
decode_wal_prepare_resolved(
  bytes::fragmented_buffer_parser& input,
  wal_prepare_resolver& resolve,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {},
  codec::input_boundary boundary = codec::input_boundary::open);

// Decode one complete PREPARE under one outer envelope transaction. Input,
// work and abort stay alive, unmoved and exclusive. Reserve the parent input
// once before entry; memory excludes that backing/metadata/promotion and other
// live/native/frame costs. remaining reserves the returned child's actual
// descriptor capacity; original backing remains reserved while any alias lives.
// Temporary expanded records and parser aliases are joined before publication.
// Short input, invalid padding after child success, exceptions and cancellation
// leave the caller's cursor/marks unchanged. Diagnostic origin is independent
// of both expected file positions. A fragment boundary never completes PREPARE.
[[nodiscard]] seastar::future<codec::result<decoded_wal_prepare>>
decode_wal_prepare(
  bytes::fragmented_buffer_parser& input,
  wal_prepare_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {},
  codec::input_boundary boundary = codec::input_boundary::open);
} // namespace kwaque::storage
