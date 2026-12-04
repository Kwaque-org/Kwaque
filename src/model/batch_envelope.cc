#include "src/model/batch_envelope.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/crc32c.h"
#include "src/codec/envelope_decode.h"
#include "src/model/batch_wire.h"

#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <exception>
#include <optional>

namespace kwaque::model {
namespace detail {
class batch_envelope_access final {
public:
    using fixed_type = verified_submitted_envelope::fixed_body_of_submission;

    static verified_submitted_envelope verified(
      bytes::fragmented_buffer&& bytes,
      const fixed_type& fixed,
      const submitted_batch& decoded,
      std::uint16_t header_bytes,
      byte_count records,
      std::uint32_t body_crc,
      std::uint32_t fixed_crc,
      codec::limits verified) noexcept {
        return verified_submitted_envelope{
          std::move(bytes),
          fixed,
          decoded.context(),
          decoded.fingerprint(),
          decoded.header_count(),
          decoded.max_record_time(),
          header_bytes,
          records,
          body_crc,
          fixed_crc,
          verified};
    }
    static assigned_envelope assigned(
      bytes::fragmented_buffer&& bytes,
      const verified_submitted_envelope& from,
      assigned_batch_context context) noexcept {
        return assigned_envelope{
          std::move(bytes),
          context,
          from.fingerprint_,
          from.headers_,
          from.max_record_time_,
          from.verified_};
    }
    static const fixed_type&
    fixed(const verified_submitted_envelope& envelope) noexcept {
        return envelope.fixed_;
    }
    static std::uint16_t
    header_bytes(const verified_submitted_envelope& envelope) noexcept {
        return envelope.header_bytes_;
    }
    static bytes::fragmented_buffer&
    bytes(verified_submitted_envelope& envelope) noexcept {
        return envelope.bytes_;
    }
};

std::uint32_t assigned_body_crc32c(
  std::uint32_t fixed_crc,
  std::span<const char, 16> span,
  std::uint32_t body_crc,
  std::size_t record_bytes) {
    codec::crc32c assigned_fixed{fixed_crc};
    assigned_fixed.extend(span);
    // The two bodies differ by the fixed bodies alone, and a CRC is linear
    // in its input, so the difference of the fixed bodies' CRCs, carried
    // over the record region's length, turns one body's CRC into the other's.
    codec::crc32c body{fixed_crc ^ assigned_fixed.value()};
    body.extend_checksum(body_crc, record_bytes);
    return body.value();
}
} // namespace detail

namespace {
using access = detail::batch_envelope_access;

codec::error at(errc code, codec::field_context context) noexcept {
    return codec::error{code, context.family, context.field, context.origin};
}
codec::error at(
  errc code,
  codec::field_context context,
  batch_field field,
  std::uint64_t offset) noexcept {
    return codec::error{
      code,
      context.family,
      static_cast<std::uint16_t>(field),
      context.origin + offset};
}

codec::envelope_extent_limits extents(const codec::limits& policy) noexcept {
    const auto body = policy.config().max_encoded_body_bytes;
    return {
      body,
      byte_count{body.value() + policy.config().max_header_bytes.value()}};
}

// The fragments of `bytes` the trim of its first `offset` bytes drops
// wholly; a fragment it cuts into stays, with all of its allocation.
std::size_t dropped_by_trim(
  const bytes::fragmented_buffer& bytes, std::uint64_t offset) noexcept {
    std::size_t dropped = 0;
    for (const auto fragment : bytes) {
        if (offset < fragment.size()) break;
        offset -= fragment.size();
        ++dropped;
    }
    return dropped;
}

// Copies the bytes of `bytes` from `offset` into `out`; they exist.
template<std::size_t N>
void copy_at(
  const bytes::fragmented_buffer& bytes,
  std::uint64_t offset,
  std::array<char, N>& out) noexcept {
    std::size_t written = 0;
    for (const auto fragment : bytes) {
        if (written == N) break;
        if (offset >= fragment.size()) {
            offset -= fragment.size();
            continue;
        }
        const auto take = std::min<std::size_t>(
          fragment.size() - offset, N - written);
        std::copy_n(fragment.data() + offset, take, out.begin() + written);
        written += take;
        offset = 0;
    }
    KWAQUE_INVARIANT(
      invariant_id{"KQ-ENVELOPE-FIXED-COPY"},
      written == N,
      "a verified fixed body lies outside its envelope");
}

// Whether the assigned form of a verified submission fits `policy` as every
// later step that takes it checks it, by the codec's own buffer check: its
// body, 16 bytes longer, within the body cap; and the buffer the assignment
// makes, its header and fixed body in a fragment of their own and then the
// record region's fragments, within the retained, fragment and allocation
// caps. Its backing is the submission's (`submitted`, as the codec charged
// it under `charge`) less what the fragments the trim drops wholly were
// charged, plus that one fragment's: a fragment the trim cuts into keeps all
// of its allocation. The fragments the two share were within the allocation
// cap already; the new fragment and the list of all of them are checked.
codec::result<void> assignable(
  const bytes::fragmented_buffer& bytes,
  const bytes::buffer_allocation_cost& submitted,
  bytes::allocation_charge_fn charge,
  std::uint16_t header_bytes,
  byte_count records,
  const codec::limits& policy,
  codec::field_context context) noexcept {
    const auto config = policy.config();
    const auto body = records.value() + assigned_batch_fixed_bytes.value();
    if (body > config.max_encoded_body_bytes.value())
        return codec::failure(at(
          errc::resource_exhausted,
          context,
          batch_field::encoded_record_bytes,
          header_bytes + detail::encoded_record_bytes_offset));
    const auto start = std::uint64_t{header_bytes}
                       + submitted_batch_fixed_bytes.value();
    const auto dropped = dropped_by_trim(bytes, start);
    byte_count released;
    for (std::size_t index = 0; index != dropped; ++index)
        released = *released.checked_add(
          charge(*bytes.fragment_retained_bytes(index)));
    const auto fragments = bytes.fragment_count() - dropped + 1U;
    const auto prefix = charge(byte_count{assigned_envelope_prefix_bytes});
    const auto listed = charge(
      byte_count{
        fragments * bytes::fragmented_buffer::fragment_descriptor_size()});
    const auto kept = submitted.backing.checked_sub(released);
    const auto backing = kept ? kept->checked_add(prefix) : std::nullopt;
    if (!backing)
        return codec::failure(
          at(errc::resource_exhausted, context, batch_field::records, start));
    for (const auto valid :
         {policy.validate_buffer(
            byte_count{codec::envelope_prefix_bytes + body},
            *backing,
            item_count{fragments},
            byte_count{
              config.max_encoded_body_bytes.value()
              + config.max_header_bytes.value()}),
          policy.validate_allocation(std::max(prefix, listed))})
        if (!valid)
            return codec::failure(at(
              to_errc(valid.error()).value_or(errc::resource_exhausted),
              context,
              batch_field::records,
              start));
    return {};
}

// Decodes the submission as decode_submitted_batch does and reads what
// assignment needs from its exact bytes.
seastar::future<codec::result<verified_submitted_envelope>> verify(
  bytes::fragmented_buffer& bytes,
  batch_decode_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context) {
    std::optional<bytes::fragmented_buffer_parser> parser;
    std::optional<codec::result<decoded_submitted_batch>> decoded;
    std::optional<codec::error> failed;
    std::optional<codec::unverified_envelope_prefix> prefix;
    // What the submission's buffer was charged, which its assigned form
    // keeps but for the fragments the trim drops.
    std::optional<bytes::buffer_allocation_cost> submitted;
    std::exception_ptr exception;
    const auto anchor = at(errc::success, context);
    try {
        do {
            if (auto ready = co_await work.checkpoint(anchor); !ready) {
                failed = ready.error();
                break;
            }
            if (auto ready = work.poll(anchor); !ready) {
                failed = ready.error();
                break;
            }
            if (bytes.empty()) {
                failed = at(errc::malformed_data, context);
                break;
            }
            const auto policy = work.policy();
            const auto alias = bytes.slice_allocation_cost(
              {}, bytes.size(), memory.charge);
            if (!alias) {
                failed = codec::detail::allocation_cost_error(
                  alias.error(), context, context.origin);
                break;
            }
            if (
              auto valid = codec::detail::validate_decode_cost(
                bytes.size(),
                extents(policy).max_encoded_bytes,
                *alias,
                policy,
                context,
                context.origin);
              !valid) {
                failed = valid.error();
                break;
            }
            submitted = *alias;
            const auto remaining = codec::detail::consume_decode_budget(
              policy, memory, {}, alias->descriptors, context, context.origin);
            if (!remaining) {
                failed = remaining.error();
                break;
            }
            auto shared = bytes.share({}, bytes.size());
            if (!shared) {
                failed = codec::detail::allocation_cost_error(
                  shared.error(), context, context.origin);
                break;
            }
            parser.emplace(std::move(*shared));
            // Read before the decode consumes the parser; the decode's own
            // verdict decides whether these fields mean anything.
            if (
              auto peeked = codec::peek_envelope_prefix(
                *parser,
                policy,
                extents(policy),
                context,
                codec::input_boundary::complete))
                prefix = *peeked;
            decoded.emplace(
              co_await decode_submitted_batch(
                *parser,
                std::move(expected),
                *remaining,
                work,
                context,
                codec::input_boundary::complete));
            if (!decoded->has_value()) {
                failed = decoded->error();
                break;
            }
            if (!parser->at_end()) {
                failed = at(errc::malformed_data, context);
                break;
            }
            KWAQUE_INVARIANT(
              invariant_id{"KQ-ENVELOPE-VERIFIED-PREFIX"},
              prefix.has_value()
                && prefix->body_bytes >= submitted_batch_fixed_bytes.value(),
              "a decoded envelope had no readable prefix");
        } while (false);
    } catch (...) {
        exception = std::current_exception();
    }
    std::optional<verified_submitted_envelope> verified;
    if (!exception && !failed) {
        const byte_count records{
          prefix->body_bytes - submitted_batch_fixed_bytes.value()};
        if (
          auto fits = assignable(
            bytes,
            *submitted,
            memory.charge,
            prefix->header_bytes,
            records,
            work.policy(),
            context);
          !fits) {
            failed = fits.error();
        } else {
            access::fixed_type fixed{};
            copy_at(bytes, prefix->header_bytes, fixed);
            codec::crc32c fixed_crc;
            fixed_crc.extend(fixed);
            verified.emplace(
              access::verified(
                std::move(bytes),
                fixed,
                (*decoded)->value,
                prefix->header_bytes,
                records,
                prefix->body_crc32c,
                fixed_crc.value(),
                work.policy()));
        }
    }
    if (decoded) {
        co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
        decoded.reset();
    }
    if (parser) {
        co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
        parser.reset();
    }
    if (exception) std::rethrow_exception(exception);
    if (failed) co_return codec::failure(*failed);
    if (auto ready = work.poll(anchor); !ready)
        co_return codec::failure(ready.error());
    co_return std::move(*verified);
}

// The assigned prefix's one fragment: its own allocation, exactly its size.
constexpr bytes::fragmented_buffer_builder_config prefix_fragment{
  .initial_fragment_bytes = byte_count{assigned_envelope_prefix_bytes},
  .max_fragment_bytes = byte_count{assigned_envelope_prefix_bytes},
  .max_total_bytes = bytes::max_builder_total_bytes,
  .max_retained_bytes = bytes::max_builder_total_bytes,
  .max_fragments = bytes::max_buffer_fragments};
} // namespace

seastar::future<codec::result<verified_submitted_envelope>>
verify_submitted_envelope(
  bytes::fragmented_buffer&& source,
  batch_decode_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context) {
    context.family = static_cast<std::uint16_t>(
      codec::format_family::submitted_batch);
    auto input = std::move(source);
    std::optional<codec::result<verified_submitted_envelope>> verified;
    std::exception_ptr exception;
    try {
        verified.emplace(
          co_await verify(input, std::move(expected), memory, work, context));
    } catch (...) {
        exception = std::current_exception();
    }
    if (!exception && verified->has_value()) co_return std::move(*verified);
    co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
    input = bytes::fragmented_buffer{};
    if (exception) std::rethrow_exception(exception);
    co_return codec::failure(verified->error());
}

result<assigned_envelope> assign_in_place(
  verified_submitted_envelope&& envelope,
  range_logical_end base,
  const producer_stream_binding& expected) {
    auto& owned = access::bytes(envelope);
    const auto header_bytes = access::header_bytes(envelope);
    const auto start = std::uint64_t{header_bytes}
                       + submitted_batch_fixed_bytes.value();
    // A consumed envelope holds no bytes.
    if (owned.size().value() != start + envelope.record_bytes().value())
        return failure(errc::invalid_argument);
    const auto submitted = envelope.context();
    if (!submitted.binding().validate_expected(expected))
        return failure(errc::wrong_context);
    const auto context = assigned_batch_context::assign(
      submitted, base, expected);
    if (!context) return failure(context.error());
    std::array<char, 16> span{};
    detail::batch_store<0>(span, context->logical_span().begin().value());
    detail::batch_store<8>(span, context->logical_span().end().value());
    const auto records = envelope.record_bytes();
    const auto& policy = envelope.verified_under();
    auto header = codec::encode_envelope_prefix(
      {codec::format_family::assigned_batch,
       byte_count{assigned_batch_fixed_bytes.value() + records.value()},
       detail::assigned_body_crc32c(
         envelope.fixed_crc32c(),
         span,
         envelope.body_crc32c(),
         records.value()),
       0},
      policy,
      extents(policy),
      {.family = static_cast<std::uint16_t>(
         codec::format_family::assigned_batch)});
    KWAQUE_INVARIANT(
      invariant_id{"KQ-ENVELOPE-ASSIGNED-HEADER"},
      header.has_value(),
      "a verified envelope's assigned header does not fit its policy");
    codec::complete_envelope_header_crc(*header);
    std::array<char, assigned_envelope_prefix_bytes> prefix{};
    const auto& fixed = access::fixed(envelope);
    auto written = std::copy(header->begin(), header->end(), prefix.begin());
    written = std::copy(fixed.begin(), fixed.end(), written);
    std::copy(span.begin(), span.end(), written);
    // Every allocation precedes the first change to the envelope.
    bytes::fragmented_buffer_builder builder{prefix_fragment};
    const auto shared = owned.fragment_count() - dropped_by_trim(owned, start);
    const auto reserved = builder.reserve_fragments(item_count{1U + shared});
    const auto appended = builder.append(prefix);
    KWAQUE_INVARIANT(
      invariant_id{"KQ-ENVELOPE-ASSIGNED-PREFIX"},
      reserved.has_value() && appended.has_value(),
      "the assigned prefix exceeded its fragment's bounds");
    const auto trimmed = owned.trim_front(byte_count{start});
    const auto moved = builder.append_fragments(
      owned, item_count{owned.fragment_count()});
    auto assigned = builder.finish();
    KWAQUE_INVARIANT(
      invariant_id{"KQ-ENVELOPE-ASSIGNED-RECORDS"},
      trimmed.has_value() && moved.has_value() && assigned.has_value()
        && owned.empty(),
      "a verified record region did not move into its assignment");
    return access::assigned(std::move(*assigned), envelope, *context);
}

} // namespace kwaque::model
