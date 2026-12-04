#include "src/storage/wal_format.h"

#include "src/storage/format_internal.h"

#include <exception>
#include <limits>
#include <optional>

namespace kwaque::storage {
namespace {
using bytes::fragmented_buffer;
using bytes::fragmented_buffer_parser;
using detail::load;
using detail::store;

codec::error at(
  errc code,
  codec::field_context context,
  wal_field field = wal_field::fixed_body,
  std::uint64_t offset = 0) noexcept {
    return codec::error{
      code,
      context.family,
      static_cast<std::uint16_t>(field),
      context.origin + offset};
}
codec::envelope_extent_limits limits(const codec::limits& policy) {
    const auto config = policy.config();
    return {
      config.max_encoded_body_bytes,
      byte_count{
        config.max_encoded_body_bytes.value()
        + config.max_header_bytes.value()}};
}
using prepare_fixed = std::array<char, wal_prepare_fixed_bytes.value()>;
template<typename T>
codec::result<T> from_wire(
  result<T> value,
  codec::field_context context,
  wal_field field,
  std::uint64_t offset) {
    if (value) return std::move(*value);
    const auto code = value.error();
    return codec::failure(at(
      code == errc::unsupported_format   ? errc::unsupported_format
      : code == errc::resource_exhausted ? errc::resource_exhausted
                                         : errc::malformed_data,
      context,
      field,
      offset));
}
template<std::size_t Offset, typename Id>
codec::result<Id> read_id(
  const prepare_fixed& fixed, codec::field_context context, wal_field field) {
    static_assert(Offset + Id::width <= wal_prepare_fixed_bytes.value());
    std::array<std::uint8_t, Id::width> raw{};
    for (std::size_t i = 0; i < raw.size(); ++i)
        raw[i] = static_cast<std::uint8_t>(fixed[Offset + i]);
    return from_wire(Id::make(raw), context, field, Offset);
}
template<std::size_t Offset, typename Id>
codec::result<void> check_id(
  const prepare_fixed& fixed,
  Id expected,
  codec::field_context context,
  wal_field field) {
    const auto id = read_id<Offset, Id>(fixed, context, field);
    if (!id) return codec::failure(id.error());
    if (*id != expected)
        return codec::failure(at(errc::wrong_context, context, field, Offset));
    return {};
}
// The flag and append time are valid on their own; a stamp is valid only
// relative to positions, so its checks are the caller's.
codec::result<wal_prepare_stamps>
read_stamp_fields(const prepare_fixed& fixed, codec::field_context context) {
    const auto flags = load<126, std::uint16_t>(fixed);
    if (flags > 1)
        return codec::failure(
          at(errc::malformed_data, context, wal_field::write_flags, 126));
    const runtime::wall_time append{load<128, std::int64_t>(fixed)};
    if (append.unix_nanoseconds() < 1)
        return codec::failure(
          at(errc::malformed_data, context, wal_field::append_time, 128));
    return wal_prepare_stamps{
      flags == 1,
      append,
      runtime::file_position{load<144, std::uint64_t>(fixed)},
      runtime::file_position{load<152, std::uint64_t>(fixed)}};
}
// A certified end a writer can stamp: an alignment boundary from the file's
// data start, which claims nothing, to the stamped object's position.
bool certified_in_domain(
  runtime::file_position value,
  runtime::file_position data_start,
  runtime::file_position position,
  storage_alignment alignment) noexcept {
    return data_start <= value && value <= position && alignment.aligned(value);
}
// The stamps against the expectation's positions and data starts.
codec::result<wal_prepare_stamps> read_stamps(
  const prepare_fixed& fixed,
  const wal_prepare_expectation& expected,
  codec::field_context context) {
    const auto stamps = read_stamp_fields(fixed, context);
    if (!stamps) return stamps;
    if (!certified_in_domain(
          stamps->target_certified_end,
          expected.target_data_start,
          expected.target.position(),
          expected.target.alignment()))
        return codec::failure(at(
          errc::malformed_data, context, wal_field::target_certified_end, 144));
    if (!certified_in_domain(
          stamps->wal_certified_end,
          expected.wal_data_start,
          expected.wal.position(),
          expected.wal.alignment()))
        return codec::failure(
          at(errc::malformed_data, context, wal_field::wal_certified_end, 152));
    return stamps;
}
// Scalar syntax only, in field order; nothing is compared with context.
codec::result<wal_prepare_claims>
read_claims(const prepare_fixed& fixed, codec::field_context context) {
    const auto incarnation = read_id<0, model::wal_incarnation_id>(
      fixed, context, wal_field::incarnation);
    if (!incarnation) return codec::failure(incarnation.error());
    const auto cluster = read_id<24, model::cluster_id>(
      fixed, context, wal_field::cluster);
    if (!cluster) return codec::failure(cluster.error());
    const auto topic = read_id<40, model::topic_id>(
      fixed, context, wal_field::topic);
    if (!topic) return codec::failure(topic.error());
    const auto range = read_id<56, model::range_id>(
      fixed, context, wal_field::range);
    if (!range) return codec::failure(range.error());
    const auto segment = read_id<72, model::segment_id>(
      fixed, context, wal_field::segment);
    if (!segment) return codec::failure(segment.error());
    const auto generation = from_wire(
      model::segment_generation::make(load<88, std::uint64_t>(fixed)),
      context,
      wal_field::generation,
      88);
    if (!generation) return codec::failure(generation.error());
    const auto routing = from_wire(
      model::range_routing_epoch::make(load<96, std::uint64_t>(fixed)),
      context,
      wal_field::routing_epoch,
      96);
    if (!routing) return codec::failure(routing.error());
    const auto alignment = from_wire(
      storage_alignment::make(byte_count{load<120, std::uint32_t>(fixed)}),
      context,
      wal_field::alignment,
      120);
    if (!alignment) return codec::failure(alignment.error());
    const auto profile = from_wire(
      parse_replay_profile(load<124, std::uint16_t>(fixed)),
      context,
      wal_field::replay_profile,
      124);
    if (!profile) return codec::failure(profile.error());
    const auto stamps = read_stamp_fields(fixed, context);
    if (!stamps) return codec::failure(stamps.error());
    const runtime::file_position wal_position{load<16, std::uint64_t>(fixed)};
    const runtime::file_position target_position{
      load<112, std::uint64_t>(fixed)};
    if (stamps->target_certified_end > target_position)
        return codec::failure(at(
          errc::malformed_data, context, wal_field::target_certified_end, 144));
    if (
      stamps->wal_certified_end > wal_position
      || !alignment->aligned(stamps->wal_certified_end))
        return codec::failure(
          at(errc::malformed_data, context, wal_field::wal_certified_end, 152));
    const auto target = from_wire(
      segment_context::make(*cluster, *topic, *range, *segment, *generation),
      context,
      wal_field::segment,
      72);
    if (!target) return codec::failure(target.error());
    return wal_prepare_claims{
      *incarnation,
      wal_position,
      *alignment,
      *profile,
      *target,
      *routing,
      model::segment_relative_end{load<104, std::uint64_t>(fixed)},
      target_position,
      *stamps,
      runtime::wall_time{load<136, std::int64_t>(fixed)}};
}
wal_child_expectation child_expectation(const wal_prepare_expectation& e) {
    return {
      e.target,
      e.target_data_start,
      e.routing_epoch,
      e.batch,
      e.profile,
      e.target_profile};
}
codec::result<void> check_expectation(
  const wal_child_expectation& expected, codec::field_context context) {
    if (
      auto valid = parse_replay_profile(
        static_cast<std::uint16_t>(expected.profile));
      !valid)
        return codec::failure(at(
          valid.error() == errc::unsupported_format ? errc::unsupported_format
                                                    : errc::invalid_argument,
          context,
          wal_field::replay_profile));
    if (
      auto valid = parse_storage_profile(
        static_cast<std::uint16_t>(expected.target_profile));
      !valid)
        return codec::failure(at(
          valid.error() == errc::unsupported_format ? errc::unsupported_format
                                                    : errc::invalid_argument,
          context));
    if (!expected.routing_epoch.is_valid()
        || expected.target_data_start.value() == 0
        || !expected.target.alignment().aligned(expected.target_data_start)
        || expected.target.position() < expected.target_data_start
        || expected.batch.topic != expected.target.segment().topic()
        || expected.batch.range != expected.target.segment().range()
        || (expected.batch.original_binding
            && (expected.batch.original_binding->topic() != expected.batch.topic
                || expected.batch.original_binding->range() != expected.batch.range
                || expected.batch.original_binding->routing_epoch() != expected.routing_epoch)))
        return codec::failure(at(errc::invalid_argument, context));
    return {};
}
codec::result<void> check_expectation(
  const wal_prepare_expectation& expected, codec::field_context context) {
    if (
      expected.wal_data_start.value() == 0
      || !expected.wal.alignment().aligned(expected.wal_data_start)
      || expected.wal.position() < expected.wal_data_start)
        return codec::failure(at(errc::invalid_argument, context));
    return check_expectation(child_expectation(expected), context);
}
codec::result<aligned_envelope_layout> checked_layout(
  byte_count child_bytes,
  const wal_prepare_expectation& expected,
  envelope_placement placement,
  const codec::limits& policy,
  codec::envelope_extent_limits owner_limits,
  codec::field_context context) {
    if (auto valid = check_expectation(expected, context); !valid)
        return codec::failure(valid.error());
    const auto layout = aligned_envelope_layout::make(
      {byte_count{codec::envelope_prefix_bytes},
       wal_prepare_fixed_bytes,
       child_bytes},
      expected.wal.position(),
      placement,
      expected.wal.alignment(),
      policy,
      owner_limits);
    if (!layout)
        return codec::failure(
          codec::detail::allocation_cost_error(
            layout.error(), context, context.origin));
    if (
      layout->encoded_bytes().value()
      > std::numeric_limits<std::uint64_t>::max() - context.origin)
        return codec::failure(at(errc::invalid_argument, context));
    if (auto extent = layout->at(expected.wal.position()); !extent)
        return codec::failure(
          codec::detail::allocation_cost_error(
            extent.error(), context, context.origin));
    return *layout;
}
codec::result<void> check_fixed(
  const prepare_fixed& fixed,
  const wal_prepare_expectation& expected,
  codec::field_context context) {
    if (
      auto id = check_id<0>(
        fixed, expected.wal.incarnation(), context, wal_field::incarnation);
      !id)
        return id;
    if (load<16, std::uint64_t>(fixed) != expected.wal.position().value())
        return codec::failure(
          at(errc::wrong_context, context, wal_field::wal_position, 16));
    const auto target = expected.target.segment();
    if (
      auto id = check_id<24>(
        fixed, target.cluster(), context, wal_field::cluster);
      !id)
        return id;
    if (
      auto id = check_id<40>(fixed, target.topic(), context, wal_field::topic);
      !id)
        return id;
    if (
      auto id = check_id<56>(fixed, target.range(), context, wal_field::range);
      !id)
        return id;
    if (
      auto id = check_id<72>(
        fixed, target.segment(), context, wal_field::segment);
      !id)
        return id;
    const auto generation = from_wire(
      model::segment_generation::make(load<88, std::uint64_t>(fixed)),
      context,
      wal_field::generation,
      88);
    if (!generation) return codec::failure(generation.error());
    if (*generation != target.generation())
        return codec::failure(
          at(errc::wrong_context, context, wal_field::generation, 88));
    const auto routing = from_wire(
      model::range_routing_epoch::make(load<96, std::uint64_t>(fixed)),
      context,
      wal_field::routing_epoch,
      96);
    if (!routing) return codec::failure(routing.error());
    if (*routing != expected.routing_epoch)
        return codec::failure(
          at(errc::wrong_context, context, wal_field::routing_epoch, 96));
    if (
      load<104, std::uint64_t>(fixed)
      != expected.target.physical_begin().value())
        return codec::failure(
          at(errc::wrong_context, context, wal_field::physical_begin, 104));
    if (load<112, std::uint64_t>(fixed) != expected.target.position().value())
        return codec::failure(
          at(errc::wrong_context, context, wal_field::segment_position, 112));
    const auto alignment = from_wire(
      storage_alignment::make(byte_count{load<120, std::uint32_t>(fixed)}),
      context,
      wal_field::alignment,
      120);
    if (!alignment) return codec::failure(alignment.error());
    if (*alignment != expected.wal.alignment())
        return codec::failure(
          at(errc::wrong_context, context, wal_field::alignment, 120));
    const auto profile = from_wire(
      parse_replay_profile(load<124, std::uint16_t>(fixed)),
      context,
      wal_field::replay_profile,
      124);
    if (!profile) return codec::failure(profile.error());
    if (*profile != expected.profile)
        return codec::failure(
          at(errc::wrong_context, context, wal_field::replay_profile, 124));
    return {};
}

codec::result<void> check_child(
  assigned_batch_info info,
  const wal_child_expectation& expected,
  codec::field_context context,
  bool encoding) {
    if (
      info.context.submitted().binding().routing_epoch()
      != expected.routing_epoch)
        return codec::failure(at(
          encoding ? errc::wrong_context : errc::malformed_data,
          context,
          wal_field::routing_epoch,
          encoding ? 0U : 96U));
    if (!expected.target.physical_begin().checked_add(
          model::segment_record_count{info.context.retained_count().value()}))
        return codec::failure(at(
          encoding ? errc::out_of_range : errc::malformed_data,
          context,
          wal_field::physical_begin,
          encoding ? 0U : 104U));
    return {};
}
codec::result<void> check_child(
  assigned_batch_info info,
  const wal_prepare_expectation& expected,
  codec::field_context context,
  bool encoding) {
    return check_child(info, child_expectation(expected), context, encoding);
}
} // namespace

codec::result<void> validate_wal_child_context(
  assigned_batch_info info,
  const wal_child_expectation& expected,
  codec::field_context context) {
    context.family = static_cast<std::uint16_t>(
      codec::format_family::wal_prepare);
    if (auto valid = check_expectation(expected, context); !valid) return valid;
    return check_child(info, expected, context, true);
}

codec::result<aligned_envelope_layout> preflight_wal_prepare(
  const encoded_assigned_batch& child,
  const wal_prepare_expectation& expected,
  envelope_placement placement,
  const codec::limits& policy,
  codec::envelope_extent_limits owner_limits,
  codec::field_context context) {
    context.family = static_cast<std::uint16_t>(
      codec::format_family::wal_prepare);
    if (child.bytes().empty())
        return codec::failure(at(errc::invalid_argument, context));
    auto layout = checked_layout(
      child.bytes().size(), expected, placement, policy, owner_limits, context);
    if (!layout) return layout;
    if (auto valid = check_child(child.info(), expected, context, true); !valid)
        return codec::failure(valid.error());
    return layout;
}

codec::result<wal_prepare> wal_prepare::copy(byte_count fragment) const {
    auto child = batch_.copy(fragment);
    if (!child) return codec::failure(child.error());
    return wal_prepare{*this, std::move(*child)};
}

namespace detail {
class wal_codec final {
public:
    static wal_prepare make(
      const wal_prepare_expectation& expected,
      model::file_byte_span extent,
      wal_prepare_stamps stamps,
      encoded_assigned_batch child) noexcept {
        return wal_prepare{expected, extent, stamps, std::move(child)};
    }
};
} // namespace detail

seastar::future<codec::result<fragmented_buffer>> encode_wal_prepare(
  encoded_assigned_batch&& source,
  wal_prepare_expectation expected,
  wal_prepare_stamps stamps,
  codec::cooperative_work& work,
  byte_count remaining,
  bytes::allocation_charge_fn charge,
  codec::field_context context) {
    std::optional<encoded_assigned_batch> child{
      std::in_place, std::move(source)};
    std::optional<codec::result<fragmented_buffer>> output;
    std::optional<codec::error> failed;
    std::exception_ptr exception;
    context.family = static_cast<std::uint16_t>(
      codec::format_family::wal_prepare);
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
            const auto layout = checked_layout(
              child->bytes().size(),
              expected,
              stamps.ends_write ? envelope_placement::ends_span
                                : envelope_placement::continues,
              work.policy(),
              limits(work.policy()),
              context);
            if (!layout) {
                failed = layout.error();
                break;
            }
            if (
              stamps.append_time.unix_nanoseconds() < 1
              || !certified_in_domain(
                stamps.target_certified_end,
                expected.target_data_start,
                expected.target.position(),
                expected.target.alignment())
              || !certified_in_domain(
                stamps.wal_certified_end,
                expected.wal_data_start,
                expected.wal.position(),
                expected.wal.alignment())) {
                failed = at(errc::invalid_argument, context);
                break;
            }
            const auto cost = child->bytes().allocation_cost(charge);
            if (!cost) {
                failed = codec::detail::allocation_cost_error(
                  cost.error(), context, context.origin);
                break;
            }
            const auto memory = codec::detail::consume_decode_budget(
              work.policy(),
              {remaining, work.policy().config().max_metadata_bytes, charge},
              cost->backing,
              *cost->descriptors.checked_add(cost->share_controls),
              context,
              context.origin);
            if (!memory) {
                failed = memory.error();
                break;
            }
            const codec::field_context child_context{
              context.origin + codec::envelope_prefix_bytes
                + wal_prepare_fixed_bytes.value(),
              static_cast<std::uint16_t>(codec::format_family::assigned_batch),
              static_cast<std::uint16_t>(wal_field::assigned_batch)};
            if (
              auto valid = co_await child->validate(
                expected.batch, *memory, work, child_context);
              !valid) {
                failed = valid.error();
                break;
            }
            if (
              auto ready = co_await work.admit(
                byte_count{512}, item_count{32}, anchor);
              !ready) {
                failed = ready.error();
                break;
            }
            if (auto ready = work.poll(anchor); !ready) {
                failed = ready.error();
                break;
            }
            if (
              auto valid = check_child(child->info(), expected, context, true);
              !valid) {
                failed = valid.error();
                break;
            }
            prepare_fixed fixed{};
            const auto put = [&](auto id, std::size_t offset) {
                std::copy(
                  id.bytes().begin(),
                  id.bytes().end(),
                  fixed.begin() + static_cast<std::ptrdiff_t>(offset));
            };
            put(expected.wal.incarnation(), 0);
            store<16>(fixed, expected.wal.position().value());
            const auto target = expected.target.segment();
            put(target.cluster(), 24);
            put(target.topic(), 40);
            put(target.range(), 56);
            put(target.segment(), 72);
            store<88>(fixed, target.generation().value());
            store<96>(fixed, expected.routing_epoch.value());
            store<104>(fixed, expected.target.physical_begin().value());
            store<112>(fixed, expected.target.position().value());
            store<120>(
              fixed,
              static_cast<std::uint32_t>(
                expected.wal.alignment().bytes().value()));
            store<124>(fixed, static_cast<std::uint16_t>(expected.profile));
            store<126>(
              fixed, static_cast<std::uint16_t>(stamps.ends_write ? 1 : 0));
            store<128>(fixed, stamps.append_time.unix_nanoseconds());
            store<136>(fixed, child->info().max_record_time.unix_nanoseconds());
            store<144>(fixed, stamps.target_certified_end.value());
            store<152>(fixed, stamps.wal_certified_end.value());
            store<160>(
              fixed, static_cast<std::uint32_t>(child->bytes().size().value()));
            store<164>(
              fixed,
              static_cast<std::uint32_t>(layout->padding_bytes().value()));
            output.emplace(
              co_await detail::encode_padded(
                fixed,
                std::move(child),
                *layout,
                codec::format_family::wal_prepare,
                work,
                remaining,
                charge,
                context));
            if (!output->has_value()) failed = output->error();
        } while (false);
    } catch (...) {
        exception = std::current_exception();
    }
    co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
    child.reset();
    if (!failed && !exception) {
        if (auto ready = work.poll(anchor); !ready) failed = ready.error();
    }
    if (failed || exception) {
        co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
        output.reset();
        if (exception) std::rethrow_exception(exception);
        co_return codec::failure(*failed);
    }
    KWAQUE_INVARIANT(
      invariant_id{"KQ-WAL-ENCODE-OUTCOME"},
      output && output->has_value(),
      "WAL encoding completed without bytes");
    co_return std::move(**output);
}

namespace {
struct wal_reader final {
    std::optional<wal_prepare_expectation> selected;
    std::uint64_t start;
    codec::decode_budget original;
    // Present for a resolving decode; selected is then chosen from the claims.
    wal_prepare_resolver* resolve{nullptr};

    // The declared child size and padding against the envelope, and the file
    // extent the PREPARE occupies at `wal_position`: nothing here depends on
    // the segment it names.
    // The flag decides the padding: the end of a write pads to the next
    // boundary, any other PREPARE not at all, so one value is accepted.
    codec::result<model::file_byte_span> occupied(
      const prepare_fixed& fixed,
      const fragmented_buffer_parser& input,
      codec::field_context context,
      storage_alignment alignment,
      runtime::file_position wal_position,
      const codec::limits& policy) const {
        const byte_count child_bytes{load<160, std::uint32_t>(fixed)};
        if (child_bytes.value() == 0)
            return codec::failure(at(
              errc::malformed_data, context, wal_field::assigned_bytes, 160));
        const auto layout = from_wire(
          aligned_envelope_layout::make(
            {byte_count{context.origin - start},
             wal_prepare_fixed_bytes,
             child_bytes},
            wal_position,
            (load<126, std::uint16_t>(fixed) & 1U) != 0
              ? envelope_placement::ends_span
              : envelope_placement::continues,
            alignment,
            policy,
            limits(policy)),
          context,
          wal_field::assigned_bytes,
          160);
        if (!layout) return codec::failure(layout.error());
        if (
          input.total_bytes() != layout->body_bytes()
          || load<164, std::uint32_t>(fixed) != layout->padding_bytes().value())
            return codec::failure(
              at(errc::malformed_data, context, wal_field::padding, 164));
        return from_wire(
          layout->at(wal_position), context, wal_field::wal_position, 16);
    }

    seastar::future<codec::result<decoded_wal_prepare>> operator()(
      fragmented_buffer_parser& input,
      codec::field_context context,
      codec::input_boundary,
      codec::decode_budget memory,
      codec::cooperative_work& work) {
        fragmented_buffer child_bytes_owner;
        std::optional<codec::result<encoded_assigned_batch>> child;
        std::optional<model::file_byte_span> extent;
        std::optional<wal_prepare_stamps> stamps;
        std::optional<codec::error> failed;
        std::exception_ptr exception;
        const auto anchor = at(errc::success, context);
        try {
            do {
                prepare_fixed fixed{};
                if (
                  auto read = co_await detail::read_fixed(
                    input, fixed, work, context);
                  !read) {
                    failed = read.error();
                    break;
                }
                if (
                  auto ready = co_await work.admit(
                    byte_count{512}, item_count{32}, anchor);
                  !ready) {
                    failed = ready.error();
                    break;
                }
                if (auto ready = work.poll(anchor); !ready) {
                    failed = ready.error();
                    break;
                }
                if (resolve) {
                    const auto claims = read_claims(fixed, context);
                    if (!claims) {
                        failed = claims.error();
                        break;
                    }
                    // Routing claims are used only once the PREPARE's size
                    // and layout hold where it lies.
                    if (
                      auto shape = occupied(
                        fixed,
                        input,
                        context,
                        claims->alignment,
                        claims->wal_position,
                        work.policy());
                      !shape) {
                        failed = shape.error();
                        break;
                    }
                    auto resolved = co_await (*resolve)(*claims);
                    if (!resolved) {
                        failed = resolved.error();
                        break;
                    }
                    if (
                      auto valid = check_expectation(*resolved, context);
                      !valid) {
                        failed = valid.error();
                        break;
                    }
                    selected.emplace(std::move(*resolved));
                    if (auto ready = work.poll(anchor); !ready) {
                        failed = ready.error();
                        break;
                    }
                }
                const wal_prepare_expectation& expected = *selected;
                if (
                  auto valid = check_fixed(fixed, expected, context); !valid) {
                    failed = valid.error();
                    break;
                }
                auto stamped = read_stamps(fixed, expected, context);
                if (!stamped) {
                    failed = stamped.error();
                    break;
                }
                stamps = *stamped;
                const byte_count child_bytes{load<160, std::uint32_t>(fixed)};
                const auto position = occupied(
                  fixed,
                  input,
                  context,
                  expected.wal.alignment(),
                  expected.wal.position(),
                  work.policy());
                if (!position) {
                    failed = position.error();
                    break;
                }
                extent = *position;
                if (auto ready = co_await work.checkpoint(anchor); !ready) {
                    failed = ready.error();
                    break;
                }
                if (auto ready = work.poll(anchor); !ready) {
                    failed = ready.error();
                    break;
                }
                auto alias_context = context;
                alias_context.field = static_cast<std::uint16_t>(
                  wal_field::assigned_batch);
                const auto remaining = codec::detail::admit_envelope_child(
                  input,
                  child_bytes,
                  child_bytes,
                  memory,
                  work.policy(),
                  alias_context);
                if (!remaining) {
                    failed = remaining.error();
                    break;
                }
                auto shared = input.read_buffer(child_bytes);
                if (!shared) {
                    failed = codec::detail::allocation_cost_error(
                      shared.error(),
                      context,
                      context.origin + wal_prepare_fixed_bytes.value());
                    break;
                }
                child_bytes_owner = std::move(*shared);
                const codec::field_context child_context{
                  context.origin + wal_prepare_fixed_bytes.value(),
                  static_cast<std::uint16_t>(
                    codec::format_family::assigned_batch),
                  static_cast<std::uint16_t>(wal_field::assigned_batch)};
                child.emplace(
                  co_await validate_encoded_assigned_batch(
                    std::move(child_bytes_owner),
                    expected.batch,
                    *remaining,
                    work,
                    child_context));
                if (!child->has_value()) {
                    failed = child->error();
                    break;
                }
                if (auto ready = work.poll(anchor); !ready) {
                    failed = ready.error();
                    break;
                }
                if (
                  auto valid = check_child(
                    (*child)->info(), expected, context, false);
                  !valid) {
                    failed = valid.error();
                    break;
                }
                if (
                  load<136, std::int64_t>(fixed)
                  != (*child)->info().max_record_time.unix_nanoseconds()) {
                    failed = at(
                      errc::malformed_data,
                      context,
                      wal_field::max_record_time,
                      136);
                    break;
                }
                auto padding_context = context;
                padding_context.field = static_cast<std::uint16_t>(
                  wal_field::padding);
                // occupied() checked the field against the layout.
                if (
                  auto padding = co_await detail::read_padding(
                    input,
                    byte_count{load<164, std::uint32_t>(fixed)},
                    work,
                    padding_context);
                  !padding) {
                    failed = padding.error();
                    break;
                }
            } while (false);
        } catch (...) {
            exception = std::current_exception();
        }
        co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
        child_bytes_owner = fragmented_buffer{};
        if (!failed && !exception) {
            if (auto ready = work.poll(anchor); !ready) failed = ready.error();
        }
        if (failed || exception) {
            co_await work.drain_inline(
              work.byte_quantum(), work.item_quantum());
            child.reset();
            if (exception) std::rethrow_exception(exception);
            co_return codec::failure(*failed);
        }
        KWAQUE_INVARIANT(
          invariant_id{"KQ-WAL-DECODE-OUTCOME"},
          child && child->has_value() && extent && stamps,
          "WAL decoding completed without its child or extent");
        // Prospective until the envelope decoder releases its body alias and
        // commits. Only the returned child's descriptors remain additional.
        const auto cost = (*child)->bytes().allocation_cost(original.charge);
        KWAQUE_INVARIANT(
          invariant_id{"KQ-WAL-RETAINED"},
          cost.has_value(),
          "validated WAL child has no allocation cost");
        const auto remaining = codec::detail::consume_decode_budget(
          work.policy(),
          original,
          {},
          cost->descriptors,
          context,
          context.origin);
        KWAQUE_INVARIANT(
          invariant_id{"KQ-WAL-RETAINED"},
          remaining.has_value(),
          "WAL child exceeds admitted metadata");
        if (auto ready = work.poll(anchor); !ready) {
            co_await work.drain_inline(
              work.byte_quantum(), work.item_quantum());
            child.reset();
            co_return codec::failure(ready.error());
        }
        co_return decoded_wal_prepare{
          detail::wal_codec::make(
            *selected, *extent, *stamps, std::move(**child)),
          *remaining};
    }
};
} // namespace

seastar::future<codec::result<decoded_wal_prepare>> decode_wal_prepare(
  fragmented_buffer_parser& input,
  wal_prepare_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    context.family = static_cast<std::uint16_t>(
      codec::format_family::wal_prepare);
    const auto start = codec::detail::integer_read_start(
      input, context, boundary);
    const auto fail = [](codec::error error) {
        return seastar::make_ready_future<codec::result<decoded_wal_prepare>>(
          codec::failure(error));
    };
    if (!start) return fail(start.error());
    if (auto ready = work.poll(at(errc::success, context)); !ready)
        return fail(ready.error());
    if (auto valid = check_expectation(expected, context); !valid)
        return fail(valid.error());
    return codec::decode_envelope<decoded_wal_prepare>(
      input,
      codec::format_family::wal_prepare,
      limits(work.policy()),
      memory,
      work,
      wal_reader{std::move(expected), *start, memory},
      context,
      boundary);
}

seastar::future<codec::result<decoded_wal_prepare>> decode_wal_prepare_resolved(
  fragmented_buffer_parser& input,
  wal_prepare_resolver& resolve,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    context.family = static_cast<std::uint16_t>(
      codec::format_family::wal_prepare);
    const auto start = codec::detail::integer_read_start(
      input, context, boundary);
    const auto fail = [](codec::error error) {
        return seastar::make_ready_future<codec::result<decoded_wal_prepare>>(
          codec::failure(error));
    };
    if (!start) return fail(start.error());
    if (auto ready = work.poll(at(errc::success, context)); !ready)
        return fail(ready.error());
    return codec::decode_envelope<decoded_wal_prepare>(
      input,
      codec::format_family::wal_prepare,
      limits(work.policy()),
      memory,
      work,
      wal_reader{std::nullopt, *start, memory, &resolve},
      context,
      boundary);
}
} // namespace kwaque::storage
