#include "src/storage/segment_format.h"

#include "src/base/units.h"
#include "src/storage/format_internal.h"

#include <exception>
#include <limits>
#include <optional>

namespace kwaque::storage {
namespace {
using detail::load;
using detail::store;
using kwaque::bytes::fragmented_buffer;
using kwaque::bytes::fragmented_buffer_parser;
codec::error at(
  errc code,
  codec::field_context context,
  segment_field field = segment_field::fixed_body,
  std::uint64_t offset = 0) noexcept {
    return codec::error{
      code,
      context.family,
      static_cast<std::uint16_t>(field),
      context.origin + offset};
}
constexpr codec::envelope_extent_limits header_limits{
  byte_count{64_KiB}, byte_count{64_KiB}};
// The fixed body padded to the alignment, where the data starts.
result<aligned_envelope_layout> header_layout(
  storage_alignment alignment, const codec::limits& policy) noexcept {
    return aligned_envelope_layout::make(
      {byte_count{codec::envelope_prefix_bytes},
       segment_header_fixed_bytes,
       {}},
      alignment,
      policy,
      header_limits);
}
codec::envelope_extent_limits block_limits(const codec::limits& policy) {
    const auto config = policy.config();
    return {
      config.max_encoded_body_bytes,
      byte_count{
        config.max_encoded_body_bytes.value()
        + config.max_header_bytes.value()}};
}
template<typename T>
codec::result<T> from_wire(
  result<T> value,
  codec::field_context context,
  segment_field field,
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
template<std::size_t Offset, typename Id, std::size_t N>
codec::result<Id> read_id(
  const std::array<char, N>& fixed,
  codec::field_context context,
  segment_field field) {
    static_assert(Offset + Id::width <= N);
    std::array<std::uint8_t, Id::width> bytes{};
    for (std::size_t i = 0; i < bytes.size(); ++i)
        bytes[i] = static_cast<std::uint8_t>(fixed[Offset + i]);
    return from_wire(Id::make(bytes), context, field, Offset);
}
template<std::size_t N>
void write_context(std::array<char, N>& fixed, segment_context context) {
    const auto put = [&](auto id, std::size_t offset) {
        std::copy(
          id.bytes().begin(),
          id.bytes().end(),
          fixed.begin() + static_cast<std::ptrdiff_t>(offset));
    };
    put(context.cluster(), 0);
    put(context.topic(), 16);
    put(context.range(), 32);
    put(context.segment(), 48);
    store<64>(fixed, context.generation().value());
}
template<std::size_t N>
codec::result<void> check_context(
  const std::array<char, N>& fixed,
  segment_context expected,
  codec::field_context context) {
    const auto cluster = read_id<0, model::cluster_id>(
      fixed, context, segment_field::cluster);
    if (!cluster) return codec::failure(cluster.error());
    if (*cluster != expected.cluster())
        return codec::failure(
          at(errc::wrong_context, context, segment_field::cluster, 0));
    const auto topic = read_id<16, model::topic_id>(
      fixed, context, segment_field::topic);
    if (!topic) return codec::failure(topic.error());
    if (*topic != expected.topic())
        return codec::failure(
          at(errc::wrong_context, context, segment_field::topic, 16));
    const auto range = read_id<32, model::range_id>(
      fixed, context, segment_field::range);
    if (!range) return codec::failure(range.error());
    if (*range != expected.range())
        return codec::failure(
          at(errc::wrong_context, context, segment_field::range, 32));
    const auto segment = read_id<48, model::segment_id>(
      fixed, context, segment_field::segment);
    if (!segment) return codec::failure(segment.error());
    if (*segment != expected.segment())
        return codec::failure(
          at(errc::wrong_context, context, segment_field::segment, 48));
    const auto generation = from_wire(
      model::segment_generation::make(load<64, std::uint64_t>(fixed)),
      context,
      segment_field::generation,
      64);
    if (!generation) return codec::failure(generation.error());
    if (*generation != expected.generation())
        return codec::failure(
          at(errc::wrong_context, context, segment_field::generation, 64));
    return {};
}

codec::result<void> check_expectation(
  const segment_block_expectation& expected, codec::field_context context) {
    if (
      auto profile = parse_storage_profile(
        static_cast<std::uint16_t>(expected.profile));
      !profile)
        return codec::failure(at(
          profile.error() == errc::unsupported_format ? errc::unsupported_format
                                                      : errc::invalid_argument,
          context,
          segment_field::storage_profile));
    const auto& location = expected.location;
    if (expected.data_start.value() == 0 || !location.alignment().aligned(expected.data_start)
        || location.position() < expected.data_start
        || expected.batch.topic != location.segment().topic()
        || expected.batch.range != location.segment().range()
        || (expected.batch.original_binding
            && (expected.batch.original_binding->topic() != expected.batch.topic
                || expected.batch.original_binding->range() != expected.batch.range)))
        return codec::failure(at(errc::invalid_argument, context));
    return {};
}

// The certified end a writer can stamp: an alignment boundary from the data
// start, which claims nothing, to the object's own position.
bool certified_in_domain(
  runtime::file_position value,
  runtime::file_position data_start,
  const segment_write_context& location) noexcept {
    return data_start <= value && value <= location.position()
           && location.alignment().aligned(value);
}

codec::result<segment_block_stamps> read_stamps(
  const std::array<char, segment_block_fixed_bytes.value()>& fixed,
  const segment_block_expectation& expected,
  codec::field_context context) {
    const runtime::wall_time append{load<112, std::int64_t>(fixed)};
    if (append.unix_nanoseconds() < 1)
        return codec::failure(
          at(errc::malformed_data, context, segment_field::append_time, 112));
    const runtime::file_position certified{load<128, std::uint64_t>(fixed)};
    if (!certified_in_domain(certified, expected.data_start, expected.location))
        return codec::failure(
          at(errc::malformed_data, context, segment_field::certified_end, 128));
    return segment_block_stamps{append, certified};
}

struct header_reader final {
    segment_header expected;
    std::uint64_t start;
    seastar::future<codec::result<decoded_segment_header>> operator()(
      fragmented_buffer_parser& input,
      codec::field_context context,
      codec::input_boundary,
      codec::decode_budget,
      codec::cooperative_work& work) {
        std::array<char, 96> fixed{};
        if (
          auto read = co_await detail::read_fixed(input, fixed, work, context);
          !read)
            co_return codec::failure(read.error());
        const auto anchor = at(errc::success, context);
        if (
          auto ready = co_await work.admit(
            byte_count{512}, item_count{32}, anchor);
          !ready)
            co_return codec::failure(ready.error());
        if (auto ready = work.poll(anchor); !ready)
            co_return codec::failure(ready.error());
        if (
          auto identity = check_context(fixed, expected.context(), context);
          !identity)
            co_return codec::failure(identity.error());
        const auto profile = from_wire(
          parse_storage_profile(load<80, std::uint16_t>(fixed)),
          context,
          segment_field::storage_profile,
          80);
        if (!profile) co_return codec::failure(profile.error());
        if (*profile != expected.profile())
            co_return codec::failure(at(
              errc::wrong_context,
              context,
              segment_field::storage_profile,
              80));
        const auto record_profile = load<82, std::uint16_t>(fixed);
        if (record_profile != 1)
            co_return codec::failure(at(
              record_profile == 0 ? errc::malformed_data
                                  : errc::unsupported_format,
              context,
              segment_field::record_profile,
              82));
        const auto alignment = from_wire(
          storage_alignment::make(byte_count{load<84, std::uint32_t>(fixed)}),
          context,
          segment_field::alignment,
          84);
        if (!alignment) co_return codec::failure(alignment.error());
        if (*alignment != expected.alignment())
            co_return codec::failure(
              at(errc::wrong_context, context, segment_field::alignment, 84));
        if (load<92, std::uint32_t>(fixed) != 0)
            co_return codec::failure(
              at(errc::malformed_data, context, segment_field::reserved, 92));
        if (load<72, std::uint64_t>(fixed) != 0)
            co_return codec::failure(
              at(errc::malformed_data, context, segment_field::reserved, 72));
        const auto layout = from_wire(
          aligned_envelope_layout::make(
            {byte_count{context.origin - start},
             segment_header_fixed_bytes,
             {}},
            *alignment,
            work.policy(),
            header_limits),
          context,
          segment_field::padding,
          88);
        if (!layout) co_return codec::failure(layout.error());
        if (
          load<88, std::uint32_t>(fixed) != layout->padding_bytes().value()
          || input.total_bytes() != layout->body_bytes())
            co_return codec::failure(
              at(errc::malformed_data, context, segment_field::padding, 88));
        auto padding_context = context;
        padding_context.field = static_cast<std::uint16_t>(
          segment_field::padding);
        if (
          auto padding = co_await detail::read_padding(
            input, layout->padding_bytes(), work, padding_context);
          !padding)
            co_return codec::failure(padding.error());
        if (auto ready = work.poll(anchor); !ready)
            co_return codec::failure(ready.error());
        co_return decoded_segment_header{expected, layout->at({}).value()};
    }
};
} // namespace

namespace detail {
class segment_codec final {
public:
    static complete_block_descriptor describe(
      segment_context context,
      model::segment_relative_span physical,
      model::file_byte_span bytes,
      assigned_batch_info child,
      segment_block_stamps stamps) noexcept {
        return complete_block_descriptor{
          context, physical, bytes, child, stamps};
    }
    static segment_block pair(
      fragmented_buffer bytes,
      complete_block_descriptor descriptor,
      segment_block_expectation placement,
      codec::limits validated) noexcept {
        return segment_block{
          std::move(bytes), descriptor, std::move(placement), validated};
    }
};
} // namespace detail

result<fragmented_buffer> segment_block::child() const {
    const auto read = [this](std::size_t offset, std::span<char> output) {
        std::size_t at = 0, copied = 0;
        for (auto fragment : bytes_) {
            if (copied == output.size()) break;
            const auto end = at + fragment.size();
            if (end > offset + copied) {
                const auto from = offset + copied - at;
                const auto count = std::min(
                  fragment.size() - from, output.size() - copied);
                std::copy_n(
                  fragment.data() + from, count, output.data() + copied);
                copied += count;
            }
            at = end;
        }
        return copied == output.size();
    };
    std::array<char, codec::envelope_prefix_bytes> prefix{};
    std::array<char, 4> length{};
    if (!read(0, prefix)) return failure(errc::invariant_violation);
    const auto header = load<10, std::uint16_t>(prefix);
    if (!read(header + 136U, length)) return failure(errc::invariant_violation);
    return bytes_.share(
      byte_count{header + segment_block_fixed_bytes.value()},
      byte_count{load<0, std::uint32_t>(length)});
}

result<segment_header> segment_header::make(
  segment_context context,
  storage_alignment alignment,
  storage_profile profile) noexcept {
    if (
      auto valid = parse_storage_profile(static_cast<std::uint16_t>(profile));
      !valid)
        return failure(valid.error());
    return segment_header{context, alignment, profile};
}

result<void> validate_initial_append(
  const encoded_assigned_batch& batch,
  const segment_write_context& current) noexcept {
    if (batch.bytes().empty()) return failure(errc::invalid_argument);
    const auto info = batch.info();
    const auto original = info.context.submitted();
    const auto binding = original.binding();
    if (
      info.context.retained_count().value()
      != original.original_count().value())
        return failure(errc::invalid_argument);
    if (
      binding.topic() != current.segment().topic()
      || binding.range() != current.segment().range()
      || binding.segment() != current.segment().segment()
      || binding.generation() != current.segment().generation())
        return failure(errc::wrong_context);
    return {};
}

result<runtime::file_position> segment_data_start(
  storage_alignment alignment, const codec::limits& policy) noexcept {
    const auto layout = header_layout(alignment, policy);
    if (!layout) return failure(layout.error());
    return runtime::file_position{layout->encoded_bytes().value()};
}

seastar::future<codec::result<fragmented_buffer>> encode_segment_header(
  segment_header header,
  codec::cooperative_work& work,
  byte_count remaining,
  kwaque::bytes::allocation_charge_fn charge,
  codec::field_context context) {
    context.family = static_cast<std::uint16_t>(
      codec::format_family::segment_header);
    const auto anchor = at(errc::success, context);
    if (
      auto ready = co_await work.admit(byte_count{512}, item_count{32}, anchor);
      !ready)
        co_return codec::failure(ready.error());
    if (auto ready = work.poll(anchor); !ready)
        co_return codec::failure(ready.error());
    const auto layout = header_layout(header.alignment(), work.policy());
    if (!layout)
        co_return codec::failure(
          codec::detail::allocation_cost_error(
            layout.error(), context, context.origin));
    if (
      layout->encoded_bytes().value()
      > std::numeric_limits<std::uint64_t>::max() - context.origin)
        co_return codec::failure(at(errc::invalid_argument, context));
    std::array<char, 96> fixed{};
    write_context(fixed, header.context());
    store<80>(fixed, static_cast<std::uint16_t>(header.profile()));
    store<82>(fixed, std::uint16_t{1});
    store<84>(
      fixed, static_cast<std::uint32_t>(header.alignment().bytes().value()));
    store<88>(
      fixed, static_cast<std::uint32_t>(layout->padding_bytes().value()));
    auto output = co_await detail::encode_padded(
      fixed,
      std::nullopt,
      *layout,
      codec::format_family::segment_header,
      work,
      remaining,
      charge,
      context);
    if (!output) co_return codec::failure(output.error());
    if (auto ready = work.poll(anchor); !ready) {
        co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
        output = fragmented_buffer{};
        co_return codec::failure(ready.error());
    }
    co_return std::move(*output);
}

seastar::future<codec::result<decoded_segment_header>> decode_segment_header(
  fragmented_buffer_parser& input,
  segment_header expected,
  runtime::file_position position,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    context.family = static_cast<std::uint16_t>(
      codec::format_family::segment_header);
    const auto start = codec::detail::integer_read_start(
      input, context, boundary);
    const auto fail = [](codec::error error) {
        return seastar::make_ready_future<
          codec::result<decoded_segment_header>>(codec::failure(error));
    };
    if (!start) return fail(start.error());
    if (auto ready = work.poll(at(errc::success, context)); !ready)
        return fail(ready.error());
    if (position.value() != 0)
        return fail(
          at(errc::wrong_context, context, segment_field::block_position));
    return codec::decode_envelope<decoded_segment_header>(
      input,
      codec::format_family::segment_header,
      header_limits,
      memory,
      work,
      header_reader{expected, *start},
      context,
      boundary);
}

namespace {
// The one reader of a block's body: its fixed part against where the block
// lies, its child by its own checksums and fixed facts
// (model::check_assigned_batch()), and each fact the block states of the child
// against the child. Nothing is retained.
struct block_reader final {
    segment_block_expectation expected;
    std::uint64_t start;
    seastar::future<codec::result<checked_segment_block>> operator()(
      fragmented_buffer_parser& input,
      codec::field_context context,
      codec::input_boundary,
      codec::decode_budget memory,
      codec::cooperative_work& work,
      codec::verified_body_sum sum) {
        const auto anchor = at(errc::success, context);
        std::array<char, segment_block_fixed_bytes.value()> fixed{};
        if (
          auto read = co_await detail::read_fixed(input, fixed, work, context);
          !read)
            co_return codec::failure(read.error());
        if (
          auto ready = co_await work.admit(
            byte_count{1_KiB}, item_count{64}, anchor);
          !ready)
            co_return codec::failure(ready.error());
        if (auto ready = work.poll(anchor); !ready)
            co_return codec::failure(ready.error());
        const auto& location = expected.location;
        if (
          auto identity = check_context(fixed, location.segment(), context);
          !identity)
            co_return codec::failure(identity.error());
        if (load<72, std::uint64_t>(fixed) != location.position().value())
            co_return codec::failure(at(
              errc::wrong_context, context, segment_field::block_position, 72));
        if (load<80, std::uint64_t>(fixed) != location.physical_begin().value())
            co_return codec::failure(at(
              errc::wrong_context, context, segment_field::physical_begin, 80));
        const auto stamps = read_stamps(fixed, expected, context);
        if (!stamps) co_return codec::failure(stamps.error());
        const byte_count child_bytes{load<136, std::uint32_t>(fixed)};
        if (child_bytes.value() == 0)
            co_return codec::failure(at(
              errc::malformed_data,
              context,
              segment_field::assigned_bytes,
              136));
        const byte_count header_bytes{context.origin - start};
        const auto layout = from_wire(
          aligned_envelope_layout::make(
            {header_bytes, segment_block_fixed_bytes, child_bytes},
            location.position(),
            envelope_placement::continues,
            location.alignment(),
            work.policy(),
            block_limits(work.policy())),
          context,
          segment_field::assigned_bytes,
          136);
        if (!layout) co_return codec::failure(layout.error());
        // A block never pads: its child ends it.
        if (
          layout->body_bytes() != input.total_bytes()
          || load<140, std::uint32_t>(fixed) != 0)
            co_return codec::failure(
              at(errc::malformed_data, context, segment_field::padding, 140));
        const auto extent = from_wire(
          layout->at(location.position()),
          context,
          segment_field::block_position,
          72);
        if (!extent) co_return codec::failure(extent.error());
        codec::crc32c before;
        before.extend(fixed);
        const auto child = co_await model::check_assigned_batch(
          input,
          child_bytes,
          expected.batch,
          {before.value(), sum, {}},
          memory,
          work,
          {context.origin,
           static_cast<std::uint16_t>(codec::format_family::assigned_batch),
           static_cast<std::uint16_t>(segment_field::assigned_batch)});
        if (!child) co_return codec::failure(child.error());
        const auto physical = from_wire(
          model::segment_relative_span::from_count(
            location.physical_begin(),
            model::segment_record_count{
              child->context.retained_count().value()}),
          context,
          segment_field::physical_end,
          88);
        if (!physical) co_return codec::failure(physical.error());
        if (load<88, std::uint64_t>(fixed) != physical->end().value())
            co_return codec::failure(at(
              errc::malformed_data, context, segment_field::physical_end, 88));
        const auto logical = child->context.logical_span();
        if (load<96, std::uint64_t>(fixed) != logical.begin().value())
            co_return codec::failure(at(
              errc::malformed_data, context, segment_field::logical_begin, 96));
        if (load<104, std::uint64_t>(fixed) != logical.end().value())
            co_return codec::failure(at(
              errc::malformed_data, context, segment_field::logical_end, 104));
        if (auto ready = work.poll(anchor); !ready)
            co_return codec::failure(ready.error());
        co_return checked_segment_block{
          detail::segment_codec::describe(
            location.segment(),
            *physical,
            *extent,
            read_back_info(
              *child, runtime::wall_time{load<120, std::int64_t>(fixed)}),
            *stamps),
          byte_count{header_bytes.value() + segment_block_fixed_bytes.value()},
          child_bytes};
    }
};
// Checks the block at `input`'s position and advances past it; a refusal leaves
// it where it was.
seastar::future<codec::result<checked_segment_block>> read_one_block(
  fragmented_buffer_parser& input,
  segment_block_expectation expected,
  std::uint64_t start,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    return codec::decode_envelope<checked_segment_block>(
      input,
      codec::format_family::segment_batch_block,
      block_limits(work.policy()),
      memory,
      work,
      block_reader{std::move(expected), start},
      context,
      boundary);
}

// Reads the segment, its claimed position and stamps; the rest is undecoded.
struct stamp_reader final {
    segment_context segment;
    storage_alignment alignment;
    runtime::file_position data_start;
    runtime::file_position position;
    seastar::future<codec::result<segment_block_stamps>> operator()(
      fragmented_buffer_parser& input,
      codec::field_context context,
      codec::input_boundary,
      codec::decode_budget,
      codec::cooperative_work& work) {
        std::array<char, segment_block_fixed_bytes.value()> fixed{};
        if (
          auto read = co_await detail::read_fixed(input, fixed, work, context);
          !read)
            co_return codec::failure(read.error());
        if (auto identity = check_context(fixed, segment, context); !identity)
            co_return codec::failure(identity.error());
        if (load<72, std::uint64_t>(fixed) != position.value())
            co_return codec::failure(at(
              errc::wrong_context, context, segment_field::block_position, 72));
        const runtime::wall_time append{load<112, std::int64_t>(fixed)};
        const runtime::file_position certified{load<128, std::uint64_t>(fixed)};
        if (append.unix_nanoseconds() < 1)
            co_return codec::failure(at(
              errc::malformed_data, context, segment_field::append_time, 112));
        if (
          certified < data_start || position < certified
          || !alignment.aligned(certified))
            co_return codec::failure(at(
              errc::malformed_data,
              context,
              segment_field::certified_end,
              128));
        if (
          auto skipped = input.skip(
            byte_count{
              input.total_bytes().value() - input.bytes_consumed().value()});
          !skipped)
            co_return codec::failure(
              at(errc::malformed_data, context, segment_field::assigned_batch));
        co_return segment_block_stamps{append, certified};
    }
};
} // namespace

seastar::future<codec::result<segment_block>> encode_segment_block(
  encoded_assigned_batch&& source,
  segment_block_expectation expected,
  segment_block_stamps stamps,
  codec::cooperative_work& work,
  byte_count remaining,
  kwaque::bytes::allocation_charge_fn charge,
  codec::field_context context) {
    std::optional<encoded_assigned_batch> child{
      std::in_place, std::move(source)};
    context.family = static_cast<std::uint16_t>(
      codec::format_family::segment_batch_block);
    const auto anchor = at(errc::success, context);
    std::optional<codec::result<fragmented_buffer>> encoded;
    std::optional<complete_block_descriptor> descriptor;
    std::optional<codec::error> failed;
    std::exception_ptr exception;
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
            if (auto valid = check_expectation(expected, context); !valid) {
                failed = valid.error();
                break;
            }
            if (
              stamps.append_time.unix_nanoseconds() < 1
              || !certified_in_domain(
                stamps.certified_end, expected.data_start, expected.location)) {
                failed = at(errc::invalid_argument, context);
                break;
            }
            const auto layout = aligned_envelope_layout::make(
              {byte_count{codec::envelope_prefix_bytes},
               segment_block_fixed_bytes,
               child->bytes().size()},
              expected.location.position(),
              envelope_placement::continues,
              expected.location.alignment(),
              work.policy(),
              block_limits(work.policy()));
            if (!layout) {
                failed = codec::detail::allocation_cost_error(
                  layout.error(), context, context.origin);
                break;
            }
            if (
              layout->encoded_bytes().value()
              > std::numeric_limits<std::uint64_t>::max() - context.origin) {
                failed = at(errc::invalid_argument, context);
                break;
            }
            const auto extent = layout->at(expected.location.position());
            if (!extent) {
                failed = codec::detail::allocation_cost_error(
                  extent.error(), context, context.origin);
                break;
            }
            const auto info = child->info();
            const auto physical = model::segment_relative_span::from_count(
              expected.location.physical_begin(),
              model::segment_record_count{
                info.context.retained_count().value()});
            if (!physical) {
                failed = at(
                  errc::out_of_range, context, segment_field::physical_end);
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
                + segment_block_fixed_bytes.value(),
              static_cast<std::uint16_t>(codec::format_family::assigned_batch),
              static_cast<std::uint16_t>(segment_field::assigned_batch)};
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
            std::array<char, segment_block_fixed_bytes.value()> fixed{};
            write_context(fixed, expected.location.segment());
            store<72>(fixed, expected.location.position().value());
            store<80>(fixed, physical->begin().value());
            store<88>(fixed, physical->end().value());
            store<96>(fixed, info.context.logical_span().begin().value());
            store<104>(fixed, info.context.logical_span().end().value());
            store<112>(fixed, stamps.append_time.unix_nanoseconds());
            store<120>(fixed, info.max_record_time.unix_nanoseconds());
            store<128>(fixed, stamps.certified_end.value());
            store<136>(
              fixed, static_cast<std::uint32_t>(child->bytes().size().value()));
            store<140>(
              fixed,
              static_cast<std::uint32_t>(layout->padding_bytes().value()));
            encoded.emplace(
              co_await detail::encode_padded(
                fixed,
                std::move(child),
                *layout,
                codec::format_family::segment_batch_block,
                work,
                remaining,
                charge,
                context));
            if (!encoded->has_value()) {
                failed = encoded->error();
                break;
            }
            descriptor.emplace(
              detail::segment_codec::describe(
                expected.location.segment(), *physical, *extent, info, stamps));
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
        encoded.reset();
        if (exception) std::rethrow_exception(exception);
        co_return codec::failure(*failed);
    }
    KWAQUE_INVARIANT(
      invariant_id{"KQ-SEGMENT-BLOCK-ENCODE"},
      encoded && encoded->has_value() && descriptor,
      "block encoding completed without an owning pair");
    co_return detail::segment_codec::pair(
      std::move(**encoded), *descriptor, expected, work.policy());
}

seastar::future<codec::result<decoded_segment_block>> decode_segment_block(
  fragmented_buffer_parser& input,
  segment_block_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    context.family = static_cast<std::uint16_t>(
      codec::format_family::segment_batch_block);
    const auto start = codec::detail::integer_read_start(
      input, context, boundary);
    if (!start) co_return codec::failure(start.error());
    const auto anchor = at(errc::success, context);
    if (auto ready = work.poll(anchor); !ready)
        co_return codec::failure(ready.error());
    if (auto valid = check_expectation(expected, context); !valid)
        co_return codec::failure(valid.error());
    const auto depth = input.checkpoint_depth();
    if (auto marked = input.push_checkpoint(); !marked)
        co_return codec::failure(
          codec::detail::allocation_cost_error(
            marked.error(), context, *start));
    std::optional<codec::result<checked_segment_block>> read;
    byte_count length;
    {
        // Validate once, then rewind to retain the exact verified envelope.
        codec::detail::parser_transaction_guard rewind{input, depth};
        const auto initial = input.bytes_consumed();
        read.emplace(
          co_await read_one_block(
            input, expected, *start, memory, work, context, boundary));
        length = *input.bytes_consumed().checked_sub(initial);
    }
    if (!read->has_value()) co_return codec::failure(read->error());
    if (auto ready = co_await work.checkpoint(anchor); !ready)
        co_return codec::failure(ready.error());
    if (auto ready = work.poll(anchor); !ready)
        co_return codec::failure(ready.error());
    const auto remaining = codec::detail::admit_envelope_child(
      input, length, length, memory, work.policy(), context);
    if (!remaining) co_return codec::failure(remaining.error());
    auto bytes = input.peek_buffer(length);
    if (!bytes)
        co_return codec::failure(
          codec::detail::allocation_cost_error(bytes.error(), context, *start));
    const auto cost = bytes->allocation_cost(memory.charge);
    KWAQUE_INVARIANT(
      invariant_id{"KQ-SEGMENT-BLOCK-RETAINED"},
      cost.has_value(),
      "validated block alias has no allocation cost");
    const auto retained = codec::detail::consume_decode_budget(
      work.policy(), memory, {}, cost->descriptors, context, *start);
    KWAQUE_INVARIANT(
      invariant_id{"KQ-SEGMENT-BLOCK-RETAINED"},
      retained.has_value(),
      "block alias exceeds admitted metadata");
    // No await separates alias creation, the final abort poll and advancement.
    if (auto ready = work.poll(anchor); !ready) {
        co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
        bytes = fragmented_buffer{};
        co_return codec::failure(ready.error());
    }
    const auto advanced = input.skip(length);
    KWAQUE_INVARIANT(
      invariant_id{"KQ-SEGMENT-BLOCK-COMMIT"},
      advanced.has_value(),
      "validated block could not advance");
    co_return decoded_segment_block{
      detail::segment_codec::pair(
        std::move(*bytes), (*read)->descriptor, expected, work.policy()),
      *retained};
}

seastar::future<codec::result<checked_segment_block>> check_segment_block(
  fragmented_buffer_parser& input,
  segment_block_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    context.family = static_cast<std::uint16_t>(
      codec::format_family::segment_batch_block);
    const auto start = codec::detail::integer_read_start(
      input, context, boundary);
    if (!start) co_return codec::failure(start.error());
    if (auto ready = work.poll(at(errc::success, context)); !ready)
        co_return codec::failure(ready.error());
    if (auto valid = check_expectation(expected, context); !valid)
        co_return codec::failure(valid.error());
    co_return co_await read_one_block(
      input, std::move(expected), *start, memory, work, context, boundary);
}
seastar::future<codec::result<segment_block_stamps>> peek_segment_block_stamps(
  fragmented_buffer_parser& input,
  segment_context segment,
  storage_alignment alignment,
  runtime::file_position data_start,
  runtime::file_position position,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    context.family = static_cast<std::uint16_t>(
      codec::format_family::segment_batch_block);
    return codec::decode_envelope<segment_block_stamps>(
      input,
      codec::format_family::segment_batch_block,
      block_limits(work.policy()),
      memory,
      work,
      stamp_reader{segment, alignment, data_start, position},
      context,
      boundary);
}

} // namespace kwaque::storage
