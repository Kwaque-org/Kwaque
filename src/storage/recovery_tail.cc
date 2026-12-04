#include "src/storage/recovery_tail.h"

#include "src/codec/xxh3.h"
#include "src/storage/page_internal.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/deleter.hh>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <span>
#include <string_view>
#include <utility>

namespace kwaque::storage::detail {

runtime::result<void> hold_more(
  std::optional<workload_reservation>& held,
  workload_budget& budget,
  byte_count bytes) {
    auto more = budget.try_reserve(bytes);
    if (!more) return runtime::failure(more.error());
    if (!held) {
        held.emplace(std::move(*more));
        return {};
    }
    return held->adopt(std::move(*more));
}

bool recovered_layout_failure(errc code) noexcept {
    switch (code) {
    case errc::wrong_context:
    case errc::malformed_data:
    case errc::out_of_range:
    case errc::truncated_data:
    case errc::corrupt_data:
        return true;
    default:
        return false;
    }
}

namespace {
// An identity's fields, packed in order into one buffer and hashed by one
// call, where a hasher updated field by field pays a call a field; a
// PREPARE's identity is taken twice, for its record and in its tail walk.
// Every field is fixed-width: 16-byte ids and digests, 8-byte integers.
class identity_fields final {
public:
    identity_fields() noexcept {
        std::memcpy(bytes_.data(), domain.data(), domain.size());
        used_ = domain.size();
    }
    void add(std::span<const std::uint8_t, 16> bytes) noexcept {
        std::memcpy(bytes_.data() + used_, bytes.data(), bytes.size());
        used_ += bytes.size();
    }
    void add(const codec::content_digest& digest) noexcept {
        std::memcpy(bytes_.data() + used_, digest.data(), digest.size());
        used_ += digest.size();
    }
    void add(std::uint64_t value) noexcept {
        for (std::size_t i = 0; i < 8; ++i)
            bytes_[used_ + i] = static_cast<unsigned char>(value >> (8U * i));
        used_ += 8;
    }
    void add(const segment_context& segment) noexcept {
        const auto cluster = segment.cluster();
        const auto topic = segment.topic();
        const auto range = segment.range();
        const auto id = segment.segment();
        add(cluster.bytes());
        add(topic.bytes());
        add(range.bytes());
        add(id.bytes());
        add(segment.generation().value());
    }
    [[nodiscard]] codec::content_digest digest() const noexcept {
        return codec::xxh3_128(bytes_.data(), used_);
    }

private:
    static constexpr std::string_view domain{"KQ/RECOVERY-IDENTITY/1"};
    // The domain, the segment (four ids and a generation) and the fields
    // identity_digest() adds after it: 262 bytes.
    std::array<unsigned char, 262> bytes_{};
    std::size_t used_{0};
};

// Every field compare_recovery_copies compares, in its order, after the
// recovery identities' domain.
codec::immutable_object_digest identity_digest(
  const segment_context& segment,
  runtime::file_position position,
  model::segment_relative_end physical,
  const model::batch_id& id,
  const model::producer_stream_binding& binding,
  const segment_block_stamps& stamps,
  runtime::wall_time max_record,
  byte_count child_bytes,
  codec::immutable_object_digest child) noexcept {
    identity_fields fields;
    fields.add(segment);
    fields.add(position.value());
    fields.add(physical.value());
    const auto producer = id.producer();
    fields.add(producer.bytes());
    fields.add(id.epoch().value());
    fields.add(id.stream().value());
    fields.add(id.sequence().value());
    const auto topic = binding.topic();
    const auto range = binding.range();
    fields.add(topic.bytes());
    fields.add(range.bytes());
    fields.add(binding.routing_epoch().value());
    const auto owner = binding.segment();
    fields.add(owner.bytes());
    fields.add(binding.generation().value());
    fields.add(
      static_cast<std::uint64_t>(stamps.append_time.unix_nanoseconds()));
    fields.add(stamps.certified_end.value());
    fields.add(static_cast<std::uint64_t>(max_record.unix_nanoseconds()));
    fields.add(child_bytes.value());
    fields.add(child.bytes());
    return codec::immutable_object_digest{fields.digest()};
}
} // namespace

codec::immutable_object_digest
recovery_identity_digest(const recovery_copy_identity& prepare) noexcept {
    return identity_digest(
      prepare.target.segment(),
      prepare.target.position(),
      prepare.target.physical_begin(),
      prepare.id,
      prepare.binding,
      prepare.stamps,
      prepare.max_record_time,
      prepare.child_bytes,
      prepare.child);
}

seastar::future<runtime::result<bool>> recovery_identity_matches(
  codec::immutable_object_digest identity,
  const segment_block& block,
  codec::cooperative_work& work) {
    auto child = block.child();
    if (!child)
        co_return runtime::failure(path_error(
          to_errc(child.error()).value_or(errc::invariant_violation)));
    auto digest = co_await hash_exact(*child, work, {});
    if (!digest) co_return runtime::failure(path_error(digest.error().code()));
    const auto descriptor = block.descriptor();
    const auto placed = descriptor.coverage();
    const auto info = descriptor.batch();
    const auto data = info.context.submitted();
    co_return identity_digest(
      descriptor.context(),
      placed.bytes().begin(),
      placed.physical().begin(),
      data.id(),
      data.binding(),
      descriptor.stamps(),
      info.max_record_time,
      child->size(),
      *digest)
      == identity;
}

runtime::result<recovery_copy_difference>
named_difference(const wal_prepare& prepare, const segment_block& block) {
    auto difference = compare_recovery_copies(prepare, block);
    if (!difference)
        return runtime::failure(path_error(
          to_errc(difference.error()).value_or(errc::invariant_violation)));
    if (*difference == recovery_copy_difference::none)
        return runtime::failure(path_error(errc::invariant_violation));
    return *difference;
}

byte_count recovery_write_size(
  storage_alignment alignment,
  byte_count limit,
  std::uint64_t extent) noexcept {
    const auto unit = alignment.bytes().value();
    const auto most = limit.value();
    const auto wanted = extent >= most
                          ? most
                          : std::bit_ceil(std::max<std::uint64_t>(extent, 1));
    return byte_count{std::max(unit, std::min(most, wanted))};
}

runtime::result<byte_count> recovery_run_writer::file_staging(
  workload_budget& budget,
  runtime::file& file,
  storage_alignment alignment,
  byte_count write_bytes) {
    // The largest chargeable allocation bounds the runtime's staging, as a
    // segment writer's writable handle does.
    const auto cap = largest_chargeable(budget, alignment.bytes());
    if (!cap) return runtime::failure(cap.error());
    if (auto limited = file.limit_write_allocation(*cap); !limited)
        return runtime::failure(limited.error());
    const auto geometry = file.geometry();
    if (!geometry) return runtime::failure(geometry.error());
    const auto staging = geometry->write_buffers(
      runtime::file_position{0}, write_bytes);
    if (staging.allocations == 0) return byte_count{};
    const auto staged = budget.allocation_charge(staging.allocation_bytes);
    if (!staged) return runtime::failure(path_error(errc::out_of_range));
    return byte_count{std::uint64_t{staging.allocations} * staged->value()};
}

runtime::result<recovery_run_writer> recovery_run_writer::make(
  workload_budget& budget,
  storage_alignment alignment,
  byte_count write_bytes,
  byte_count staging) {
    const auto unit = alignment.bytes().value();
    if (
      !std::has_single_bit(write_bytes.value()) || write_bytes.value() < unit
      || write_bytes > runtime::maximum_file_io_bytes)
        return runtime::failure(path_error(errc::invalid_argument));
    // Fragments of the largest chargeable allocation.
    const auto cap = largest_chargeable(budget, alignment.bytes());
    if (!cap) return runtime::failure(cap.error());
    const auto fragment = std::min(cap->value(), write_bytes.value());
    const auto count = write_bytes.value() / fragment;
    const auto each = budget.allocation_charge(byte_count{fragment});
    const auto listed = budget.allocation_charge(
      byte_count{count * bytes::fragmented_buffer::fragment_descriptor_size()});
    const auto control = budget.allocation_charge(
      byte_count{sizeof(seastar::free_deleter_impl)});
    // One read of the surviving bytes of a unit: its aligned backing, its
    // list and its share control.
    const auto read = budget.allocation_charge(byte_count{unit});
    const auto read_list = budget.allocation_charge(
      byte_count{bytes::fragmented_buffer::fragment_descriptor_size()});
    if (!each || !listed || !control || !read || !read_list)
        return runtime::failure(path_error(errc::out_of_range));
    const std::uint64_t total = count * (each->value() + control->value())
                                + 2 * listed->value() + read->value()
                                + read_list->value() + control->value()
                                + staging.value();
    auto held = budget.try_reserve(byte_count{total});
    if (!held) return runtime::failure(held.error());
    return recovery_run_writer{
      std::move(*held), write_bytes.value(), fragment, unit, staging};
}

runtime::result<void> recovery_run_writer::fresh() {
    const auto count = write_bytes_ / fragment_;
    bytes_ = bytes::fragmented_buffer_builder{
      {.initial_fragment_bytes = byte_count{fragment_},
       .max_fragment_bytes = byte_count{fragment_},
       .max_total_bytes = byte_count{write_bytes_},
       .max_retained_bytes = byte_count{write_bytes_},
       .max_fragments = static_cast<std::size_t>(count)}};
    try {
        if (
          auto reserved = bytes_.reserve_fragments(item_count{count});
          !reserved)
            return runtime::failure(path_error(errc::resource_exhausted));
    } catch (const std::bad_alloc&) {
        return runtime::failure(path_error(errc::resource_exhausted));
    }
    return {};
}

runtime::result<void> recovery_run_writer::start(runtime::file_position at) {
    if (begin_ && end_ == at.value()) return {};
    if (begin_) return runtime::failure(path_error(errc::invariant_violation));
    if (at.value() % unit_ != 0)
        return runtime::failure(path_error(errc::invariant_violation));
    if (auto made = fresh(); !made) return made;
    begin_ = at;
    end_ = owed_ = at.value();
    return {};
}

seastar::future<runtime::result<void>> write_whole(
  runtime::file& file,
  runtime::file_position at,
  bytes::fragmented_buffer data) {
    const auto length = data.size();
    auto written = co_await file.write(at, std::move(data));
    if (!written) co_return runtime::failure(written.error());
    if (*written != length)
        co_return runtime::failure(path_error(errc::io_failure));
    co_return runtime::result<void>{};
}

seastar::future<runtime::result<bytes::fragmented_buffer>> read_surviving(
  runtime::file& file, runtime::file_position at, byte_count length) {
    auto size = co_await file.size();
    if (!size) co_return runtime::failure(size.error());
    const auto have = std::clamp(
      *size, at.value(), at.value() + length.value());
    if (have == at.value()) co_return bytes::fragmented_buffer{};
    auto read = co_await file.read(at, byte_count{have - at.value()});
    if (!read) co_return runtime::failure(read.error());
    auto data = std::move(*read).take_data();
    if (data.size().value() != have - at.value())
        co_return runtime::failure(path_error(errc::truncated_data));
    co_return data;
}

void recovery_run_writer::drop() noexcept {
    bytes_ = bytes::fragmented_buffer_builder{};
    begin_.reset();
    end_ = owed_ = 0;
}

runtime::result<std::uint64_t>
recovery_held_price(const workload_budget& budget, byte_count child) {
    const auto size = child.value();
    if (size == 0)
        return runtime::failure(path_error(errc::invariant_violation));
    const auto count = (size + recovery_held_fragment - 1)
                       / recovery_held_fragment;
    const auto each = budget.allocation_charge(
      byte_count{std::min(size, recovery_held_fragment)});
    const auto listed = budget.allocation_charge(
      byte_count{count * bytes::fragmented_buffer::fragment_descriptor_size()});
    const auto control = budget.allocation_charge(
      byte_count{sizeof(seastar::free_deleter_impl)});
    if (!each || !listed || !control)
        return runtime::failure(path_error(errc::out_of_range));
    return count * (each->value() + control->value()) + listed->value();
}

} // namespace kwaque::storage::detail
