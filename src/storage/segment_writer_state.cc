#include "src/storage/segment_writer_state.h"

#include "src/base/units.h"
#include "src/model/batch_codec.h"
#include "src/model/record_codec.h"
#include "src/storage/footer_format.h"
#include "src/storage/format_internal.h"
#include "src/storage/local_paths.h"
#include "src/storage/segment_format.h"

#include <seastar/core/deleter.hh>

#include <algorithm>
#include <array>
#include <limits>

namespace kwaque::storage {
runtime::result<void> segment_admission_limits::validate() const noexcept {
    if (
      !maximum_blocks || !maximum_retry_entries || !maximum_retry_pages
      || maximum_retry_entries > maximum_object_entries
      || maximum_retry_pages > maximum_object_pages
      || metadata_bytes.value() == 0 || metadata_bytes > byte_count{1_MiB}
      || working_bytes < metadata_bytes
      || working_bytes > runtime::maximum_file_io_bytes
      || execution_bytes < byte_count{4_KiB}
      || execution_bytes > byte_count{maximum_contiguous_allocation_bytes})
        return runtime::failure(detail::path_error(errc::invalid_argument));
    return {};
}

namespace {
struct staging_allocation final {
    byte_count additional, backing;
    std::uint32_t fragments;
};
std::optional<staging_allocation> staging_cost(
  std::size_t child_fragments,
  byte_count fixed,
  aligned_envelope_layout layout,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge) {
    const auto prefix = detail::plan_padded_prefix(fixed, policy, charge);
    if (!prefix) return std::nullopt;
    const auto padding = layout.padding_bytes().value() != 0 ? 1U : 0U;
    const auto nodes = child_fragments + prefix->fragments + padding;
    if (nodes > policy.config().max_buffer_fragments.value())
        return std::nullopt;
    const auto checked =
      [&](byte_count requested) -> std::optional<byte_count> {
        if (!requested.value()) return byte_count{};
        const auto served = charge(requested);
        if (served < requested || !policy.validate_allocation(served))
            return std::nullopt;
        return served;
    };
    const auto pad = checked(layout.padding_bytes());
    const auto descriptors = checked(
      byte_count{nodes * bytes::fragmented_buffer::fragment_descriptor_size()});
    const auto single = checked(
      byte_count{bytes::fragmented_buffer::fragment_descriptor_size()});
    const auto control = checked(
      byte_count{sizeof(seastar::free_deleter_impl)});
    if (!pad || !descriptors || !single || !control) return std::nullopt;
    const byte_count backing{prefix->backing.value() + pad->value()};
    const byte_count extra{
      backing.value() + descriptors->value()
      + (prefix->fragments + padding) * (single->value() + control->value())};
    auto tail = layout.body_bytes().checked_sub(layout.padding_bytes());
    if (tail) tail = tail->checked_sub(fixed);
    if (!tail) return std::nullopt;
    const auto minimum_retained = backing.checked_add(*tail);
    const auto minimum_operation = extra.checked_add(*tail);
    // The caller owns the input. Bound only new staging here; the consuming
    // codec validates input accounting under its policy. Lookahead must not
    // rescan every fragment in every offered child.
    if (
      !minimum_operation || !minimum_retained
      || *minimum_operation > policy.config().max_operation_bytes
      || *minimum_retained > policy.config().max_retained_bytes)
        return std::nullopt;
    return staging_allocation{
      extra, backing, static_cast<std::uint32_t>(nodes)};
}

// The staging of the footer that pads the most at `alignment`: one whose
// fixed part ends a byte past a boundary pads `alignment` - 1 bytes. Laid out
// and staged as every footer is, under the footer's own cap and `policy`,
// whose body bound caps every envelope's body. None when it does not fit:
// a segment of that alignment is then refused under that policy, as one
// above the largest alignment is, since a group whose blocks end there could
// be written but never footed.
std::optional<byte_count> worst_footer_staging(
  storage_alignment alignment,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge) {
    const auto unit = alignment.bytes().value();
    const auto unpadded = codec::envelope_prefix_bytes
                          + durable_footer_fixed_bytes.value();
    const runtime::file_position worst{
      unit + (unit + 1 - unpadded % unit) % unit};
    const auto layout = aligned_envelope_layout::make(
      {byte_count{codec::envelope_prefix_bytes},
       durable_footer_fixed_bytes,
       {}},
      worst,
      envelope_placement::ends_span,
      alignment,
      policy,
      durable_footer_limits);
    if (!layout) return std::nullopt;
    const auto cost = staging_cost(
      0, durable_footer_fixed_bytes, *layout, policy, charge);
    if (!cost) return std::nullopt;
    return cost->additional;
}

std::optional<byte_count> metadata_charge(
  std::uint64_t count,
  std::size_t width,
  byte_count remaining,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge) {
    if (!count) return byte_count{};
    if (count > maximum_contiguous_allocation_bytes / width)
        return std::nullopt;
    const byte_count request{count * width};
    const auto served = charge(request);
    if (
      served < request || served > remaining
      || !policy.validate_allocation(served))
        return std::nullopt;
    return served;
}

bool object_fits_workspace(
  byte_count fixed,
  byte_count tail,
  byte_count decoded,
  aligned_envelope_layout layout,
  byte_count working,
  byte_count metadata_limit,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge) {
    auto extra = staging_cost(
      tail.value() ? 1 : 0, fixed, layout, policy, charge);
    if (!extra) return false;
    const auto nodes = extra->fragments;
    const byte_count descriptor_request{
      nodes * bytes::fragmented_buffer::fragment_descriptor_size()};
    const byte_count control_request{sizeof(seastar::free_deleter_impl)};
    const auto descriptors = charge(descriptor_request);
    const auto controls = charge(control_request);
    const auto backing = tail.value() ? charge(tail) : byte_count{};
    if (
      backing < tail || descriptors < descriptor_request
      || controls < control_request || !policy.validate_allocation(backing)
      || !policy.validate_allocation(descriptors)
      || !policy.validate_allocation(controls))
        return false;
    // encode_entries owns one tail; encode_padded overlaps its bookkeeping
    // with the final descriptors. Also cover decoded entries and two parser
    // alias sets for the existing contextual validation path.
    const byte_count retained{extra->backing.value() + backing.value()};
    const byte_count metadata{
      decoded.value() + 3 * (descriptors.value() + nodes * controls.value())};
    const byte_count needed{
      extra->additional.value() + backing.value() + decoded.value()
      + 3 * (descriptors.value() + nodes * controls.value())};
    return needed <= working && needed <= policy.config().max_operation_bytes
           && retained <= policy.config().max_retained_bytes
           && metadata
                <= std::min(metadata_limit, policy.config().max_metadata_bytes);
}

struct retry_projection final {
    std::uint32_t pages, entries_per_page;
    byte_count root, disk;
};
// Entries of one full retry page on the wire; zero when none fit.
std::uint32_t
wire_capacity_for(storage_alignment alignment, const codec::limits& policy) {
    auto capacity = retry_page_capacity(
      byte_count{codec::envelope_prefix_bytes}, alignment, policy);
    return capacity ? *capacity : 0;
}
std::optional<retry_projection> project_retries(
  std::uint64_t entries,
  storage_alignment alignment,
  segment_admission_limits limits,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge,
  byte_count working,
  std::uint32_t wire_capacity,
  detail::retry_search_start* start) {
    const auto config = policy.config();
    if (
      entries > std::min<std::uint64_t>(
        limits.maximum_retry_entries, config.max_object_entries.value()))
        return std::nullopt;
    if (!wire_capacity) return std::nullopt;
    const auto page_limit = std::min<std::uint64_t>(
      limits.maximum_retry_pages, config.max_object_pages.value());
    const auto metadata = std::min(
      limits.metadata_bytes, config.max_metadata_bytes);
    // Intersect wire capacity with the served vector allocation and root refs.
    // The page cap is at most 408 entries, so this bounded descending search
    // cannot scale with the segment's record history. A count no smaller
    // than the one `start` was left at begins below every capacity known to
    // fail it.
    const bool hinted = start != nullptr && entries >= start->entries;
    auto from = std::min(
      wire_capacity,
      static_cast<std::uint32_t>(std::max<std::uint64_t>(1, entries)));
    if (hinted) from = std::min(from, start->capacity);
    std::optional<retry_projection> found;
    // The first capacity whose page references and page memory fit.
    std::uint32_t charged = 0;
    for (auto capacity = from; capacity != 0; --capacity) {
        const auto pages = (entries + capacity - 1) / capacity;
        if (pages > page_limit) break;
        auto refs = metadata_charge(
          pages, sizeof(page_ref), metadata, policy, charge);
        if (!refs) continue;
        auto page_memory = metadata_charge(
          std::min<std::uint64_t>(entries, capacity),
          sizeof(completed_retry),
          byte_count{metadata.value() - refs->value()},
          policy,
          charge);
        if (!page_memory) continue;
        if (charged == 0) charged = capacity;
        auto root = aligned_envelope_layout::make(
          {byte_count{codec::envelope_prefix_bytes},
           sealed_footer_fixed_bytes,
           byte_count{pages * page_ref_wire_bytes.value()}},
          alignment,
          policy,
          {config.max_page_bytes, config.max_page_bytes});
        if (!root) break;
        if (!object_fits_workspace(
              sealed_footer_fixed_bytes,
              byte_count{pages * page_ref_wire_bytes.value()},
              *refs,
              *root,
              working,
              metadata,
              policy,
              charge))
            continue;
        const auto full_pages = entries / capacity;
        const auto tail_entries = entries % capacity;
        auto full = aligned_envelope_layout::make(
          {byte_count{codec::envelope_prefix_bytes},
           retry_page_fixed_bytes,
           byte_count{capacity * completed_retry_wire_bytes.value()}},
          alignment,
          policy,
          {config.max_page_bytes, config.max_page_bytes});
        if (!full) break;
        if (
          entries
          && !object_fits_workspace(
            retry_page_fixed_bytes,
            byte_count{capacity * completed_retry_wire_bytes.value()},
            page_memory->checked_add(*refs).value(),
            *full,
            working,
            metadata,
            policy,
            charge))
            continue;
        auto disk = byte_count{full_pages * full->encoded_bytes().value()};
        if (tail_entries) {
            auto tail = aligned_envelope_layout::make(
              {byte_count{codec::envelope_prefix_bytes},
               retry_page_fixed_bytes,
               byte_count{tail_entries * completed_retry_wire_bytes.value()}},
              alignment,
              policy,
              {config.max_page_bytes, config.max_page_bytes});
            if (!tail) break;
            const auto tail_metadata = metadata_charge(
              tail_entries,
              sizeof(completed_retry),
              byte_count{metadata.value() - refs->value()},
              policy,
              charge);
            if (
              !tail_metadata
              || !object_fits_workspace(
                retry_page_fixed_bytes,
                byte_count{tail_entries * completed_retry_wire_bytes.value()},
                tail_metadata->checked_add(*refs).value(),
                *tail,
                working,
                metadata,
                policy,
                charge))
                continue;
            disk = disk.checked_add(tail->encoded_bytes()).value();
        }
        found = retry_projection{
          static_cast<std::uint32_t>(pages),
          capacity,
          root->encoded_bytes(),
          disk};
        break;
    }
    // Every capacity from where the search began down to the first whose
    // page references and page memory fit failed one of those two charges.
    // Both only grow with the count: more entries take as many pages or
    // more, so more references and less room for the page, and an
    // allocation charge never falls as what it prices grows. So none of
    // those capacities fits a larger count either, and a later search for
    // one begins below them. A capacity above where this one began was
    // excluded for such counts before, or lies above the count itself,
    // whose own capacity failed a charge and so fails it with more entries.
    if (hinted && charged < from) *start = {entries, charged};
    return found;
}

// Every supported populated publication-pointer shape must fit the
// finalization workspace. Returns the largest pointer's encoded bytes.
std::optional<byte_count> publication_pointer_bytes(
  storage_alignment metadata_alignment,
  segment_admission_limits limits,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge,
  byte_count finalization_bytes) {
    const auto publication = local_metadata_descriptor_for(
                               static_cast<std::uint16_t>(
                                 local_metadata_kind::object_publication))
                               .value();
    auto pointer = local_metadata_layout(
      local_metadata_kind::object_publication,
      byte_count{
        publication.maximum_fixed_payload_bytes
        + publication.entry_bytes * publication.maximum_entries},
      byte_count{codec::envelope_prefix_bytes},
      metadata_alignment,
      policy);
    if (!pointer) return std::nullopt;
    // Padding/allocator rounding need not be monotonic in root count. Reserve
    // every supported populated pointer shape, not only its largest wire form.
    for (std::uint32_t roots = 1; roots <= publication.maximum_entries;
         ++roots) {
        const byte_count tail{publication.entry_bytes * roots};
        const auto layout = local_metadata_layout(
          local_metadata_kind::object_publication,
          byte_count{publication.maximum_fixed_payload_bytes + tail.value()},
          byte_count{codec::envelope_prefix_bytes},
          metadata_alignment,
          policy);
        if (
          !layout
          || !object_fits_workspace(
            byte_count{
              local_metadata_prefix_bytes.value()
              + publication.maximum_fixed_payload_bytes},
            tail,
            {},
            *layout,
            finalization_bytes,
            limits.metadata_bytes,
            policy,
            charge))
            return std::nullopt;
    }
    return pointer->encoded_bytes();
}
} // namespace

std::optional<detail::block_cost> detail::block_staging(
  const segment_capacity_constants& fixed,
  const encoded_assigned_batch& batch) {
    const auto layout = aligned_envelope_layout::make(
      {byte_count{codec::envelope_prefix_bytes},
       segment_block_fixed_bytes,
       batch.bytes().size()},
      fixed.data_start,
      envelope_placement::continues,
      fixed.descriptor.alignment,
      fixed.policy,
      fixed.block_limits);
    if (!layout) return std::nullopt;
    const auto staging = staging_cost(
      batch.bytes().fragment_count(),
      segment_block_fixed_bytes,
      *layout,
      fixed.policy,
      fixed.charge);
    if (!staging) return std::nullopt;
    return block_cost{layout->encoded_bytes(), staging->additional};
}

runtime::result<void> detail::validate_empty_segment_seal(
  storage_alignment alignment,
  segment_admission_limits limits,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge,
  byte_count working) {
    if (!project_retries(
          0,
          alignment,
          limits,
          policy,
          charge,
          working,
          wire_capacity_for(alignment, policy),
          nullptr))
        return runtime::failure(path_error(errc::resource_exhausted));
    return {};
}

runtime::result<byte_count> segment_disk_bound(
  const local_segment_descriptor& descriptor,
  segment_admission_limits limits,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge,
  byte_count finalization_bytes) {
    if (auto valid = limits.validate(); !valid)
        return runtime::failure(valid.error());
    if (
      !charge || !segment_alignment_fits(descriptor.alignment)
      || !worst_footer_staging(descriptor.alignment, policy, charge))
        return runtime::failure(detail::path_error(errc::invalid_argument));
    const auto config = policy.config();
    const auto unit = descriptor.alignment.bytes().value();
    // Blocks pack, so the smallest a block can be bounds the facts: its child
    // holds one record with no key, value or header, uncompressed (an LZ4
    // frame of it is longer).
    const auto record = model::record_encoded_size(
      {}, std::nullopt, std::nullopt, {}, policy);
    if (!record)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    const auto block = 2 * codec::envelope_prefix_bytes
                       + segment_block_fixed_bytes.value()
                       + model::assigned_batch_fixed_bytes.value()
                       + record->encoded_bytes.value();
    const auto facts = std::min<std::uint64_t>(
      {limits.maximum_retry_entries,
       limits.maximum_blocks,
       config.max_object_entries.value(),
       descriptor.maximum_data_bytes.value() / block});
    const auto projected = project_retries(
      facts,
      descriptor.alignment,
      limits,
      policy,
      charge,
      finalization_bytes,
      wire_capacity_for(descriptor.alignment, policy),
      nullptr);
    // A count of facts no seal could publish is never reached, and then
    // the most pages a bundle may have stand in for it.
    const auto pages = std::min<std::uint64_t>(
      limits.maximum_retry_pages, config.max_object_pages.value());
    const auto page = (config.max_page_bytes.value() / unit + 1) * unit;
    const auto bundle = projected ? projected->disk.value() : pages * page;
    const auto bound = descriptor.maximum_data_bytes.checked_add(
      byte_count{bundle});
    if (!bound) return runtime::failure(detail::path_error(errc::out_of_range));
    return *bound;
}

runtime::result<byte_count> empty_segment_admits(
  const local_segment_descriptor& descriptor,
  segment_admission_limits limits,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge,
  storage_alignment metadata_alignment,
  byte_count finalization_bytes) {
    if (
      !segment_alignment_fits(descriptor.alignment)
      || !worst_footer_staging(descriptor.alignment, policy, charge))
        return runtime::failure(detail::path_error(errc::invalid_argument));
    if (
      auto valid = detail::validate_empty_segment_seal(
        descriptor.alignment, limits, policy, charge, finalization_bytes);
      !valid)
        return runtime::failure(valid.error());
    const auto data_start = segment_data_start(descriptor.alignment, policy);
    if (!data_start)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    auto fixed = detail::segment_capacity_constants::make(
      descriptor,
      *data_start,
      limits,
      policy,
      charge,
      metadata_alignment,
      finalization_bytes);
    if (!fixed) return runtime::failure(fixed.error());
    // A fresh writer's room: nothing reserved, no run held open.
    const auto room = detail::segment_room(
      *fixed,
      segment_writer_position{
        model::range_logical_end{},
        model::segment_relative_end{},
        *data_start,
        0,
        0,
        0},
      false);
    if (room.blocks == 0) return byte_count{};
    // The largest child a block of the envelope's header and fixed body
    // holds in a write that goes on after it, and the room's own bytes
    // less them.
    const auto child = max_child_bytes(
      byte_count{codec::envelope_prefix_bytes},
      segment_block_fixed_bytes,
      envelope_placement::continues,
      descriptor.alignment,
      policy,
      fixed->block_limits);
    const auto envelope = codec::envelope_prefix_bytes
                          + segment_block_fixed_bytes.value();
    if (!child || room.bytes.value() <= envelope) return byte_count{};
    return std::min(*child, byte_count{room.bytes.value() - envelope});
}

detail::segment_plan_input
detail::plan_input(const encoded_assigned_batch& batch) noexcept {
    return {batch.info(), batch.bytes().size(), batch.bytes().fragment_count()};
}

runtime::result<detail::segment_capacity_constants>
detail::segment_capacity_constants::make(
  const local_segment_descriptor& descriptor,
  runtime::file_position data_start,
  segment_admission_limits limits,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge,
  storage_alignment metadata_alignment,
  byte_count finalization_bytes) {
    if (auto valid = limits.validate(); !valid)
        return runtime::failure(valid.error());
    if (
      descriptor.profile != storage_profile::v1
      || descriptor.record_profile != 1)
        return runtime::failure(detail::path_error(errc::unsupported_format));
    if (
      !charge || descriptor.layout != local_layout_kind::initial
      || descriptor.physical_origin.value() != 0
      || data_start.value() < descriptor.alignment.bytes().value()
      || !descriptor.alignment.aligned(data_start)
      || !segment_alignment_fits(descriptor.alignment))
        return runtime::failure(detail::path_error(errc::invalid_argument));
    const auto closing = worst_footer_staging(
      descriptor.alignment, policy, charge);
    if (!closing)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    const auto config = policy.config();
    segment_capacity_constants output{
      .descriptor = descriptor,
      .data_start = data_start,
      .limits = limits,
      .policy = policy,
      .charge = charge,
      .finalization_bytes = finalization_bytes,
      .tiny = config.max_work_bytes < byte_count{1_KiB}
              || config.max_work_items < item_count{64},
      .block_limits = {
        config.max_encoded_body_bytes,
        byte_count{
          config.max_encoded_body_bytes.value()
          + config.max_header_bytes.value()}}};
    if (output.tiny) return output;
    // A footer pads from wherever its group's blocks end, so every plan lays
    // out its own; the one that pads the most fits, or the alignment was
    // refused above, so no footer is ever the reason a group cannot be
    // planned. Here the bytes of one that begins on a boundary, and the
    // staging of the one that pads the most.
    auto footer = aligned_envelope_layout::make(
      {byte_count{codec::envelope_prefix_bytes},
       durable_footer_fixed_bytes,
       {}},
      descriptor.alignment,
      policy,
      durable_footer_limits);
    if (
      footer
      && staging_cost(0, durable_footer_fixed_bytes, *footer, policy, charge))
        output.footer_bytes = byte_count{
          footer->encoded_bytes().value() - footer->padding_bytes().value()};
    if (output.footer_bytes) output.closing_staging = *closing;
    output.pointer_bytes = publication_pointer_bytes(
      metadata_alignment, limits, policy, charge, finalization_bytes);
    const auto descriptor_format = local_metadata_descriptor_for(
                                     static_cast<std::uint16_t>(
                                       local_metadata_kind::segment_descriptor))
                                     .value();
    const auto descriptor_layout = local_metadata_layout(
      local_metadata_kind::segment_descriptor,
      byte_count{descriptor_format.minimum_payload_bytes},
      byte_count{codec::envelope_prefix_bytes},
      metadata_alignment,
      policy);
    if (descriptor_layout)
        output.descriptor_bytes = descriptor_layout->encoded_bytes();
    output.retry_wire_capacity = wire_capacity_for(
      descriptor.alignment, policy);
    return output;
}

std::optional<byte_count>
detail::segment_capacity_constants::fresh_root(std::size_t batches) {
    if (batches > maximum_segment_group_blocks) return std::nullopt;
    if (!fresh_known[batches]) {
        auto fresh = project_retries(
          batches,
          descriptor.alignment,
          limits,
          policy,
          charge,
          finalization_bytes,
          retry_wire_capacity,
          nullptr);
        if (fresh) fresh_roots[batches] = fresh->root;
        fresh_known[batches] = true;
    }
    return fresh_roots[batches];
}

std::optional<std::uint32_t>
detail::segment_capacity_constants::seal_page_entries(
  std::uint64_t entries) const {
    auto projected = project_retries(
      entries,
      descriptor.alignment,
      limits,
      policy,
      charge,
      finalization_bytes,
      retry_wire_capacity,
      nullptr);
    if (!projected) return std::nullopt;
    return projected->entries_per_page;
}

std::optional<byte_count>
detail::segment_capacity_constants::sealed_root(std::uint64_t entries) {
    if (root_asked != entries) {
        const auto projected = project_retries(
          entries,
          descriptor.alignment,
          limits,
          policy,
          charge,
          finalization_bytes,
          retry_wire_capacity,
          nullptr);
        root_kept = projected ? std::optional{projected->root} : std::nullopt;
        root_asked = entries;
    }
    return root_kept;
}

runtime::result<segment_capacity_plan> plan_segment_capacity(
  const local_segment_descriptor& descriptor,
  runtime::file_position data_start,
  segment_writer_position current,
  std::span<const encoded_assigned_batch> batches,
  segment_admission_limits limits,
  const codec::limits& policy,
  bytes::allocation_charge_fn charge,
  storage_alignment metadata_alignment,
  byte_count finalization_bytes,
  std::optional<std::uint32_t> retry_entries) {
    if (batches.size() > maximum_segment_group_blocks)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    std::array<const encoded_assigned_batch*, maximum_segment_group_blocks>
      input{};
    for (std::size_t i = 0; i < batches.size(); ++i)
        input[i] = &batches[i];
    auto constants = detail::segment_capacity_constants::make(
      descriptor,
      data_start,
      limits,
      policy,
      charge,
      metadata_alignment,
      finalization_bytes);
    if (!constants) return runtime::failure(constants.error());
    return detail::plan_segment_capacity(
      *constants,
      current,
      std::span{input}.first(batches.size()),
      false,
      retry_entries);
}

namespace {
// A footer padded to the boundary after its end, from `at`.
std::optional<aligned_envelope_layout> footer_layout(
  const detail::segment_capacity_constants& fixed, runtime::file_position at) {
    auto layout = aligned_envelope_layout::make(
      {byte_count{codec::envelope_prefix_bytes},
       durable_footer_fixed_bytes,
       {}},
      at,
      envelope_placement::ends_span,
      fixed.descriptor.alignment,
      fixed.policy,
      durable_footer_limits);
    if (!layout) return std::nullopt;
    return *layout;
}
} // namespace

segment_left detail::segment_room(
  segment_capacity_constants& fixed,
  const segment_writer_position& reserved,
  bool open) {
    segment_left output;
    const auto& descriptor = fixed.descriptor;
    const auto& limits = fixed.limits;
    const auto facts = std::min<std::uint64_t>(
      limits.maximum_retry_entries,
      fixed.policy.config().max_object_entries.value());
    // As its next group's plan counts them: the footer after its blocks,
    // padded to the boundary, and the root of a seal holding one entry
    // more while it can take one, which begins on that boundary. A segment
    // whose seal takes no more entries still takes batches of the streams
    // it holds the depth of.
    const auto entries = std::uint64_t{reserved.retry_entries};
    const auto root = fixed.sealed_root(
      entries < facts ? entries + 1 : entries);
    if (
      !root || !fixed.footer_bytes
      || reserved.footers == std::numeric_limits<std::uint32_t>::max()
      || reserved.blocks >= limits.maximum_blocks
      || *root >= descriptor.maximum_data_bytes)
        return output;
    const auto alignment = descriptor.alignment.bytes().value();
    const auto room = (descriptor.maximum_data_bytes.value() - root->value())
                      / alignment * alignment;
    // A run held open is closed by its own footer first, which pads to the
    // boundary after it.
    auto start = std::optional{reserved.bytes};
    if (open) {
        start = reserved.bytes.checked_add(
          byte_count{fixed.footer_bytes->value() + alignment - 1});
        if (start)
            start = runtime::file_position{
              start->value() / alignment * alignment};
    }
    const auto taken = start ? start->checked_add(*fixed.footer_bytes)
                             : std::nullopt;
    if (!taken || taken->value() >= room) return output;
    output.bytes = byte_count{room - taken->value()};
    output.blocks = limits.maximum_blocks - reserved.blocks;
    output.retry_entries = static_cast<std::uint32_t>(
      entries < facts ? facts - entries : 0);
    return output;
}

std::optional<detail::segment_plan_cursor> detail::plan_start(
  const segment_capacity_constants& fixed,
  segment_writer_position current,
  bool open) {
    if (fixed.tiny) return std::nullopt;
    segment_plan_cursor cursor;
    cursor.current = current;
    cursor.open = open;
    cursor.logical = current.logical;
    // The span's blocks lie back to back from its aligned start; only the
    // footer after them pads, to the next boundary. A run held open before
    // the group is closed by its own footer first.
    cursor.position = current.bytes;
    if (open) {
        if (!fixed.footer_bytes) return std::nullopt;
        const auto closing = footer_layout(fixed, cursor.position);
        if (!closing) return std::nullopt;
        const auto staging = staging_cost(
          0, durable_footer_fixed_bytes, *closing, fixed.policy, fixed.charge);
        if (!staging) return std::nullopt;
        cursor.staging = staging->additional;
        cursor.closing = closing->encoded_bytes();
        cursor.position = closing->at(cursor.position)->end();
    }
    return cursor;
}

runtime::result<bool> detail::plan_block(
  const segment_capacity_constants& fixed,
  segment_plan_cursor& cursor,
  const encoded_assigned_batch& batch) {
    const auto& descriptor = fixed.descriptor;
    const auto& policy = fixed.policy;
    auto location = segment_write_context::make(
      descriptor.segment,
      descriptor.alignment,
      cursor.current.physical,
      cursor.current.bytes);
    if (!location)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    auto initial = validate_initial_append(batch, *location);
    if (!initial)
        return runtime::failure(
          detail::path_error(
            initial.error() == errc::wrong_context ? errc::wrong_context
                                                   : errc::invalid_argument));
    const auto info = batch.info();
    if (info.context.logical_span().begin() != cursor.logical)
        return runtime::failure(detail::path_error(errc::wrong_context));
    if (!policy.validate_batch_counts(
          item_count{info.context.submitted().original_count().value()},
          info.context.retained_count(),
          info.header_count))
        return false;
    auto layout = aligned_envelope_layout::make(
      {byte_count{codec::envelope_prefix_bytes},
       segment_block_fixed_bytes,
       batch.bytes().size()},
      cursor.position,
      envelope_placement::continues,
      descriptor.alignment,
      policy,
      fixed.block_limits);
    if (!layout) return false;
    auto staging = staging_cost(
      batch.bytes().fragment_count(),
      segment_block_fixed_bytes,
      *layout,
      policy,
      fixed.charge);
    if (!staging) return false;
    cursor.logical = info.context.logical_span().end();
    cursor.staging = cursor.staging.checked_add(staging->additional).value();
    cursor.blocks = cursor.blocks.checked_add(layout->encoded_bytes()).value();
    // make() checked that the block's end is a position.
    cursor.position = layout->at(cursor.position)->end();
    cursor.records += info.context.retained_count().value();
    ++cursor.batches;
    return true;
}

segment_capacity_plan
detail::plan_stopped(const segment_plan_cursor& cursor) noexcept {
    segment_capacity_plan output;
    output.closing = cursor.closing;
    output.blocks = cursor.blocks;
    output.staging_bytes = cursor.staging;
    return output;
}

segment_capacity_plan detail::plan_tail(
  segment_capacity_constants& fixed,
  const segment_plan_cursor& cursor,
  std::uint32_t entries) {
    const auto& descriptor = fixed.descriptor;
    const auto& limits = fixed.limits;
    const auto& current = cursor.current;
    auto output = plan_stopped(cursor);
    if (!fixed.footer_bytes) return output;
    const auto footer = footer_layout(fixed, cursor.position);
    if (!footer) return output;
    const auto footer_staging = staging_cost(
      0, durable_footer_fixed_bytes, *footer, fixed.policy, fixed.charge);
    if (!footer_staging) return output;
    output.staging_bytes
      = output.staging_bytes.checked_add(footer_staging->additional).value();
    output.footer = footer->encoded_bytes();
    const auto span = output.blocks.checked_add(output.footer);
    const auto incoming = span ? span->checked_add(output.closing)
                               : std::nullopt;
    if (
      !incoming || *incoming > runtime::maximum_file_io_bytes
      || cursor.batches > limits.maximum_blocks)
        return output;
    if (!fixed.pointer_bytes || !fixed.descriptor_bytes) return output;
    // In an empty segment every batch may open a stream of its own.
    auto fresh = fixed.fresh_root(cursor.batches);
    if (!fresh) return output;
    // The span starts aligned, so it is as long in an empty segment, which
    // has no run to close.
    auto empty_end = fixed.data_start.checked_add(*span);
    if (
      !empty_end || !empty_end->checked_add(*fresh)
      || empty_end->checked_add(*fresh)->value()
           > descriptor.maximum_data_bytes.value())
        return output;
    output.decision = segment_capacity_decision::roll_required;
    auto retry = project_retries(
      std::uint64_t{current.retry_entries} + entries,
      descriptor.alignment,
      limits,
      fixed.policy,
      fixed.charge,
      fixed.finalization_bytes,
      fixed.retry_wire_capacity,
      &fixed.joined_search);
    const auto physical = current.physical.checked_add(
      model::segment_record_count{cursor.records});
    const auto data_end = current.bytes.checked_add(*incoming);
    // Every reason that holds is given: a segment out of room in two ways
    // says both.
    if (!retry) output.reasons.add(segment_roll_reason::retry_state);
    const std::uint32_t footers = cursor.open ? 2 : 1;
    if (
      !physical
      || cursor.batches > limits.maximum_blocks
                            - std::min(current.blocks, limits.maximum_blocks)
      || current.footers > std::numeric_limits<std::uint32_t>::max() - footers)
        output.reasons.add(segment_roll_reason::count);
    // With no root to add, the data alone says whether the extent is passed.
    const auto sealed_end = data_end ? data_end->checked_add(
                                         retry ? retry->root : byte_count{})
                                     : std::nullopt;
    if (
      !sealed_end
      || sealed_end->value() > descriptor.maximum_data_bytes.value())
        output.reasons.add(segment_roll_reason::size);
    if (!output.reasons.empty()) return output;
    output.decision = segment_capacity_decision::fits;
    output.end = segment_writer_position{
      cursor.logical,
      *physical,
      *data_end,
      current.blocks + cursor.batches,
      current.footers + footers,
      current.retry_entries + entries};
    output.retry_pages = retry->pages;
    output.retry_page_entries = retry->entries_per_page;
    output.sealed_root = retry->root;
    output.disk = {
      byte_count{sealed_end->value()},
      retry->disk,
      byte_count{2 * fixed.pointer_bytes->value()},
      *fixed.descriptor_bytes};
    return output;
}

runtime::result<segment_capacity_plan> detail::plan_segment_capacity(
  segment_capacity_constants& fixed,
  segment_writer_position current,
  std::span<const encoded_assigned_batch* const> batches,
  bool open,
  std::optional<std::uint32_t> retry_entries,
  segment_plan_cursor* kept) {
    const auto entries = retry_entries.value_or(
      static_cast<std::uint32_t>(batches.size()));
    if (
      batches.empty() || batches.size() > maximum_segment_group_blocks
      || entries > batches.size() || current.bytes < fixed.data_start
      || (!open && !fixed.descriptor.alignment.aligned(current.bytes)))
        return runtime::failure(detail::path_error(errc::invalid_argument));
    // A plan is its cursor over the batches, then its tail: the same steps
    // a forming set takes one batch at a time.
    auto cursor = plan_start(fixed, current, open);
    if (!cursor) return segment_capacity_plan{};
    for (const auto* input : batches) {
        if (!input)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        auto added = plan_block(fixed, *cursor, *input);
        if (!added) return runtime::failure(added.error());
        if (!*added) return plan_stopped(*cursor);
    }
    auto plan = plan_tail(fixed, *cursor, entries);
    if (kept && plan.decision == segment_capacity_decision::fits)
        *kept = *cursor;
    return plan;
}
} // namespace kwaque::storage
