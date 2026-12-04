#pragma once

#include "src/storage/footer_format.h"
#include "src/storage/local_generation.h"
#include "src/storage/segment_immutable.h"

#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <exception>
#include <memory>
#include <optional>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::storage {

// One segment's current publication as restart selects it, opened against the
// pins it carries.
struct local_recovery_generation final {
    segment_history_context history;
    local_publication_generation generation;
    local_object_publication publication;
    // Holds the verified boundary and every opened root; the caller closes it.
    // Absent for a deleting publication, which deletion reconciliation owns.
    std::unique_ptr<local_generation_owner> owner;
    // The durable footer an active or recovering publication pins: where the
    // segment's scan resumes.
    std::optional<local_footer_reference> resume;
    // Only the index is missing or damaged: derived state that can be rebuilt
    // from data. Missing or damaged mandatory evidence is an error instead.
    std::optional<runtime::operation_error> index_rebuild;
    // A sealed publication's extent and times, read from its sealed root
    // under the pin the open takes. Absent for any other state.
    std::optional<segment_immutable_expectation> sealed;
    std::optional<boundary_times> sealed_times;
};

namespace detail {
// State and pins agree. An active or recovering publication pins at most a
// durable footer. A sealed one pins its sealed root and exactly one sealed
// retry root, and may add an index. Each kind appears once.
[[nodiscard]] runtime::result<void>
validate_recovery_publication(const local_object_publication&);
// Each root's context from independent state only: the verified history, the
// publication's own references and, for an index, the sealed root they pin.
// Nothing is taken from the root bytes the open authenticates.
[[nodiscard]] runtime::result<std::vector<local_bundle_context>>
recovery_root_contexts(
  const local_device_spec& spec,
  std::uint32_t shard,
  const segment_history_context& history,
  const local_object_publication& publication,
  const sealed_footer* sealed);
} // namespace detail

namespace detail {
// The sealed root `root` names: read once from the segment's data file and
// verified against its reference under `history`, its handle and file closed
// whatever the read answers. wrong_context when the root there is not a
// sealed one.
template<runtime::file_system_backend Backend>
seastar::future<runtime::result<sealed_footer>> read_sealed_root(
  Backend& files,
  const local_device_spec& spec,
  std::uint32_t shard,
  const local_segment_descriptor& descriptor,
  const segment_history_context& history,
  const local_footer_reference& root,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work) {
    const auto paths = local_paths::make(spec.root);
    if (!paths) co_return runtime::failure(paths.error());
    const auto path = paths->segment_file(
      shard,
      {descriptor.segment.segment(), descriptor.segment.generation()},
      local_segment_file::data);
    if (!path) co_return runtime::failure(path.error());
    auto handle = budget.try_reserve(limits.execution_bytes);
    if (!handle) co_return runtime::failure(handle.error());
    if (auto held = handle->try_acquire_handles(1); !held)
        co_return runtime::failure(held.error());
    if (
      auto inspected = co_await inspect_local_path(
        files, spec.root, *path, runtime::file_kind::regular, work);
      !inspected)
        co_return runtime::failure(inspected.error());
    auto opened = co_await files.open(*path, {});
    if (!opened) co_return runtime::failure(opened.error());
    auto file = std::move(*opened);
    std::optional<sealed_footer> sealed;
    runtime::first_failure failed;
    try {
        auto read = co_await read_local_boundary(
          file, history, root, limits, work);
        if (!read)
            failed.observe(read);
        else if (auto* found = std::get_if<sealed_footer>(&*read))
            sealed.emplace(std::move(*found));
        else
            failed.observe(path_error(errc::wrong_context));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await file.close());
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (failed.failed()) {
        auto error = failed.outcome();
        co_return runtime::failure(error.error());
    }
    co_return std::move(*sealed);
}

// open_recovery_generation once the segment is loaded and its publication
// selected: validates the publication's state against its pins and opens
// them through the generation owner.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<local_recovery_generation>> open_recovery_pins(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  std::uint32_t shard,
  const local_segment_descriptor& descriptor,
  segment_history_context history,
  local_publication_generation generation,
  local_object_publication selected,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work,
  local_reader_limits readers = {}) {
    local_recovery_generation output{
      history, generation, std::move(selected), {}, {}, {}};
    const auto& publication = output.publication;
    if (auto valid = detail::validate_recovery_publication(publication); !valid)
        co_return runtime::failure(valid.error());
    if (publication.state == local_object_state::deleting) co_return output;
    // An index is checked against the sealed extent its root names, so that
    // root is read first, under its own pin.
    std::optional<sealed_footer> sealed;
    const bool indexed = std::any_of(
      publication.roots.begin(), publication.roots.end(), [](const auto& root) {
          return root.kind() == local_root_kind::index;
      });
    if (indexed) {
        auto root = co_await read_sealed_root(
          files,
          spec,
          shard,
          descriptor,
          history,
          *publication.boundary,
          budget,
          limits,
          work);
        if (!root) co_return runtime::failure(root.error());
        sealed.emplace(std::move(*root));
    }
    auto contexts = detail::recovery_root_contexts(
      spec, shard, history, publication, sealed ? &*sealed : nullptr);
    if (!contexts) co_return runtime::failure(contexts.error());
    const local_generation_expectation expected{
      output.generation,
      publication,
      descriptor,
      history.logical_origin,
      *contexts};
    auto opened = co_await local_generation_owner::open(
      files, ownership, spec, shard, expected, budget, limits, work, readers);
    if (!opened) co_return runtime::failure(opened.error());
    auto owner = std::move(*opened);
    std::optional<runtime::operation_error> rebuild;
    // A pin that throws leaves the owner open as one that fails does: it is
    // closed before the failure leaves.
    runtime::first_failure failed;
    try {
        if (auto pin = owner->pin(); !pin) {
            failed.observe(pin);
        } else {
            rebuild = pin->index_rebuild_reason();
            // A sealed root's extent and times, under this pin: a caller
            // that needs them takes no second pin.
            const auto& boundary = pin->boundary();
            const bool sealed_root = publication.state
                                       == local_object_state::sealed
                                     && boundary;
            if (
              const auto* root = sealed_root
                                   ? std::get_if<sealed_footer>(&*boundary)
                                   : nullptr) {
                output.sealed = segment_immutable_expectation{
                  root->coverage(),
                  root->extent_digest(),
                  root->encoded_extent().end()};
                output.sealed_times = root->times();
            }
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (failed.failed()) {
        owner->retire();
        static_cast<void>(co_await owner->close());
        auto error = failed.outcome();
        co_return runtime::failure(error.error());
    }
    output.index_rebuild = rebuild;
    if (publication.state != local_object_state::sealed && publication.boundary)
        output.resume = *publication.boundary;
    output.owner = std::move(owner);
    co_return output;
}
} // namespace detail

// Selects the segment's publication by its fixed path, validates its state
// against its pins, and opens its boundary and roots through the generation
// owner: each boundary and root must match its pinned identity and position
// exactly, so a correct checksum on the wrong object, digest, page or
// position rejects. The descriptor and origin are the independent catalog
// entry; nothing is inferred from names. Reads only.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<local_recovery_generation>>
open_recovery_generation(
  Backend& files,
  Owner& ownership,
  const local_device_spec& spec,
  std::uint32_t shard,
  const local_segment_descriptor& descriptor,
  model::range_logical_end logical_origin,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work,
  local_reader_limits readers = {}) {
    if (auto valid = limits.validate(); !valid)
        co_return runtime::failure(valid.error());
    const auto owner = spec.shard_owner(shard);
    if (!owner)
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    auto header = segment_header::make(
      descriptor.segment, descriptor.alignment, descriptor.profile);
    if (!header)
        co_return runtime::failure(detail::path_error(errc::invalid_argument));
    auto segment = co_await load_local_segment(
      files, ownership, spec, shard, descriptor, *header, budget, limits, work);
    if (!segment) co_return runtime::failure(segment.error());
    const segment_history_context history{
      descriptor.segment,
      descriptor.alignment,
      segment->header.bytes.end(),
      logical_origin,
      descriptor.physical_origin,
      descriptor.profile};
    const auto paths = local_paths::make(spec.root);
    if (!paths) co_return runtime::failure(paths.error());
    auto published = paths->segment_file(
      shard,
      {descriptor.segment.segment(), descriptor.segment.generation()},
      local_segment_file::published);
    if (!published) co_return runtime::failure(published.error());
    auto selected = co_await load_local_metadata_file(
      files,
      spec,
      *published,
      budget,
      limits,
      work,
      local_metadata_extent::exact_file,
      [owner = *owner,
       segment = descriptor.segment,
       metadata = spec.identity.metadata_alignment,
       data = descriptor.alignment](
        auto& input, byte_count, codec::decode_budget memory, auto& work) {
          return decode_selected_object_publication(
            input,
            owner,
            segment,
            metadata,
            data,
            memory,
            work,
            {},
            codec::input_boundary::complete);
      });
    if (!selected) co_return runtime::failure(selected.error());
    co_return co_await detail::open_recovery_pins(
      files,
      ownership,
      spec,
      shard,
      descriptor,
      history,
      selected->value.header().generation(),
      std::get<local_object_publication>(selected->value.payload()),
      budget,
      limits,
      work,
      readers);
}

} // namespace kwaque::storage
