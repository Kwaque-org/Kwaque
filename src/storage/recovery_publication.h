#pragma once

#include "src/base/units.h"
#include "src/codec/limits.h"
#include "src/storage/local_metadata_file.h"
#include "src/storage/local_publication.h"
#include "src/storage/recovery_inventory.h"
#include "src/storage/recovery_plan.h"
#include "src/storage/recovery_tail.h"
#include "src/storage/segment_writer.h"
#include "src/storage/table_view.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <array>
#include <cstddef>
#include <exception>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::storage {

// The logical end one segment's owner supplies as visible. Recovery never
// derives it from local bytes.
struct recovery_visibility final {
    segment_context segment;
    model::range_logical_end end;
};
// Where local reads of one recovered segment stop.
struct recovery_read_bound final {
    model::range_logical_end end{};
    // The supplied visible end lies after the recovered boundary: this copy
    // cannot serve it. A report of local damage, never a lower visible end.
    bool short_of_visibility{false};
    bool operator==(const recovery_read_bound&) const = default;
};
// Reads stop at the smaller of the supplied visible end and the recovered
// boundary's covered end; without a supplied end nothing is readable.
[[nodiscard]] recovery_read_bound bound_recovered_reads(
  model::range_logical_end origin,
  model::range_logical_end recovered,
  std::optional<model::range_logical_end> visible) noexcept;

struct recovered_segment_outcome final {
    segment_context segment;
    recovery_plan_action action{recovery_plan_action::retain};
    // The fresh flush completed and the recovering publication pinning the
    // recovered boundary is durable.
    bool published{false};
    recovery_read_bound reads;
    std::optional<runtime::operation_error> failure;
    // The failure is a read of the WAL, met writing the segment's run back
    // from it: the failure of the WAL's device, not of the segment's.
    bool wal_failed{false};
};
struct recovered_publications final {
    workload_reservation held;
    // One per active or recovering target, in target order.
    seastar::chunked_vector<recovered_segment_outcome> segments;
    // Every planned recovering publication is durable. Only then, and once
    // the planned WAL successor is active, may the shard become ready.
    bool complete{false};
    // Publications tried again after a refusal beside another.
    std::size_t retried{0};
};
struct recovered_publication_limits final {
    // Segments flushed and published at once; concurrent flushes share the
    // block layer's cache flushes.
    std::uint32_t jobs{maximum_recovery_jobs};
    bool
    operator==(const recovered_publication_limits&) const noexcept = default;
    [[nodiscard]] runtime::result<void> validate() const noexcept;
};

namespace detail {
// One recovering publication publish_recovered_segments() runs: its outcome,
// its inventory entry and its target.
struct recovered_publication_job final {
    std::size_t outcome, entry, target;
};
} // namespace detail
// What publish_recovered_segments() reserves for `scanned` targets not
// sealed, `jobs` of them to publish: an outcome for each, and a job and a
// pass member for each publication. It is held with the result.
[[nodiscard]] inline runtime::result<byte_count> recovered_publication_bytes(
  const workload_budget& budget, std::size_t scanned, std::size_t jobs) {
    return chunked_tables_charge(
      budget,
      {{scanned, sizeof(recovered_segment_outcome)},
       {jobs, sizeof(detail::recovered_publication_job)},
       {jobs, sizeof(detail::recovery_tail_member)}});
}
// The most one recovering publication holds of `budget` at once, its writer
// made with `config`: the writer's idle reservations (and at most a writable
// writer's handles); its generation, which pins no root, opened under a
// metadata reservation of its own; its data opened again (two reads) while
// that metadata reservation is still held, beside the open generation; and its
// publication (a metadata reservation and its publisher's prepared
// publication), beside that generation.
template<
  runtime::monotonic_clock Clock,
  runtime::file_system_backend Backend,
  local_directory_owner Owner>
[[nodiscard]] runtime::result<workload_charge> recovered_publication_job_charge(
  const workload_budget& budget, const segment_writer_config& config) {
    using writer_type = segment_writer<Backend, Owner, Clock>;
    const auto& limits = config.metadata;
    const auto idle = writer_type::idle_charge(budget, config);
    const auto bytes = local_metadata_read_bytes(limits);
    if (!bytes) return runtime::failure(bytes.error());
    const auto metadata = reservation_units(budget, *bytes);
    const auto read = local_metadata_read_charge(budget, limits);
    const auto kept = local_generation_kept_bytes(budget, 0);
    if (!kept) return runtime::failure(kept.error());
    const auto generation = reservation_units(budget, *kept, 1);
    const auto loading = local_generation_opening_charge(budget, limits);
    const auto prepared = local_publication_charge(
      budget, limits.operation_bytes);
    if (!idle) return runtime::failure(idle.error());
    if (!metadata) return runtime::failure(metadata.error());
    if (!read) return runtime::failure(read.error());
    if (!generation) return runtime::failure(generation.error());
    if (!loading) return runtime::failure(loading.error());
    if (!prepared) return runtime::failure(prepared.error());
    const auto publisher = reservation_units(
      budget, *prepared, publication_handles);
    if (!publisher) return runtime::failure(publisher.error());
    const workload_charge idled{
      idle->bytes, idle->reservations, segment_writer_handles(config)};
    return idled + *metadata + *generation
           + either({*loading, 2 * *read, *publisher});
}
// The most publish_recovered_segments() holds of `budget` at once over
// `scanned` targets not sealed, `jobs` of them to publish, a chain of at most
// `files` WAL files and `tails`' limits, over objects no larger than
// `objects`: its table,
// and its writing pass or, once the pass has ended, `limits.jobs`
// publications at once (each recovered_publication_job_charge(), `job`).
[[nodiscard]] inline runtime::result<workload_charge>
recovered_publications_charge(
  const workload_budget& budget,
  const recovery_tails& tails,
  byte_count objects,
  recovered_publication_limits limits,
  std::size_t scanned,
  std::size_t jobs,
  std::uint64_t files,
  const workload_charge& job) {
    const auto table = recovered_publication_bytes(budget, scanned, jobs);
    if (!table) return runtime::failure(table.error());
    const auto held = reservation_units(budget, *table);
    const auto pass = detail::recovery_tail_pass_charge(
      budget, tails, objects, jobs, files, recovery_writes::rewrite);
    if (!held) return runtime::failure(held.error());
    if (!pass) return runtime::failure(pass.error());
    const auto running = std::min<std::uint64_t>(limits.jobs, jobs);
    return *held + either({*pass, running * job});
}

// Establishes fresh durability for every recovered segment whose classified
// prefix will seed evidence, then publishes it as recovering. A ready plan
// only. First one writing pass rewrites the `publish_recovering` tails from the
// WAL; a failed WAL read fails every segment of the pass (`wal_failed`). Each
// segment then gets one new flush of its data file, and only after that a
// recovering publication pinning its recovered boundary, never below its pin; a
// publication reads no WAL. A failed or uncertain flush or publication leaves
// that segment as published before and the result incomplete: the shard stays
// out of ready and the next restart classifies it again.
template<
  runtime::monotonic_clock Clock,
  runtime::file_system_backend Backend,
  local_directory_owner Owner>
seastar::future<runtime::result<recovered_publications>>
publish_recovered_segments(
  Backend& files,
  Owner& ownership,
  std::span<const local_device_spec> devices,
  std::uint32_t shard,
  const recovery_planner& plan,
  const recovery_inventory& inventory,
  const recovery_tails& tails,
  const local_device_spec& wal,
  std::span<const recovery_visibility> visible,
  workload_budget& budget,
  segment_writer_config config,
  recovered_publication_limits limits,
  codec::cooperative_work& work) {
    using writer_type = segment_writer<Backend, Owner, Clock>;
    if (auto valid = limits.validate(); !valid)
        co_return runtime::failure(valid.error());
    if (auto valid = validate_local_device_set(devices); !valid)
        co_return runtime::failure(valid.error());
    // A plan that stopped authorizes nothing.
    if (!plan.ready())
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    const auto planned = plan.segments();
    if (planned.size() != inventory.targets.size())
        co_return runtime::failure(detail::path_error(errc::invalid_argument));
    std::size_t scanned = 0;
    for (std::size_t i = 0; i < planned.size(); ++i) {
        const auto& target = inventory.targets[i];
        if (planned[i].segment != target.descriptor.segment)
            co_return runtime::failure(
              detail::path_error(errc::invalid_argument));
        if (target.state != local_object_state::sealed) ++scanned;
    }
    if (auto ready = work.poll(); !ready)
        co_return runtime::failure(detail::path_error(ready.error().code()));
    using job = detail::recovered_publication_job;
    std::size_t jobs = 0;
    for (const auto& segment : planned)
        if (segment.action == recovery_plan_action::publish_recovering) ++jobs;
    const auto charge = recovered_publication_bytes(budget, scanned, jobs);
    if (!charge) co_return runtime::failure(charge.error());
    auto held = budget.try_reserve(*charge);
    if (!held) co_return runtime::failure(held.error());
    recovered_publications output{std::move(*held), {}, false};
    output.segments.reserve(scanned);
    seastar::chunked_vector<job> queue;
    queue.reserve(jobs);
    for (std::size_t i = 0, entry = 0; i < planned.size(); ++i, ++entry) {
        while (entry < inventory.entries.size()
               && inventory.entries[entry].state
                    != recovery_entry_state::target)
            ++entry;
        if (entry == inventory.entries.size())
            co_return runtime::failure(
              detail::path_error(errc::invalid_argument));
        const auto& target = inventory.targets[i];
        if (target.state == local_object_state::sealed) continue;
        const auto& segment_plan = planned[i];
        std::optional<model::range_logical_end> supplied;
        for (const auto& value : visible)
            if (value.segment == segment_plan.segment) supplied = value.end;
        // A segment whose runs the merge could not write again fails as its own
        // write would have, and is never tried; the next start writes it again
        // from the WAL.
        const auto* unwritten = tails.failure(i);
        if (
          segment_plan.action == recovery_plan_action::publish_recovering
          && !unwritten)
            queue.push_back({output.segments.size(), entry, i});
        output.segments.push_back(
          {segment_plan.segment,
           segment_plan.action,
           false,
           bound_recovered_reads(
             target.logical_origin, segment_plan.recovered_end, supplied),
           {}});
        if (
          segment_plan.action == recovery_plan_action::publish_recovering
          && unwritten)
            output.segments.back().failure = *unwritten;
    }
    // The device a job's segment is on, as the inventory found it.
    const auto spec_of = [&](const job& item) {
        const auto& found = inventory.entries[item.entry];
        return std::find_if(
          devices.begin(), devices.end(), [&found](const auto& value) {
              return value.owner.device() == found.device;
          });
    };
    {
        seastar::chunked_vector<detail::recovery_tail_member> members;
        members.reserve(queue.size());
        for (std::size_t i = 0; i < queue.size(); ++i) {
            const auto* tail = tails.find(queue[i].target);
            const auto spec = spec_of(queue[i]);
            if (
              !tail || tail->blocks + tail->footers + tail->rewritten == 0
              || spec == devices.end())
                continue;
            const auto& history = tail->history;
            members.push_back(
              {i,
               &tail->span,
               wal_target{
                 history.segment,
                 history.alignment,
                 history.data_start,
                 history.profile,
                 tail->device},
               tail,
               &*spec});
        }
        // A tail whose walk failed fails its segment; one that reaches another
        // boundary than the proving pass read bytes that changed under
        // recovery.
        struct writing final {
            recovered_publications* output;
            const seastar::chunked_vector<job>* queue;
            using member = detail::recovery_tail_member;
            static seastar::future<runtime::result<bool>> told() {
                return seastar::make_ready_future<runtime::result<bool>>(true);
            }
            auto slot(const member&, const detail::recovery_tail_slot&) {
                return told();
            }
            auto wait(const member&, const detail::recovery_tail_slot&) {
                return told();
            }
            auto cover(const member&, bool, bool) { return told(); }
            auto uncover(const member&) { return told(); }
            auto region(const member&, const detail::recovery_tail_region&) {
                return told();
            }
            auto prepare(const member&, const recovery_tail_prepare&) {
                return told();
            }
            auto finished(
              const member& at, const detail::recovery_tail_outcome& walked) {
                const auto& kept = at.tail->boundary;
                const auto& reached = walked.boundary;
                if (
                  reached.has_value() != kept.has_value()
                  || (reached && reached->footer != kept->footer)) {
                    auto& outcome
                      = output->segments[(*queue)[at.index].outcome];
                    outcome.failure = detail::path_error(errc::wrong_context);
                    outcome.wal_failed = true;
                }
                return told();
            }
            bool failed(const member& at, const runtime::operation_error& why) {
                auto& outcome = output->segments[(*queue)[at.index].outcome];
                outcome.failure = why;
                outcome.wal_failed = false;
                return true;
            }
        } handler{&output, &queue};
        auto written = co_await detail::run_recovery_tail_pass(
          files,
          ownership,
          wal,
          shard,
          tails,
          table_view<detail::recovery_tail_member>{members},
          recovery_writes::rewrite,
          budget,
          work,
          handler);
        if (!written)
            for (const auto& member : members) {
                auto& outcome = output.segments[queue[member.index].outcome];
                if (outcome.failure) continue;
                outcome.failure = written.error();
                outcome.wal_failed = true;
            }
        // What failed here is not tried.
        const auto kept = std::remove_if(
          queue.begin(), queue.end(), [&output](const job& item) {
              return output.segments[item.outcome].failure.has_value();
          });
        if (
          const auto dropped = static_cast<std::size_t>(queue.end() - kept);
          dropped != 0)
            queue.pop_back_n(dropped);
    }
    auto publish_one = [&](
                         this auto, job item, codec::cooperative_work& job_work)
      -> seastar::future<runtime::result<void>> {
        const auto& found = inventory.entries[item.entry];
        const auto spec = spec_of(item);
        if (spec == devices.end())
            co_return runtime::failure(detail::path_error(errc::wrong_context));
        const auto& boundary = planned[item.target].boundary;
        if (const auto* tail = tails.find(item.target)) {
            const auto proved = tail->boundary
                                  ? std::optional{tail->boundary->footer}
                                  : std::nullopt;
            if (proved != boundary)
                co_return runtime::failure(
                  detail::path_error(errc::invalid_argument));
        }
        auto contexts = detail::recovery_root_contexts(
          *spec, shard, found.history, found.publication, nullptr);
        if (!contexts) co_return runtime::failure(contexts.error());
        auto opened = co_await writer_type::open_existing(
          files,
          ownership,
          *spec,
          shard,
          {found.generation,
           found.publication,
           inventory.targets[item.target].descriptor,
           inventory.targets[item.target].logical_origin,
           *contexts},
          budget,
          config,
          job_work);
        if (!opened) co_return runtime::failure(opened.error());
        auto writer = std::move(*opened);
        runtime::first_failure failed;
        try {
            failed.observe(
              co_await writer->publish_recovering(boundary, job_work));
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            failed.observe(co_await writer->close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (failed.exception()) std::rethrow_exception(failed.exception());
        co_return failed.outcome();
    };
    auto attempt =
      [&](this auto, std::size_t index, codec::cooperative_work& job_work)
      -> seastar::future<runtime::result<void>> {
        const auto item = queue[index];
        auto done = co_await publish_one(item, job_work);
        auto& outcome = output.segments[item.outcome];
        outcome.published = done.has_value();
        outcome.failure.reset();
        if (!done) outcome.failure = done.error();
        co_return done;
    };
    auto ran = co_await detail::run_recovery_jobs(
      queue.size(),
      limits.jobs,
      work,
      detail::recovery_jobs_order::every_job,
      attempt);
    if (!ran) co_return runtime::failure(ran.error());
    output.retried = ran->retried;
    output.complete = std::all_of(
      output.segments.begin(),
      output.segments.end(),
      [](const recovered_segment_outcome& segment) {
          return segment.action != recovery_plan_action::publish_recovering
                 || segment.published;
      });
    co_return output;
}

} // namespace kwaque::storage
