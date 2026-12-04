#pragma once

#include "src/storage/recovery_plan.h"
#include "src/storage/recovery_publication.h"
#include "src/storage/wal_writer.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/when_all.hh>
#include <seastar/coroutine/as_future.hh>

#include <cstdint>
#include <exception>
#include <limits>
#include <optional>
#include <span>
#include <utility>

namespace kwaque::storage {

// Closes the recovered WAL head as a finished plan calls for: a writer made
// for the recovered head activates a successor whose predecessor cursor is
// the head's classified content end, after the head's fresh barrier. The old
// head is never resumed, written or truncated; the files holding unresolved
// candidates stay in the chain. A plan with any stopped scope permits no
// mutation, so nothing runs.
template<runtime::file_system_backend Backend, typename Owner>
seastar::future<runtime::result<void>> activate_recovered_wal(
  wal_writer<Backend, Owner>& writer,
  const recovery_planner& plan,
  codec::cooperative_work& work) {
    if (!plan.ready())
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    const auto& wal = plan.wal();
    if (
      wal.action != recovery_plan_action::activate_successor || !wal.predecessor
      || wal.chain.empty())
        co_return runtime::failure(detail::path_error(errc::invalid_argument));
    // The files the scan found are the ones the shard still holds, and the
    // writer continues that chain by name. One it cannot name in full has
    // more files than a shard may hold: what pins them is resolved first.
    if (wal.chain.files() != wal.chain_files) {
        auto refused = detail::path_error(errc::resource_exhausted);
        static_cast<void>(refused.add_context(
          runtime::operation_context_key::limit, maximum_retained_wal_files));
        static_cast<void>(refused.add_context(
          runtime::operation_context_key::actual, wal.chain_files));
        co_return runtime::failure(refused);
    }
    co_return co_await writer.activate_recovered(
      *wal.predecessor, wal.chain, work);
}

// Everything a ready plan establishes before the shard is ready: each
// recovered segment's tail written, its fresh flush and recovering
// publication, and the WAL head's successor. They change disjoint state,
// each segment's own file and publication and the control's WAL head, and
// the successor leaves every PREPARE a tail is read from where it was. A
// crash after any subset of their effects leaves a store the next restart
// recovers to the same boundaries, so neither has to wait for the other,
// and both run at once. Admission is refused at once, never waited for: a
// publication refused beside the others waits for one of them to end and is
// published again, but the successor is activated once. So when the writer
// admits from what the publications' `budget` admits from
// (wal_writer::shares_admission_with), the publications run first and are
// joined, and only then is the successor activated, which then meets none
// of their holdings; one order among those running at once allows, so the
// crash argument holds unchanged. Each runs under its own cooperative work
// on `abort`. Both are joined before returning; a publication failure is
// returned first, then the successor's.
// A plan that activates no successor, a WAL never activated, is refused
// before anything starts: its segments are published alone. The shard is
// ready only once this succeeds with every publication complete.
template<
  runtime::monotonic_clock Clock,
  runtime::file_system_backend Backend,
  local_directory_owner Owner,
  typename WalOwner>
seastar::future<runtime::result<recovered_publications>>
establish_recovered_state(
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
  wal_writer<Backend, WalOwner>& writer,
  codec::limits policy,
  seastar::abort_source& abort) {
    if (!plan.ready())
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    if (
      plan.wal().action != recovery_plan_action::activate_successor
      || !plan.wal().predecessor)
        co_return runtime::failure(detail::path_error(errc::invalid_argument));
    codec::cooperative_work publishing{policy, abort};
    codec::cooperative_work activating{policy, abort};
    auto publish = [&] {
        return publish_recovered_segments<Clock>(
          files,
          ownership,
          devices,
          shard,
          plan,
          inventory,
          tails,
          wal,
          visible,
          budget,
          config,
          limits,
          publishing);
    };
    auto activate = [&] {
        return activate_recovered_wal(writer, plan, activating);
    };
    std::optional<seastar::future<runtime::result<recovered_publications>>>
      joined;
    std::optional<seastar::future<runtime::result<void>>> successor_done;
    if (writer.shares_admission_with(budget)) {
        joined.emplace(co_await seastar::coroutine::as_future(publish()));
        successor_done.emplace(
          co_await seastar::coroutine::as_future(activate()));
    } else {
        auto [both_published, both_activated] = co_await seastar::when_all(
          publish(), activate());
        joined.emplace(std::move(both_published));
        successor_done.emplace(std::move(both_activated));
    }
    auto& published = *joined;
    auto& activated = *successor_done;
    std::exception_ptr thrown;
    if (published.failed()) thrown = published.get_exception();
    if (activated.failed()) {
        auto exception = activated.get_exception();
        if (!thrown) thrown = std::move(exception);
    }
    if (thrown) std::rethrow_exception(thrown);
    auto publications = published.get();
    auto successor = activated.get();
    if (!publications) co_return runtime::failure(publications.error());
    if (!successor) co_return runtime::failure(successor.error());
    co_return std::move(*publications);
}

} // namespace kwaque::storage
