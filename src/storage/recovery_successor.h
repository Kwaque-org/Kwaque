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

// The old head is never resumed, written or truncated: a successor whose
// predecessor cursor is the head's classified content end is activated after
// the head's fresh barrier. A plan with any stopped scope runs nothing.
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
    // One the writer cannot name in full has more files than a shard may hold:
    // what pins them is resolved first.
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

// The recovered segments' tails, flushes and recovering publications, and the
// WAL head's successor, change disjoint state: a crash after any subset of
// them recovers to the same boundaries, so they run at once. When the writer
// shares admission with the publications' `budget`, the publications are
// joined first, since the successor is activated once. The shard is ready
// only once this succeeds with every publication complete.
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
