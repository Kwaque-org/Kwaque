#pragma once

#include "src/codec/cooperative.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/local_store_inspection.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <bitset>
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>

// The walks of a store whose shards one reactor runs, as the simulated file
// system's stores and the tests' own stores are: every shard's directory on the
// calling shard.
namespace kwaque::storage::testing {

// Every shard's directory walked on the calling shard, one after another, for
// initialize_local_stores(). Its temporaries are the call's own.
struct local_walks_here final {
    template<runtime::file_system_backend Backend>
    seastar::future<runtime::result<void>> walk(
      Backend& files,
      std::span<const local_device_spec> specs,
      std::span<const local_root_found> roots,
      std::span<local_shard_found> found,
      workload_budget& budget,
      local_store_io_limits limits,
      codec::cooperative_work& work,
      local_temporary_sink& sink) {
        for (std::size_t i = 0; i != roots.size(); ++i) {
            sink.device = static_cast<std::uint8_t>(i);
            for (std::uint32_t shard = 0;
                 !roots[i].failure && !found[i].failure
                 && shard != specs[i].identity.shard_count;
                 ++shard) {
                local_shard_found one;
                co_await inspect_local_shard(
                  files, specs[i], shard, budget, limits, work, one, &sink);
                found[i].fold(std::move(one));
            }
        }
        co_return runtime::result<void>{};
    }
    seastar::future<runtime::result<void>> remove(
      std::span<const local_device_spec>,
      std::bitset<maximum_local_devices>,
      local_bootstrap_outcome&) {
        co_return runtime::result<void>{};
    }
    seastar::future<> close() { co_return; }
};

// One device's store classified in one call, under the caller's exclusion of
// any concurrent change to its names: the root, then each shard's directory in
// shard order. Given `temporaries`, it keeps there each temporary it accepts,
// but a WAL file's; it removes nothing.
template<runtime::file_system_backend Backend, local_directory_owner Owner>
seastar::future<runtime::result<local_store_report>> inspect_local_store(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  local_store_io_limits limits,
  codec::cooperative_work& work,
  local_temporary_sink* temporaries = nullptr) {
    local_root_found root;
    if (
      auto walked = co_await inspect_local_root(
        files, owner, spec, budget, limits, work, root, temporaries);
      !walked)
        co_return runtime::failure(walked.error());
    local_shard_found shards;
    for (std::uint32_t shard = 0;
         !root.failure && !shards.failure && shard != spec.identity.shard_count;
         ++shard) {
        local_shard_found found;
        co_await inspect_local_shard(
          files, spec, shard, budget, limits, work, found, temporaries);
        shards.fold(std::move(found));
    }
    co_return local_store_found(spec, root, shards);
}

} // namespace kwaque::storage::testing
