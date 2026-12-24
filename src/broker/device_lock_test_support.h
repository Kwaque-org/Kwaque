#pragma once

#include "src/broker/start_verdict.h"
#include "src/broker/storage_directories.h"
#include "src/runtime/error.h"
#include "src/storage/local_store_config.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <cstddef>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::broker::testing {

inline std::vector<device_lock_spec>
lock_specs(std::span<const storage::local_device_spec> specs) {
    std::vector<device_lock_spec> locks;
    locks.reserve(specs.size());
    for (const auto& spec : specs)
        locks.push_back({spec.root, spec.directory, spec.mount_marker});
    return locks;
}

// The specs' devices, locked as the store step locks them. Every one must be.
inline seastar::future<std::unique_ptr<storage_directories>>
locked_devices(std::span<const storage::local_device_spec> specs) {
    const auto wanted = lock_specs(specs);
    auto locks = co_await storage_directories::lock(wanted, {}, nullptr);
    for (std::size_t i = 0; i != wanted.size(); ++i)
        if (const auto& failed = locks.failed[i])
            throw std::runtime_error(
              wanted[i].root.value()
              + " was not locked: " + std::string{to_string(failed->at)} + ", "
              + failed->error.render());
    co_return std::move(locks.held);
}

} // namespace kwaque::broker::testing
