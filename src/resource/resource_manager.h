#pragma once

#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/resource/resource_registry.h"
#include "src/resource/workload_class.h"
#include "src/runtime/shard_affinity.h"

#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>

#include <array>
#include <cstddef>
#include <exception>
#include <optional>
#include <stdexcept>
#include <utility>

namespace kwaque::resource {

class resource_manager_test_access;
class resource_manager;

// A component-owned lease for one workload's execution handles. Acquire it
// during component startup, cache it, drain the component's own work, and
// destroy it before stopping the resource manager. Holding the lease prevents
// manager and registry teardown.
class workload_handle final {
public:
    workload_handle(workload_handle&& other) noexcept;
    workload_handle& operator=(workload_handle&&) = delete;
    workload_handle(const workload_handle&) = delete;
    workload_handle& operator=(const workload_handle&) = delete;
    ~workload_handle();

    [[nodiscard]] seastar::scheduling_group scheduling_group() const;
    // A limited SMP slot stays occupied until the submitted future resolves;
    // calls through one group must not nest through it, and nested groups must
    // be acyclic. This bounds executing remote work, not submission-side
    // waiters, which the component admits against its own capacity.
    [[nodiscard]] seastar::smp_service_group smp_service_group() const;
    [[nodiscard]] byte_count hard_budget() const {
        assert_live();
        return hard_budget_;
    }
    // Cache this native handle at startup; this lease must outlive the
    // resulting semaphore_units and pending waits. Each component rejects
    // requests above hard_budget() and bounds the waits it can submit.
    [[nodiscard]] seastar::semaphore& memory_admission() const;

private:
    friend class resource_manager;

    workload_handle(
      resource_manager& manager,
      seastar::semaphore& memory,
      byte_count hard_budget,
      seastar::scheduling_group scheduling_group,
      seastar::smp_service_group smp_service_group,
      seastar::gate::holder lifetime) noexcept;
    void assert_live() const {
        owner_.assert_current();
        if (manager_ == nullptr) [[unlikely]] {
            throw std::logic_error("workload handle has been moved from");
        }
    }

    runtime::owner_shard owner_;
    resource_manager* manager_;
    seastar::semaphore* memory_;
    byte_count hard_budget_;
    seastar::scheduling_group scheduling_group_;
    seastar::smp_service_group smp_service_group_;
    seastar::gate::holder lifetime_;
};

enum class resource_manager_state {
    constructed,
    starting,
    started,
    stopping,
    stopped,
};

// Shard-local resource access. Components release every memory reservation and
// pending acquisition, then destroy their workload lease, before this manager
// stops.
class resource_manager final : public runtime::shard_affine {
public:
    explicit resource_manager(resource_handle_set handles);
    ~resource_manager();

    [[nodiscard]] seastar::future<> start();
    void request_abort();
    [[nodiscard]] seastar::future<> stop();

    [[nodiscard]] bool ready() const;
    [[nodiscard]] resource_manager_state state() const;
    [[nodiscard]] byte_count hard_budget(workload_class classification) const;
    [[nodiscard]] byte_count memory_used(workload_class classification) const;
    [[nodiscard]] byte_count
    memory_available(workload_class classification) const;
    [[nodiscard]] workload_handle
    acquire_workload(workload_class classification);
    // For as long as its caller has a lease of the metadata class.
    [[nodiscard]] seastar::smp_service_group
    service_group(service_lane lane) const;

private:
    friend class resource_manager_test_access;
    friend class workload_handle;

    [[nodiscard]] static std::size_t
    checked_index(workload_class classification) {
        const auto index = workload_index(classification);
        if (index >= workload_class_count) {
            throw std::out_of_range("unknown workload class");
        }
        return index;
    }
    void assert_ready() const;
    template<typename Checkpoint>
    [[nodiscard]] seastar::future<> start_with(Checkpoint checkpoint);
    void prepare_start();
    void register_metrics();
    void rollback_start();
    [[nodiscard]] seastar::future<> stop_once();

    resource_handle_set handles_;
    std::array<std::optional<seastar::semaphore>, workload_class_count>
      memory_admissions_{};
    seastar::gate work_;
    std::optional<seastar::metrics::metric_groups> metrics_;
    seastar::shared_promise<> stop_done_;
    resource_manager_state state_{resource_manager_state::constructed};
    bool registry_lease_acquired_{false};
};

template<typename Checkpoint>
seastar::future<> resource_manager::start_with(Checkpoint checkpoint) {
    prepare_start();
    try {
        if (!handles_.try_acquire_manager_lease()) {
            throw std::logic_error("resource handles are no longer valid");
        }
        registry_lease_acquired_ = true;
        for (const auto classification : all_workload_classes) {
            const auto index = workload_index(classification);
            checkpoint(index);
            const auto capacity = handles_.config().budget(classification);
            if (capacity.value() > seastar::semaphore::max_counter()) {
                throw std::invalid_argument(
                  "workload memory budget exceeds semaphore capacity");
            }
            memory_admissions_[index].emplace(capacity.value());
        }
        register_metrics();
        state_ = resource_manager_state::started;
        return seastar::make_ready_future<>();
    } catch (...) {
        auto failure = std::current_exception();
        try {
            rollback_start();
        } catch (...) {
        }
        return seastar::make_exception_future<>(std::move(failure));
    }
}

inline seastar::semaphore& workload_handle::memory_admission() const {
    assert_live();
    return *memory_;
}

} // namespace kwaque::resource
