#pragma once

#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/resource/resource_manager.h"
#include "src/resource/workload_class.h"
#include "src/storage/workload_budget.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>

namespace kwaque::storage::testing {

// Whether this build charges and lays out what the cases' exact figures were
// measured under: the native allocator's charge, and Seastar's types at their
// release sizes. A figure a fitting or a plan finds is printed in every build
// and compared with its measured value only here.
#if defined(SEASTAR_DEBUG)
inline constexpr bool measured_layout = false;
#else
inline constexpr bool measured_layout = bytes::native_charge_profile;
#endif
// The descriptors of one of 64 shards under the shipped unit's open-file
// limit (conf/kwaque.service, LimitNOFILE=800000).
inline constexpr std::uint64_t shipped_shard_descriptors = 800'000 / 64;

// Cuts budgets from `manager`'s classes as a broker does, or as one would whose
// build has another allocator.
[[nodiscard]] inline auto manager_cut(
  resource::resource_manager& manager,
  bytes::allocation_charge_fn charge = bytes::charge) {
    return [&manager, charge](
             resource::workload_class of, workload_budget_limits limits) {
        return std::make_unique<workload_budget>(
          manager.acquire_workload(of), limits, charge);
    };
}

// Throws when `budget` holds a task, a byte or a handle.
inline void require_released(const char* name, const workload_budget& budget) {
    const auto held = budget.snapshot();
    if (held.tasks != 0 || held.bytes != 0 || held.handles != 0)
        throw std::runtime_error(
          std::string{"a store left its "} + name + " budget charged");
}

// The limits a test shard's budgets are cut with, by role: those of a shard of
// a few writable segments unless a case names others. The appends' bytes hold
// what a run of the most a segment may hold reserves as it opens; with less, no
// such run is ever held. The readers hold the reads a shard is configured for
// by default: its sealed segments open and a load in every slot.
struct engine_budget_limits final {
    workload_budget_limits appends{
      .tasks = 128, .bytes = byte_count{32_MiB}, .handles = 48};
    workload_budget_limits readers{
      .tasks = 4096, .bytes = byte_count{32_MiB}, .handles = 512};
    workload_budget_limits metadata{
      .tasks = 64, .bytes = byte_count{8_MiB}, .handles = 16};
    workload_budget_limits maintenance{
      .tasks = 64, .bytes = byte_count{8_MiB}, .handles = 16};
    // The foreground class's bytes, for a shard of other classes than the
    // manager's.
    std::optional<byte_count> shared{};
};

// One shard's budgets, each role's its own, cut from the workload class a
// broker cuts it from: the appends and the readers from the foreground class,
// whose bytes the start's lease shares with what the owners hold of the two,
// the metadata and the maintenance from theirs. The lease is cut for each
// engine, once its configuration is fitted.
class engine_budgets final {
public:
    explicit engine_budgets(
      resource::resource_manager& manager,
      const engine_budget_limits& limits = {},
      bytes::allocation_charge_fn charge = bytes::charge)
      : manager_(manager)
      , limits_(limits)
      , charge_(charge)
      , appends_(cut(foreground, limits.appends))
      , readers_(cut(foreground, limits.readers))
      , metadata_(cut(resource::workload_class::metadata, limits.metadata))
      , maintenance_(
          cut(resource::workload_class::maintenance, limits.maintenance))
      , appends(*appends_)
      , readers(*readers_)
      , metadata(*metadata_)
      , maintenance(*maintenance_)
      , shared(limits.shared.value_or(manager.hard_budget(foreground))) {}

    [[nodiscard]] std::unique_ptr<workload_budget>
    cut_lease(workload_budget_limits limits) const {
        return cut(foreground, limits);
    }
    // Budgets of the same limits that have held nothing, whose peaks are the
    // next life's alone.
    [[nodiscard]] engine_budgets renewed() const {
        return engine_budgets{manager_, limits_, charge_};
    }
    // Throws when a role's budget holds anything.
    void require_released() const {
        testing::require_released("appends", appends);
        testing::require_released("readers", readers);
        testing::require_released("metadata", metadata);
        testing::require_released("maintenance", maintenance);
    }

private:
    static constexpr auto foreground
      = resource::workload_class::foreground_protocol;
    [[nodiscard]] std::unique_ptr<workload_budget>
    cut(resource::workload_class of, workload_budget_limits limits) const {
        return manager_cut(manager_, charge_)(of, limits);
    }

    resource::resource_manager& manager_;
    engine_budget_limits limits_;
    bytes::allocation_charge_fn charge_;
    std::unique_ptr<workload_budget> appends_, readers_, metadata_,
      maintenance_;

public:
    workload_budget& appends;
    workload_budget& readers;
    workload_budget& metadata;
    workload_budget& maintenance;
    // The foreground class's bytes (start_share::bytes).
    const byte_count shared;
};

} // namespace kwaque::storage::testing
