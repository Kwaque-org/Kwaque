#pragma once

#include "src/broker/storage_plan.h"
#include "src/broker/storage_stage.h"
#include "src/config/bootstrap_config.h"
#include "src/resource/resource_config.h"
#include "src/storage/local_store_config.h"
#include "src/storage/tests/local_engine_configuration.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

// What the stage's tests share, on the production file system and on the
// simulated one: the store's three devices and the plan a stage is set up
// with.
namespace kwaque::broker::testing::stage {

// The store's device, which holds its control record and data, and two data
// devices: the last byte of each one's identity.
inline constexpr std::uint8_t store_device = 0x33;
inline constexpr std::uint8_t data_device = 0x55;
inline constexpr std::uint8_t spare_device = 0x66;
// A shard's share of an ordinary open-file limit.
inline constexpr std::uint64_t stage_descriptors = 4096;

inline storage::device_store_id device(std::uint8_t byte) {
    std::array<std::uint8_t, 16> bytes{};
    bytes.fill(byte);
    return storage::device_store_id::make(bytes).value();
}

// A metadata journal of few groups and short files. A stage whose setup is
// given it runs with metadata: its plan has the room.
inline raft::journal_config small_journal(unsigned shards) {
    config::bootstrap_config loaded;
    loaded.metadata.ring_size = 8;
    loaded.metadata.journal_retained_files = 4;
    loaded.metadata.journal_file_bytes = 1_MiB;
    loaded.metadata.cohort_bytes = 256_KiB;
    return journal_configuration(loaded, shards).value();
}

// `setup` given the plan the broker makes of one shard's `classes` for the
// tests' engine, small groups placed in the WAL, and each store device's
// configured index its place in the store.
template<typename Fitting, typename Context>
void planned(
  storage_stage_setup<Context>& setup,
  const budget_cut& cut,
  const resource::resource_config& classes) {
    const auto plan = plan_shard<Fitting>(
      cut,
      classes,
      storage::testing::local_engine_contract::wal_placed(),
      small_journal(1),
      stage_descriptors);
    if (!plan) throw std::runtime_error(describe_refusal(plan.error()));
    setup.configuration = plan->asked;
    setup.limits = plan->limits;
    setup.shared = plan->shared;
    setup.configured_count = static_cast<std::uint32_t>(setup.specs.size());
    for (std::size_t i = 0; i != setup.specs.size(); ++i)
        setup.configured[i] = static_cast<std::uint32_t>(i);
}
} // namespace kwaque::broker::testing::stage
