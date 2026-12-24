#pragma once

#include "src/base/units.h"
#include "src/runtime/time.h"
#include "src/storage/local_engine_fitting.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/recovery_successor_contract.h"
#include "src/storage/tests/segment_lifecycle_contract.h"
#include "src/storage/tests/segment_writer_contract.h"
#include "src/storage/tests/wal_writer_contract.h"

namespace kwaque::storage::testing::local_engine_contract {
// An engine's limits under the tests' allocation profile, for two writable
// segments.
inline local_engine_config configuration() {
    local_engine_config config{.wal = wal_writer_contract::configuration()};
    config.commit.outstanding_groups = 2;
    config.commit.maximum_wait = runtime::monotonic_duration{0};
    config.table = segment_lifecycle_contract::configuration();
    config.table.maximum_writable = 2;
    // The bounds these contracts were written for, every portion placed in
    // its segment among them.
    config.append.maximum_segments = 64;
    config.append.maximum_requests = 64;
    config.append.segment_placement_bytes = byte_count{0};
    config.table.maximum_creations = 1;
    config.cache = {.capacity = byte_count{2_MiB}};
    config.writer = segment_writer_contract::configuration();
    config.writer.admission.working_bytes = byte_count{1_MiB};
    config.metadata = store_contract::limits();
    config.decisions.decisions = 16;
    config.merge = recovery_successor_contract::merge_limits();
    config.id_block = 4;
    config.reserved_append_handles = 4;
    // No batch these contracts write is larger (appends::large_value is
    // 40,000 bytes): what a restart's objects are sized for.
    config.maximum_batch_bytes = byte_count{64_KiB};
    return config;
}
// An engine's limits for the cases that need the WAL to grow: small groups
// are placed in the WAL, as by default, and reach their segment later.
inline local_engine_config wal_placed() {
    auto config = configuration();
    config.append.segment_placement_bytes = byte_count{256_KiB};
    return config;
}
} // namespace kwaque::storage::testing::local_engine_contract
