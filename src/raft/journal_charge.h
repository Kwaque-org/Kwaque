#pragma once

#include "src/raft/journal_files.h"
#include "src/runtime/error.h"
#include "src/storage/workload_budget.h"

namespace kwaque::raft {
// What a shard's journal budget holds, for all that is charged to it: the
// journal's own reservation, a read of the largest record, the zeros its files
// are written over with, a slot for every proposal, and the most that either a
// carry, a snapshot's publication or its reading back takes; or what a start
// reads and repairs it with, where that is more.
[[nodiscard]] runtime::result<storage::workload_charge>
journal_charge(const storage::workload_budget&, const journal_config&);
} // namespace kwaque::raft
