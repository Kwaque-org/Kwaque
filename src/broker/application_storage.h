#pragma once

#include "src/broker/application_internal.h"
#include "src/broker/storage_sampling.h"
#include "src/broker/storage_stage.h"
#include "src/resource/resource_manager.h"
#include "src/runtime/sharded_service.h"

#include <memory>
#include <optional>
#include <vector>

namespace kwaque::broker::detail {

static_assert(storage_shard_context<production_storage_context>);

// The storage step's parts, from its start until its rollback, destroyed in
// the reverse of their order: each shard's storage context and the stage's
// setup, which outlive the storage owners; the owners; and, from the space
// step until its rollback, the consensus-critical lease the space sampler's
// passes run in, and the sampler.
struct storage_parts final {
    std::vector<production_storage_context> contexts;
    std::unique_ptr<production_storage_setup> setup;
    std::unique_ptr<runtime::sharded_service<production_storage_shard>> owners;
    std::optional<resource::workload_handle> space_workload;
    std::unique_ptr<storage_sampling<production_storage_context>> space;
};

} // namespace kwaque::broker::detail
