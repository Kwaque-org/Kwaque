#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/objects.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_pages.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/error.h"
#include "src/runtime/time.h"

#include <seastar/core/future.hh>

#include <absl/container/btree_map.h>

#include <expected>
#include <memory>
#include <optional>

namespace kwaque::metadata {

// A command that no proposer makes, or whose kind this build does not know, in
// a log that was committed.
struct refused_command final {
    raft::group_id group;
    raft::log_index at;
    errc reason;
};

// The state of a shard's groups, as the driver of their logs makes it.
class group_machine final {
public:
    using result_type = std::expected<void, errc>;
    using clock = runtime::wall_time (*)() noexcept;

    explicit group_machine(clock now) noexcept
      : now_(now) {}

    // One nanosecond above the group's command before it at the least, however
    // the clock moved. Whoever proposes to a group knows its state: its first
    // command is applied before there is a second.
    void stamp(const raft::log_command&) noexcept;
    result_type apply(const raft::log_command&) noexcept;
    [[nodiscard]] std::unique_ptr<raft::snapshot_source> walk(raft::group_id);
    [[nodiscard]] byte_count state_bytes(raft::group_id) const noexcept;
    [[nodiscard]] seastar::future<runtime::result<void>>
    restore(raft::group_id, raft::snapshot_pages&);

    // None before the group's first command.
    [[nodiscard]] const group_state* find(raft::group_id) const noexcept;
    // The first of them, after which nothing here is to be used.
    [[nodiscard]] const std::optional<refused_command>&
    refused() const noexcept {
        return refused_;
    }

private:
    struct group final {
        group_objects objects;
        // Of the newest command accepted, applied or not.
        runtime::wall_time stamped;
    };

    clock now_;
    absl::btree_map<raft::group_id, group> groups_;
    std::optional<refused_command> refused_;
};
static_assert(raft::log_machine<group_machine>);

} // namespace kwaque::metadata
