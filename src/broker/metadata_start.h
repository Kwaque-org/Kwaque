#pragma once

#include "src/base/units.h"
#include "src/broker/start_verdict.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/state_account.h"
#include "src/model/identity.h"
#include "src/model/topic_policy.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace kwaque::broker {

// What a shard's metadata journal has to be of.
struct metadata_shard final {
    model::cluster_id cluster;
    model::broker_id broker;
    std::uint32_t shard{0}, shards{0}, ring_size{0};
    // That the shards' storage takes.
    byte_count maximum_batch{
      model::bounds_of(model::policy_field::maximum_batch_bytes).most};
};
// The groups that live on the shard, in order: the vnodes of the ring that
// leave it over when divided by the shards, and its own catalog.
[[nodiscard]] std::vector<raft::group_id> groups_of(const metadata_shard&);

// What a shard's metadata that was read holds in memory, and the most that a
// start goes on with: what its state has, and what its journal can do without.
struct metadata_memory final {
    byte_count held, most;
    [[nodiscard]] bool fits() const noexcept { return held <= most; }
};
[[nodiscard]] std::string
metadata_memory_text(std::uint32_t shard, const metadata_memory&);

// What one shard's read of its metadata tells the others.
struct metadata_read final {
    metadata_memory memory;
    // What its state may grow to, and what it is planned to hold.
    byte_count room;
    metadata::planned_load planned;
    // The vnodes that it holds.
    std::vector<std::uint32_t> vnodes{};
    // From the shard that holds the vnode which records it: whoever names no
    // tenant is this one.
    std::optional<model::tenant_id> tenant{};
};

// The shard whose metadata holds the most, where that does not fit. The
// memory that it is told to have is enough for every other.
[[nodiscard]] std::optional<std::uint32_t>
  fullest_that_does_not_fit(std::span<const metadata_read>) noexcept;

// Why a shard's start does not go on: what the process does about it, and the
// place of it in words.
struct metadata_refusal final {
    start_verdict verdict;
    std::string text;
    // What the shard met, where that is what refused it.
    std::optional<runtime::operation_error> error{};
};

// The refusal, with the line that tells it: the shard, the verdict's reason,
// what it is of, and why.
[[nodiscard]] metadata_refusal refused_metadata(
  const metadata_shard&,
  start_verdict,
  const runtime::file_path& of,
  std::string_view why);

// Whether a start goes on with the journal that was read, whose commands made
// `machine`. The shards' journals are judged alone: each holds exactly the
// groups that are its own, so that all of them together hold every group once.
[[nodiscard]] std::optional<metadata_refusal> judge_metadata(
  const raft::recovered_journal&,
  const metadata::group_machine&,
  const metadata_shard&,
  const runtime::file_path& directory);

// One of a shard's journal files, or a word for a group, as a line names it.
[[nodiscard]] std::string to_text(const raft::group_id&);
[[nodiscard]] std::string to_text(const raft::journal_damage&);
// What refused something of the journal's: space, descriptors, the budget, or
// the error's own words.
[[nodiscard]] std::string cause_text(const runtime::operation_error&);
// The journal's file and the place in it that an error of its reading names, to
// stand before what is said of it; nothing for one that names none.
[[nodiscard]] std::string place_text(const runtime::operation_error&);

} // namespace kwaque::broker
