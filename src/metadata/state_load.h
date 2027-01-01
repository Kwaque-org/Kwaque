#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/state_account.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/range_descriptor.h"
#include "src/raft/snapshot_format.h"

#include <seastar/core/future.hh>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

namespace kwaque::metadata {

// Why a snapshot whose bytes are the ones that were written is none that this
// build would write: the build that wrote it is wrong, or the one that reads
// it.
enum class snapshot_defect : std::uint8_t {
    // Of a class that this build has no objects for.
    unknown_class,
    // An object is not of its class's bytes, or not within its bounds.
    malformed,
    // Classes, objects or their places do not follow each other.
    out_of_order,
    foreign_group,
    // Objects do not agree with each other: a topic with none of its ranges,
    // or whose ranges are no history, a range that its topic does not list or
    // whose closed segments are not those that it has, a name that two topics
    // have, a time or a command after the group's own.
    unrelated
};
// To follow "a snapshot that".
[[nodiscard]] std::string_view to_string(snapshot_defect) noexcept;

// Makes a group's objects from the pages of its snapshot, given in their order,
// into a group that has none, and charges each as it comes. After a defect it
// is only to be destroyed, with the group.
class state_load final {
public:
    // Both outlive it. The objects are as of the command at `at`.
    state_load(
      group_objects& into, state_account& account, model::log_index at) noexcept
      : into_(into)
      , account_(account)
      , at_(at) {}
    state_load(const state_load&) = delete;
    state_load& operator=(const state_load&) = delete;
    state_load(state_load&&) = delete;
    state_load& operator=(state_load&&) = delete;
    // Gives back what it charged, unless the group was kept.
    ~state_load();

    // Each may throw what an allocation does.
    [[nodiscard]] std::optional<snapshot_defect>
    take(const raft::snapshot_page_head&, const bytes::fragmented_buffer&);
    // After the last page: whether the objects hold of each other. Yields
    // between topics and between ranges.
    [[nodiscard]] seastar::future<std::optional<snapshot_defect>> finish();
    // The group stays as it is, with its charge.
    void keep() noexcept { kept_ = true; }

private:
    [[nodiscard]] std::optional<snapshot_defect>
    take_objects(const raft::snapshot_page_head&, std::span<const char>);
    template<typename Read, typename Put>
    [[nodiscard]] std::optional<snapshot_defect> take_stated(
      std::uint32_t count, std::span<const char>, const Read&, const Put&);
    template<std::size_t Width, typename Read>
    [[nodiscard]] std::optional<snapshot_defect> take_equal(
      const raft::snapshot_page_head&, std::span<const char>, const Read&);
    [[nodiscard]] bool has_its_range(const model::range_place&) const noexcept;
    [[nodiscard]] std::optional<snapshot_defect> put(topic&&);
    [[nodiscard]] std::optional<snapshot_defect> put(topic_range&&);
    [[nodiscard]] std::optional<snapshot_defect> put(range&&);
    [[nodiscard]] std::optional<snapshot_defect> put(const producer&);
    [[nodiscard]] std::optional<snapshot_defect>
    take_segments(std::uint32_t runs, std::span<const char>);
    [[nodiscard]] bool is_whole(const range&) const noexcept;

    group_objects& into_;
    state_account& account_;
    model::log_index at_;
    // What the account holds of it.
    std::uint64_t charged_{0}, producers_{0};
    bool kept_{false};
    raft::snapshot_class class_{raft::snapshot_class::group_state};
    // Of that class, those taken so far, and the last of them.
    std::uint64_t taken_{0};
    std::optional<model::topic_id> last_topic_;
    std::optional<topic_range_key> last_row_;
    std::optional<model::range_id> last_range_, last_listed_;
    std::optional<model::producer_id> last_producer_;
    std::unique_ptr<char[]> page_;
};

} // namespace kwaque::metadata
