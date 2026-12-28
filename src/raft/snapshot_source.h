#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/raft/journal_types.h"
#include "src/raft/snapshot_format.h"

#include <cstdint>
#include <memory>
#include <optional>

namespace kwaque::raft {

// What one page of a snapshot holds of its group's state.
struct snapshot_objects final {
    snapshot_class objects;
    std::uint32_t count;
    // Of every object, or 0 where each states its own.
    std::uint32_t width;
    // The first object's ordinal in its class.
    std::uint64_t first;
    // Their encoding, whole and at most snapshot_page_entries_max.
    bytes::fragmented_buffer encoded;
};

// A walk over a group's state as it was when the walk began, while its machine
// goes on to change it. The same state gives the same pages, whatever is done
// to the machine meanwhile. Destroying it ends the walk.
class snapshot_source {
public:
    snapshot_source() = default;
    snapshot_source(const snapshot_source&) = delete;
    snapshot_source& operator=(const snapshot_source&) = delete;
    snapshot_source(snapshot_source&&) = delete;
    snapshot_source& operator=(snapshot_source&&) = delete;
    virtual ~snapshot_source() = default;

    // The next page's objects, the group's own state first, or nothing after
    // the last ones. It fills a page and does not suspend. A native allocation
    // failure throws, and leaves the walk where it was.
    [[nodiscard]] virtual std::optional<snapshot_objects> next() = 0;
};

// How the writing of a group's snapshot ended.
enum class snapshot_end : std::uint8_t {
    // Its marker is durable, and the log gave up the entries that it holds.
    marked,
    // There was nothing to write: the group's newest one holds as much, or the
    // group went on without it.
    unneeded,
    // It was refused space, memory or descriptors. Nothing of it is left, and
    // it may be written again.
    refused,
    // Stopped, or the journal failed.
    stopped
};

// A group's state at the end of a record of its log, where the log tells its
// chain.
struct snapshot_point final {
    snapshot_identity at;
    // In force there.
    group_configuration configuration;
    std::unique_ptr<snapshot_source> state;
    // About what its files take.
    byte_count bytes;
};

} // namespace kwaque::raft
