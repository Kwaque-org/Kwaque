#pragma once

#include "src/broker/damage_marker.h"
#include "src/runtime/error.h"
#include "src/runtime/stall_watch.h"

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace kwaque::broker {

// How a storage failure that the process cannot serve past ends it.
enum class fatal_cause : std::uint8_t {
    // A device it cannot serve without failed: the WAL's or the control
    // record's, or the last data device. Status 1, with no drain, no core and
    // no crash report, whose writer syncs in the data directory, which may be
    // on that device: the service manager restarts the process and the next
    // start decides from its own reads.
    device,
    // The same end where no device failed: an operation storage cannot go on
    // without was refused memory or room, or descriptors were short for too
    // long.
    process,
    // A failure no operation expects: the invariant path, whose crash report
    // and SIGABRT keep what a defect needs.
    defect,
    // Stored bytes that are not what a barrier made durable: the damage
    // marker, then status 13, which nothing restarts past.
    damage,
};

struct fatal_report final {
    fatal_cause cause{fatal_cause::defect};
    // What failed, in a few words with static storage: "wal", "control",
    // "descriptors".
    std::string_view reason;
    std::uint32_t shard{0};
    // The device's index in the configured order: the one that failed, or
    // the one the damage or the defect was met on. A `process` end names
    // none, since none failed.
    std::optional<std::uint32_t> device;
    // The segment it was met in, as its directory is named there; empty for
    // none.
    std::string_view segment;
    std::optional<runtime::operation_error> error;
    // RLIMIT_NOFILE's soft and hard values, for a descriptor shortage.
    struct open_file_limits final {
        std::uint64_t soft{0}, hard{0};
    };
    std::optional<open_file_limits> open_files;
};
// This process's, when they can be read.
[[nodiscard]] std::optional<fatal_report::open_file_limits>
read_open_file_limits() noexcept;

struct fatal_action_config final {
    std::filesystem::path data_directory;
    // Each storage device's directory, in the configured order.
    std::vector<std::filesystem::path> devices;
    // The stamp the stall judge reads for the process's own end
    // (runtime::stall_stamps::ending()). It outlives this object.
    std::atomic<std::uint64_t>& ending;
};

// Called with the exit status after everything an end does and before the
// process ends. Only for tests that hold the end to watch the process while
// it lives.
using fatal_exit_hook = void (*)(int status) noexcept;

// The one way the process ends for a storage failure it cannot serve past,
// from any shard or from the stall judge's thread. Everything it opens and
// writes with is made when it is constructed, so ending allocates nothing,
// takes no lock a shard holds, calls no other shard and runs no destructor or
// shutdown step.
//
// The ending stamp says who ends the process. It is free, held since a time by
// one end or by a start writing its damage marker, or over: whoever makes it
// over ends the process, and nothing follows. An end holds it from before
// anything it does can wait until it makes it over, so the judge reads for how
// long, and makes it over itself once that is past the threshold. A start
// gives it back once its marker is written. Whoever finds it held waits: an
// end's holder ends the process, and a start's is followed by the next end.
//
// Damage is never lost to another end: whoever finds it writes the marker at
// once, whoever holds the stamp, and the stamp's holder waits for it before
// the process ends.
//
// Construct it before anything that can call it starts, and destroy it after
// the last of those stops.
class fatal_action final {
public:
    // The descriptors it holds from its making to its destruction: a listing
    // of the process's descriptors for the ends and one for the judge, the
    // data directory and the one kept for the damage marker.
    static constexpr std::uint64_t held_descriptors = 4;

    // Throws when a descriptor it keeps for an end cannot be opened, and what
    // an allocation throws.
    explicit fatal_action(
      const fatal_action_config& config, fatal_exit_hook hook = nullptr);
    ~fatal_action();
    fatal_action(const fatal_action&) = delete;
    fatal_action& operator=(const fatal_action&) = delete;

    // Writes one line to standard error naming the report, shuts every socket
    // and ends the process by its cause. The first caller's status and line
    // stand: a later one waits for that end.
    [[noreturn]] void end(const fatal_report& report) noexcept;

    // Writes the damage marker while the stall judge watches the write, and
    // returns: a start that found damage then stops what it started and ends
    // with status 13, whatever this answers, unless another end comes first.
    // `what` says what was found, `where` its place and `error` the error.
    // Only the process's first finding is written. Does not return while the
    // judge ends the process for a write it found held.
    [[nodiscard]] damage_marker_outcome mark_damage(
      std::string_view what,
      std::string_view where,
      std::string_view error) noexcept;

    // The stall judge's end, on its own thread, for a write-side operation a
    // device holds too long: every socket shut first, since a process with I/O
    // in flight keeps its descriptors until that I/O completes; then the line,
    // if standard error takes it within a second; then status 1. Never the
    // crash recorder, which syncs in the data directory. While another holds
    // the ending stamp it shuts the sockets and returns: the judge's next
    // readings find either the same operation or that holder held too long
    // (`operation.ending`), whose end this then makes in its place. Its
    // signature is the judge's: `action` is this object.
    static void
    stalled(void* action, const runtime::stalled_operation& operation) noexcept;

private:
    struct storage;
    struct report_words;
    class found_damage;

    void
    describe(const fatal_report& report, report_words& words) const noexcept;
    // Takes the stamp: what it then holds, or nothing while another holds it.
    // `words` is read by the judge if it finds this holder held.
    [[nodiscard]] std::optional<std::uint64_t>
    try_hold(const report_words& words) noexcept;
    [[nodiscard]] std::uint64_t hold(const report_words& words) noexcept;
    // Waits until every marker under way is written. The caller holds the
    // stamp.
    void await_markers() const noexcept;
    // Ends the process as the stamp's holder, or waits for the judge's end.
    [[noreturn]] void finish(int status, std::uint64_t held) noexcept;
    [[noreturn]] void leave(int status) noexcept;
    // Waits for the process to end: the stamp is over.
    [[noreturn]] void await_exit() const noexcept;

    std::unique_ptr<storage> storage_;
    std::vector<std::string> device_paths_;
    std::atomic<std::uint64_t>& ending_;
    // What the stamp's holder would say, on its own stack: it does not return
    // while the judge reads it.
    std::atomic<const report_words*> held_{nullptr};
    // Those who found damage and whose marker is not settled yet.
    std::atomic<std::int32_t> marking_{0};
    prepared_damage_marker marker_;
    fatal_exit_hook hook_;
};

} // namespace kwaque::broker
