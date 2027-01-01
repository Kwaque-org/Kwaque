#pragma once

#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/error.h"
#include "src/codec/xxh3.h"
#include "src/raft/journal_types.h"
#include "src/raft/snapshot_format.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_position.h"
#include "src/storage/storage_scan.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/future.hh>
#include <seastar/util/noncopyable_function.hh>

#include <cstdint>
#include <memory>
#include <optional>

namespace kwaque::raft {

// Opens a file of the journal's directory to be read.
using journal_opener = seastar::noncopyable_function<
  seastar::future<runtime::result<runtime::file>>(runtime::file_name)>;

// What whoever writes a snapshot holds while a file of it is published: a
// page's objects and where they were put together, the page itself, the root's
// table of files and its page.
inline constexpr byte_count snapshot_working_bytes{256_KiB};

// Where a snapshot is not what its marker names.
struct snapshot_damage final {
    // Its ordinal.
    std::uint32_t file;
    runtime::file_position position;
    bool operator==(const snapshot_damage&) const = default;
};

// A snapshot read back from its files, a page at a time and each file once. Its
// marker's digest proves the root page, the root's each file, and each page
// names the snapshot and its own place: so what is given out whole is what was
// written. A page is given out before its file is proven: until next() has
// answered that there is no more, what was made of the pages is not to be used.
class snapshot_pages final {
public:
    // `open`, the budget and `work` outlive it.
    snapshot_pages(
      const group_replica& of,
      const snapshot_reference& reference,
      journal_opener& open,
      storage::workload_budget& budget,
      codec::cooperative_work& work) noexcept
      : of_(of)
      , reference_(reference)
      , open_(open)
      , budget_(budget)
      , work_(work) {}
    snapshot_pages(const snapshot_pages&) = delete;
    snapshot_pages& operator=(const snapshot_pages&) = delete;
    snapshot_pages(snapshot_pages&&) = delete;
    snapshot_pages& operator=(snapshot_pages&&) = delete;
    // Closed.
    ~snapshot_pages();

    // What it holds of `budget` at once, its one handle with it.
    [[nodiscard]] static runtime::result<storage::workload_charge>
    charge(const storage::workload_budget& budget);

    // Reads the root page, before anything else. With a `chain`, the
    // snapshot's is held to it.
    [[nodiscard]] seastar::future<runtime::result<void>>
    open(std::optional<entry_chain> chain);
    // Of the root page.
    [[nodiscard]] const snapshot_identity& identity() const noexcept {
        return *identity_;
    }
    [[nodiscard]] const group_configuration& configuration() const noexcept {
        return root_->configuration;
    }

    // The next page, or none once every page was given out and every file
    // proven. An error is of the files if damage() then says where, and else of
    // the device, the budget or the abort of `work`.
    [[nodiscard]] seastar::future<
      runtime::result<std::optional<decoded_snapshot_page>>>
    next();
    [[nodiscard]] bool ended() const noexcept { return ended_; }
    [[nodiscard]] const std::optional<snapshot_damage>&
    damage() const noexcept {
        return damage_;
    }
    // Where it is: of the page last given out, or being read.
    [[nodiscard]] snapshot_damage at() const noexcept { return at_; }
    [[nodiscard]] seastar::future<> close() noexcept;

private:
    [[nodiscard]] std::unexpected<runtime::operation_error> damaged() noexcept;
    // An error of a decode: of the bytes, or of the reader's own.
    [[nodiscard]] std::unexpected<runtime::operation_error>
    undecoded(const codec::error&) noexcept;
    // Opens the file of that ordinal and reads its [begin, end).
    seastar::future<runtime::result<void>>
    begin(std::uint32_t file, std::uint64_t begin, std::uint64_t end);
    seastar::future<runtime::result<void>> end_file() noexcept;

    group_replica of_;
    snapshot_reference reference_;
    journal_opener& open_;
    storage::workload_budget& budget_;
    codec::cooperative_work& work_;
    std::optional<storage::workload_reservation> held_;
    std::optional<snapshot_root> root_;
    std::optional<snapshot_identity> identity_;
    std::optional<runtime::file> file_;
    std::unique_ptr<storage::scan_reader> reader_;
    // Of the file being read.
    std::optional<codec::xxh3_128_hasher> digest_;
    // The page to be read next.
    snapshot_place place_;
    snapshot_damage at_{};
    std::optional<snapshot_damage> damage_;
    bool ended_{false};
};

} // namespace kwaque::raft
