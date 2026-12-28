#pragma once

#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/raft/tests/journal_harness.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/tests/journal_simulation.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::raft::testing::journal_simulation {

// One run of a journal as steps of its model. What the journal does is read off
// its device, each write from its bytes as it is asked for and again as it
// ends, and what its callers are told is told here. A run that is traced writes
// records of one block each, each a batch's entry in one group, but where a
// batch of small records is alone in its write. So no write takes two batches
// of one group, whose entries the journal would join in one record.
class journal_trace final {
public:
    static constexpr std::uint32_t groups = 6;
    // Of a file, counted from 1 as groups are.
    struct entry final {
        std::uint32_t group;
        std::uint64_t index, term;
    };

    // Observes the device from now on.
    journal_trace(const simulated& with, fake_shard& shard);
    ~journal_trace();
    journal_trace(const journal_trace&) = delete;
    journal_trace& operator=(const journal_trace&) = delete;

    // Of the next batch accepted, in the order of acceptance: its number.
    std::uint32_t
    accepted(const char* kind, std::vector<entry> entries) noexcept;
    std::uint32_t marked(std::uint32_t group, std::uint64_t index) noexcept;
    // A group's retained log is read, to be written once more; then that is
    // accepted, up to its last entry as `last` says, or refused because the
    // group is no longer what was read.
    void reads(std::uint32_t group) noexcept;
    std::uint32_t carried(entry last) noexcept;
    void dropped(std::uint32_t group) noexcept;
    void answered(std::uint32_t batch) noexcept;
    // Whether no write that was followed has taken the batch yet.
    [[nodiscard]] bool waits(std::uint32_t batch) const noexcept {
        return batch > written_;
    }
    // The chain at the last entry of a batch in a group, by which a summary
    // names it. Groups that begin alike have the same.
    void chain(std::uint32_t batch, std::uint32_t group, entry_chain chain) {
        chains_.insert_or_assign({group, chain.bytes()}, batch);
    }
    // The journal closed; the power went, and its device is as that left it; a
    // block of it was damaged.
    void stopped();
    void lost_power();
    void damage(std::uint32_t file, std::uint64_t block);
    // The process died and not the device, whose power loss left nothing of
    // what was in flight. Of each block of that `given` says whether a start
    // can read it; leave_readable() puts it there once the device is back.
    void died(const std::function<bool()>& given);
    void leave_readable();
    // The blocks that hold something, but those the last power loss cut short:
    // file and block.
    [[nodiscard]] std::vector<std::pair<std::uint32_t, std::uint64_t>>
    held() const;
    // What a start's read made of the device, and what the start serves.
    void read(const journal_report& report);
    void serves(std::uint64_t number, const std::vector<group_log_ptr>& groups);

    // Turns what was observed into steps; on a Seastar thread.
    void follow();
    // The steps so far, as a module that holds them.
    [[nodiscard]] std::string module() const;
    // The files whose first write was asked for.
    [[nodiscard]] std::uint64_t files_begun() const noexcept {
        return files_begun_;
    }
    [[nodiscard]] std::size_t steps() const noexcept { return lines_.size(); }

private:
    struct write_asked final {
        std::uint32_t file;
        std::uint64_t position;
        std::string data;
    };
    struct write_ended final {
        std::uint32_t file;
        std::uint64_t position;
        std::size_t bytes;
    };
    struct flush_ended final {
        std::uint32_t file;
    };
    struct batch_accepted final {
        std::uint32_t batch;
        std::string line;
        // The first entry of each group, or the snapshot's last.
        std::vector<entry> entries;
        bool snapshot;
    };
    struct batch_answered final {
        std::uint32_t batch;
    };
    // A step that is told as it is, behind every batch accepted before it.
    struct told final {
        std::string line;
    };
    using event = std::variant<
      write_asked,
      write_ended,
      flush_ended,
      batch_accepted,
      batch_answered,
      told>;
    // A write whose bytes a power loss may take in part.
    struct open_write final {
        std::uint32_t file;
        std::uint64_t position;
        std::string data;
        // How the model calls it, or nothing for a part of a body, or for what
        // a start zeroes.
        std::string name;
        // It may be read, and no flush covers it yet.
        bool ended{false};
    };

    void on(const write_asked&);
    void on(const write_ended&);
    void on(const flush_ended&);
    void on(const batch_accepted&);
    void on(const batch_answered&);
    void on(const told&);
    void say(std::string line) { lines_.push_back(std::move(line)); }
    // Batches are told where the write that takes them begins: one accepted
    // while a write is made ready, and not in it, was accepted behind it.
    void tell_accepted(std::size_t count);
    [[nodiscard]] std::string records_of(const write_asked&);
    [[nodiscard]] std::uint32_t
    batch_at(std::uint32_t group, entry_chain chain) const;
    [[nodiscard]] std::string visible(std::uint32_t file) const;

    const simulated& with_;
    fake_shard& shard_;
    std::map<std::uint64_t, std::uint32_t> files_;
    std::deque<event> events_;
    std::deque<batch_accepted> waiting_;
    std::vector<std::string> lines_;
    // The files as a power loss leaves them, and what each is.
    std::vector<std::string> durable_;
    std::vector<std::optional<journal_incarnation_id>> incarnations_;
    std::vector<open_write> open_;
    std::set<std::pair<std::uint32_t, std::uint64_t>> cut_short_;
    std::uint32_t batches_{0}, written_{0};
    std::uint64_t files_begun_{0};
    // The batch of an entry, and of a snapshot, by group, index and term.
    std::map<std::array<std::uint64_t, 3>, std::uint32_t> of_entry_;
    std::map<std::array<std::uint64_t, 2>, std::uint32_t> of_snapshot_;
    std::map<std::pair<std::uint32_t, codec::content_digest>, std::uint32_t>
      chains_;
    bool starting_{false};
    // The file that a start goes on in, and where its content ends, until it
    // is flushed.
    std::optional<std::pair<std::uint32_t, std::uint64_t>> head_;
    // Whether what is written is no step of the journal's: damage, or what is
    // asked of a device that is gone.
    bool aside_{false};
};

} // namespace kwaque::raft::testing::journal_simulation
