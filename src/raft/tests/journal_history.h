#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace kwaque::raft::testing {

// One history of a shard's journal, as bytes: eight of header, then every four
// one call. Every byte string is a history: bytes that are missing are zero, a
// call's code picks a place in a table where the usual calls stand more often,
// and what is past the cap or short of a whole call is not read. A call that
// the groups do not allow when it comes is passed over, so taking bytes away
// leaves a history.
inline constexpr std::size_t journal_history_header_bytes = 8;
inline constexpr std::size_t journal_call_bytes = 4;
inline constexpr std::size_t maximum_journal_calls = 256;
inline constexpr std::uint32_t journal_history_groups = 4;

// What a crash keeps of what was not durable, a part of 512 bytes at a time.
enum class journal_survival : std::uint8_t {
    none,
    all,
    half,
    // Half, and each write in flight with a bit of it changed.
    damaged,
    // Half, in parts smaller than a sector: a device that does not write one
    // whole.
    crumbs
};
inline constexpr std::uint8_t journal_survival_count = 5;
enum class journal_write_fault : std::uint8_t {
    device,
    after_a_part,
    after_the_whole,
    read_only,
    gone,
    space
};
inline constexpr std::uint8_t journal_write_fault_count = 6;

struct journal_history_header final {
    journal_survival survival{journal_survival::none};
    // Blocks damaged before each start that follows a crash.
    std::uint8_t damaged{0};
    // The write of a file, counted from its making, that fails, the first of
    // any file to come to it; and how.
    std::uint8_t failing{0};
    journal_write_fault fault{journal_write_fault::device};
    // Writes that end are not durable: a device that loses what it said it
    // had.
    bool forgets{false};
    // Writes take as long as they are drawn to, so that they end in another
    // order than they were asked in.
    bool uneven{false};
    // The blocks left in the first file when the calls begin, or none for a
    // file that holds nothing.
    std::uint8_t left{0};
    // What picks the blocks to damage, and what the device draws by.
    std::uint32_t places{0};

    // Whether it does only what the journal's guarantees rest on: then a start
    // finds everything that was answered. Else it may refuse, and every group
    // it serves is what it was at some time.
    [[nodiscard]] constexpr bool kept() const noexcept {
        return survival != journal_survival::crumbs && damaged < 2 && !forgets;
    }
    bool operator==(const journal_history_header&) const = default;
};

// `a` picks the group, `b` and `c` what the call says below. A call does not
// wait for the ones before it, nor for its own report.
enum class journal_call : std::uint8_t {
    // `b` % 4 + 1 entries after the last one. `c`: its two low bits their size;
    // 4, a newer term first; 8, a configuration before the others, or behind
    // them with 16 in `b`; 16, by a proposal of the ordinary lane; 32, of the
    // freeing one.
    append,
    // The same in this group and the next, as one batch.
    pair,
    // Entries from an index above the commit on: `b` picks it, `c` as above.
    overwrite,
    // `b` % 3: a newer term with no vote, one with a vote, a later commit; from
    // 128 on a vote in the term it knows, if it gave none. With 4 in `c`,
    // durable with the next write only.
    vote,
    // A snapshot of the entries up to one that `b` picks.
    snapshot,
    // A compaction to where the newest snapshot ends, or `b` entries before.
    // `c` as in vote.
    compact,
    // A snapshot from elsewhere: `b` % 3 picks one that ends below the log's
    // end, at it, or past it; of another log, or from 128 on of this one.
    install,
    // The group leaves, and its next call makes another replica of it.
    clean,
    // Every entry of the group once more, from its first one on.
    carry,
    // A range of entries that `b` and `c` pick.
    read,
    // Waits for every call.
    settle,
    // Lets `a` % 8 + 1 events of the device pass.
    advance,
    restart,
    // The power goes once the device has taken `a` % 16 more changes.
    crash
};
inline constexpr std::array journal_call_codes{
  journal_call::append,    journal_call::append,    journal_call::append,
  journal_call::append,    journal_call::append,    journal_call::append,
  journal_call::pair,      journal_call::pair,      journal_call::pair,
  journal_call::overwrite, journal_call::overwrite, journal_call::overwrite,
  journal_call::vote,      journal_call::vote,      journal_call::vote,
  journal_call::snapshot,  journal_call::snapshot,  journal_call::compact,
  journal_call::compact,   journal_call::install,   journal_call::clean,
  journal_call::carry,     journal_call::read,      journal_call::read,
  journal_call::read,      journal_call::settle,    journal_call::settle,
  journal_call::advance,   journal_call::advance,   journal_call::restart,
  journal_call::crash,     journal_call::crash};

struct journal_call_of final {
    journal_call call{journal_call::append};
    std::uint8_t a{0}, b{0}, c{0};
    bool operator==(const journal_call_of&) const = default;
};
struct journal_history final {
    journal_history_header header;
    std::vector<journal_call_of> calls;
    bool operator==(const journal_history&) const = default;
};

[[nodiscard]] inline journal_history
decode_journal_history(std::span<const std::uint8_t> bytes) {
    const auto at = [&bytes](std::size_t index) {
        return index < bytes.size() ? bytes[index] : std::uint8_t{0};
    };
    journal_history decoded;
    decoded.header = {
      .survival = static_cast<journal_survival>(at(0) % journal_survival_count),
      .damaged = static_cast<std::uint8_t>(at(1) % 3),
      .failing = at(2),
      .fault = static_cast<journal_write_fault>(
        at(3) % journal_write_fault_count),
      .forgets = at(4) % 8 == 7,
      .uneven = at(4) % 8 != 7 && at(4) % 2 != 0,
      .left = static_cast<std::uint8_t>(at(4) / 8),
      .places = static_cast<std::uint32_t>(at(5) | at(6) << 8U | at(7) << 16U)};
    const auto whole = bytes.size() > journal_history_header_bytes
                         ? (bytes.size() - journal_history_header_bytes)
                             / journal_call_bytes
                         : 0;
    const auto count = std::min(whole, maximum_journal_calls);
    decoded.calls.reserve(count);
    for (std::size_t i = 0; i != count; ++i) {
        const auto from = journal_history_header_bytes + i * journal_call_bytes;
        decoded.calls.push_back(
          {journal_call_codes[at(from) % journal_call_codes.size()],
           at(from + 1),
           at(from + 2),
           at(from + 3)});
    }
    return decoded;
}
[[nodiscard]] inline std::vector<std::uint8_t>
encode_journal_history(const journal_history& history) {
    const auto& header = history.header;
    std::vector<std::uint8_t> bytes{
      static_cast<std::uint8_t>(header.survival),
      header.damaged,
      header.failing,
      static_cast<std::uint8_t>(header.fault),
      static_cast<std::uint8_t>(
        (header.forgets  ? 7
         : header.uneven ? 1
                         : 0)
        + 8 * header.left),
      static_cast<std::uint8_t>(header.places),
      static_cast<std::uint8_t>(header.places >> 8U),
      static_cast<std::uint8_t>(header.places >> 16U)};
    for (const auto& one : history.calls)
        bytes.insert(
          bytes.end(),
          {static_cast<std::uint8_t>(
             std::ranges::find(journal_call_codes, one.call)
             - journal_call_codes.begin()),
           one.a,
           one.b,
           one.c});
    return bytes;
}

// A log that fills files and gives them back, beside one that rests.
[[nodiscard]] inline journal_history journal_filling_history() {
    journal_history history;
    auto& calls = history.calls;
    calls = {{journal_call::append, 1, 1}, {journal_call::append, 0, 1}};
    for (std::uint8_t i = 0; i != 12; ++i) {
        calls.push_back({journal_call::append, 0, 3, 3});
        if (i % 3 == 2) calls.push_back({journal_call::append, 1, 0});
        if (i % 4 != 3) continue;
        calls.push_back({journal_call::settle});
        calls.push_back({journal_call::snapshot, 0, 0xfe});
        calls.push_back({journal_call::compact, 0});
        calls.push_back({journal_call::snapshot, 1, 0xff});
        calls.push_back({journal_call::compact, 1});
    }
    return history;
}
// Entries replaced while they are written, votes, and batches of two groups.
[[nodiscard]] inline journal_history journal_replacing_history() {
    return {
      {},
      {{journal_call::append, 0, 3, 1},
       {journal_call::append, 1, 2},
       {journal_call::overwrite, 0, 1, 4},
       {journal_call::pair, 0, 1, 1},
       {journal_call::vote, 0, 0},
       {journal_call::overwrite, 0, 2, 12},
       {journal_call::append, 0, 1, 3},
       {journal_call::settle},
       {journal_call::vote, 1, 1},
       {journal_call::overwrite, 1, 0, 2},
       {journal_call::pair, 1, 3, 18},
       {journal_call::vote, 0, 2, 4},
       {journal_call::overwrite, 0, 1, 1},
       {journal_call::append, 1, 0, 16},
       {journal_call::settle},
       {journal_call::carry, 0},
       {journal_call::append, 0, 1}}};
}
// Ordinary proposals until they wait for room, then ones that free space.
[[nodiscard]] inline journal_history journal_full_history() {
    journal_history history;
    auto& calls = history.calls;
    calls = {
      {journal_call::append, 0, 1},
      {journal_call::append, 1, 1},
      {journal_call::append, 2, 1}};
    for (std::uint8_t i = 0; i != 40; ++i) {
        calls.push_back({journal_call::append, 0, 3, 16 | 3});
        if (i % 4 == 3) calls.push_back({journal_call::advance, 0, 7});
    }
    // The first is too large for what is left of a file.
    calls.push_back({journal_call::append, 1, 3, 32 | 3});
    calls.push_back({journal_call::append, 2, 0, 32});
    calls.push_back({journal_call::settle});
    return history;
}
// Groups that leave and come again, and snapshots from elsewhere.
[[nodiscard]] inline journal_history journal_moving_history() {
    return {
      {},
      {{journal_call::append, 0, 3, 1},
       {journal_call::append, 2, 3, 2},
       {journal_call::settle},
       {journal_call::install, 0, 0},
       {journal_call::append, 0, 1, 1},
       {journal_call::clean, 2},
       {journal_call::append, 2, 2, 1},
       {journal_call::settle},
       {journal_call::install, 2, 2},
       {journal_call::append, 2, 0, 8},
       {journal_call::snapshot, 0, 0xff},
       {journal_call::compact, 0, 0, 4},
       {journal_call::clean, 0},
       {journal_call::settle},
       {journal_call::append, 0, 1, 1},
       {journal_call::install, 0, 1},
       {journal_call::append, 0, 1, 2},
       {journal_call::append, 2, 3},
       {journal_call::settle},
       {journal_call::install, 2, 129},
       {journal_call::restart},
       {journal_call::vote, 2, 0},
       {journal_call::vote, 2, 129},
       {journal_call::append, 2, 16 | 3, 8},
       {journal_call::settle},
       {journal_call::snapshot, 2, 0xff},
       {journal_call::compact, 2, 2},
       {journal_call::read, 2, 0, 255},
       {journal_call::restart}}};
}

} // namespace kwaque::raft::testing
