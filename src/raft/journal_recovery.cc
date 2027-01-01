#include "src/raft/journal_recovery.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/bytes/allocation_profile.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/digest.h"
#include "src/codec/limits.h"
#include "src/codec/transaction.h"
#include "src/raft/journal_error.h"
#include "src/raft/record_io.h"
#include "src/runtime/file_error.h"
#include "src/runtime/first_failure.h"
#include "src/storage/local_paths.h"
#include "src/storage/log_tail_scan.h"
#include "src/storage/page_internal.h"
#include "src/storage/storage_scan.h"

#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <exception>
#include <limits>
#include <map>
#include <ranges>
#include <span>
#include <utility>
#include <variant>

namespace kwaque::raft {
namespace {
using runtime::file_position;
using storage::scan_reader;
using storage::scan_slot;
using storage::scan_slot_kind;
using storage::detail::log_object;

// The groups' histories take more than the journal is given for them.
std::unexpected<runtime::operation_error> over_budget() noexcept {
    return runtime::failure(
      runtime::operation_error{
        errc::resource_exhausted, runtime::operation_kind::resource});
}
// The last index of all leaves none to go on at, and no journal writes it.
constexpr bool goes_on(log_index index) noexcept {
    return index.value() != std::numeric_limits<std::uint64_t>::max();
}
constexpr const codec::immutable_object_digest no_digest{
  codec::content_digest{}};

journal_file_context
context_of(const journal_reading& how, journal_incarnation_id use) noexcept {
    return {how.owner, use, how.config.alignment, how.config.ring_size};
}

// Whether the device gave an answer, that it cannot read what it was asked for:
// as good as damaged there, and nothing says that the rest is.
bool unreadable(const runtime::operation_error& why) noexcept {
    return why.code() == errc::io_failure
           && runtime::file_detail(why)
                == runtime::file_failure_detail::device_io;
}

// A device writes a sector whole or not at all.
constexpr std::uint64_t sector = 512;
// What one record's decode holds beside its bytes: its entries' places, or a
// configuration's members, and the lists of its pieces.
constexpr byte_count decode_metadata{128_KiB};
// A read's windows, each one allocation of `piece`: the largest that the budget
// can price.
constexpr storage::scan_reader_limits windows_of(byte_count piece) noexcept {
    return {.window_bytes = piece};
}

// A record of the log, a file's first write apart.
bool is_content(const journal_record& of) noexcept {
    return std::holds_alternative<journal_entries>(of)
           || std::holds_alternative<hard_state_record>(of)
           || std::holds_alternative<snapshot_marker>(of)
           || std::holds_alternative<group_compaction>(of)
           || std::holds_alternative<group_clean>(of);
}
bool begins_file(const journal_record& of) noexcept {
    return std::holds_alternative<journal_file_header>(of)
           || std::holds_alternative<group_summary>(of);
}

// The object `reader` stands at, as a record of this use of the file.
seastar::future<runtime::result<log_object<decoded_journal_record>>>
read_object(
  scan_reader& reader,
  const scan_slot& slot,
  const journal_reading& how,
  std::optional<journal_incarnation_id> use,
  codec::cooperative_work& work) {
    auto bytes = reader.object();
    if (!bytes) co_return runtime::failure(bytes.error());
    bytes::fragmented_buffer_parser input{std::move(*bytes)};
    const auto memory = codec::reserve_decode_input(
      input,
      work.policy(),
      // An object shares the reader's windows, which the codec counts whole
      // though they are the reader's: it is given what the largest take.
      {byte_count{
         2 * slot.prefix->encoded_bytes().value() + 1_MiB
         + decode_metadata.value()},
       decode_metadata,
       bytes::charge},
      {},
      codec::input_boundary::complete);
    if (!memory) co_return refused(memory.error().code());
    auto decoded = co_await decode_journal_record(
      input,
      {.owner = how.owner,
       .file = use,
       .alignment = how.config.alignment,
       .position = slot.position,
       .group = std::nullopt},
      *memory,
      work,
      {.origin = slot.position.value()},
      codec::input_boundary::complete);
    log_object<decoded_journal_record> output;
    if (decoded) {
        output.record.emplace(std::move(*decoded));
        co_return output;
    }
    const auto code = decoded.error().code();
    if (storage::detail::refuses_bytes(code)) {
        auto why = refused(code);
        static_cast<void>(why.error().add_context(
          runtime::operation_context_key::position, slot.position.value()));
        co_return why;
    }
    output.cause = decoded.error();
    co_return output;
}

// Runs `body` over a reader of [begin, end) and closes it whatever comes.
template<typename Body>
seastar::future<runtime::result<void>> over_file(
  runtime::file& file,
  storage::workload_budget& budget,
  std::uint64_t begin,
  std::uint64_t end,
  storage::scan_reader_limits limits,
  Body body) {
    auto made = scan_reader::make(
      file, budget, file_position{begin}, file_position{end}, limits);
    if (!made) co_return runtime::failure(made.error());
    auto reader = std::move(*made);
    runtime::first_failure failed;
    try {
        failed.observe(co_await body(*reader));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    co_await reader->close();
    co_return failed.outcome();
}

bool all_zero(const bytes::fragmented_buffer& data) noexcept {
    return std::ranges::all_of(data, [](const auto part) {
        return std::ranges::all_of(
          std::span<const char>{part.data(), part.size()},
          [](char byte) { return byte == 0; });
    });
}

// What the bytes after a head's content show of how they came to be.
class tail_sight final {
public:
    tail_sight(std::uint64_t begin, std::uint64_t most)
      : begin_(begin)
      , nonzero_end_(begin)
      , claimed_end_(begin)
      , sectors_(static_cast<std::size_t>(most / sector)) {}

    void see(std::uint64_t at, const bytes::fragmented_buffer& data) {
        for (const auto part : data) {
            for (std::size_t i = 0; i < part.size();) {
                const auto position = at + i;
                const auto count = std::min<std::size_t>(
                  part.size() - i, sector - position % sector);
                const auto here = std::span<const char>{part.data() + i, count};
                const auto last = std::ranges::find_if(
                  here | std::views::reverse,
                  [](char byte) { return byte != 0; });
                if (last != std::ranges::rend(here)) {
                    nonzero_end_ = position
                                   + static_cast<std::uint64_t>(
                                     std::ranges::rend(here) - last);
                    mark(position);
                }
                i += count;
            }
            at += part.size();
        }
    }
    // A record says of itself that it ends at `end`, with zeros from `data_end`
    // on.
    void claim(std::uint64_t data_end, std::uint64_t end, bool ends) {
        // More was being written behind one that does not end its write.
        claimed_end_ = std::max(
          claimed_end_,
          ends ? data_end : (end + sector - 1) / sector * sector + sector);
        for (auto from = (data_end + sector - 1) / sector * sector;
             ends && from + sector <= end;
             from += sector)
            mark(from);
    }

    [[nodiscard]] journal_tail shape() const {
        if (nonzero_end_ == begin_) return journal_tail::unwritten;
        const auto end = std::max(nonzero_end_, claimed_end_) - begin_;
        for (std::size_t i = 0; i != sectors_.size() && i * sector < end; ++i)
            if (sectors_[i] == 0) return journal_tail::torn;
        return journal_tail::damaged;
    }
    [[nodiscard]] std::uint64_t nonzero_end() const noexcept {
        return nonzero_end_;
    }

private:
    // Holds something, or is a record's padding.
    void mark(std::uint64_t at) {
        const auto index = static_cast<std::size_t>((at - begin_) / sector);
        if (index < sectors_.size()) sectors_[index] = 1;
    }
    std::uint64_t begin_, nonzero_end_, claimed_end_;
    std::vector<std::uint8_t> sectors_;
};
} // namespace

seastar::future<> recovered_journal::close() noexcept {
    // Read alone: nothing is lost with one that fails.
    static_cast<void>(co_await close_files(state_.files));
}

// One read of a journal, and what it makes of it.
class journal_reader final {
public:
    journal_reader(
      recovered_journal& into,
      const journal_reading& how,
      storage::workload_budget& budget,
      journal_replay* replay,
      codec::cooperative_work& work,
      byte_count piece) noexcept
      : into_(into)
      , how_(how)
      , budget_(budget)
      , replay_(replay)
      , work_(work)
      , piece_(piece)
      , unit_(how.config.alignment.bytes().value()) {}

    seastar::future<runtime::result<void>> read();
    // What a read holds as long as it lasts, and its result until it is taken.
    [[nodiscard]] static runtime::result<byte_count>
    held_bytes(const storage::workload_budget&, const journal_config&);

private:
    // `elsewhere` is a sound header of another store, shard or alignment.
    enum class begins : std::uint8_t { zeros, named, elsewhere, other };
    // One file, by its first record alone.
    struct seen_file final {
        begins as{begins::other};
        journal_file_header header{};
        journal_incarnation_id incarnation;
        codec::immutable_object_digest digest{no_digest};
        std::uint64_t first_end{0};
    };
    static seastar::future<runtime::result<seen_file>> first_record(
      journal_file&,
      const journal_reading&,
      storage::workload_budget&,
      codec::cooperative_work&);
    friend seastar::future<runtime::result<bool>> names_a_use(
      journal_file&,
      const journal_reading&,
      storage::workload_budget&,
      codec::cooperative_work&);
    // A group as the head says it is.
    struct facts final {
        hard_state state;
        log_index first{1}, last;
        log_term last_term, prior_term;
        entry_chain last_chain{empty_chain}, prior_chain{empty_chain};
        std::optional<durable_snapshot> snapshot;
        // The chain at the snapshot's last index: a summary does not say it.
        bool snapshot_chain{false};
        // When the head was begun; none if it is younger.
        std::optional<log_index> at_head;
    };
    // A group in the pass over the files.
    struct replayed final {
        group_log_ptr log;
        // Nothing intact says that what is read is of another replica of the
        // group. A record that says so may be lost, and the chain tells.
        bool live{true};
        // Entries found behind ones that are missing: from where on, and their
        // last one.
        std::optional<log_point> behind;
        log_index behind_last;
        entry_chain behind_chain{empty_chain};
        // At the snapshot's last index, by the last record that held it: a log
        // that is whole in the end holds that one.
        std::optional<entry_chain> snapshot_chain;
        // Entries up to here were applied, and none may be another later on.
        log_index applied;
        std::optional<entry_chain> applied_chain;
        // Entries that go on from others than those held: one of those was
        // replaced, and that is lost.
        bool other_past{false};
        bool differs{false};
        // Its machine did not get the state that its entries go on from.
        std::optional<snapshot_damage> unloaded;
    };

    struct head_format;

    [[nodiscard]] std::uint64_t records_end(std::uint32_t file) const {
        return journal_records_end(files()[file].capacity, byte_count{unit_});
    }
    [[nodiscard]] std::vector<journal_file>& files() const {
        return into_.state_.files;
    }
    [[nodiscard]] journal_report& report() const { return into_.report_; }
    // `file` counts as damaged there.
    void note(
      journal_damage_kind,
      std::uint64_t sequence,
      std::optional<std::uint32_t> file,
      std::uint64_t position,
      std::uint64_t bytes);

    // Everything but the files outside the run.
    seastar::future<runtime::result<void>> look();
    seastar::future<runtime::result<void>> look_at_files();
    // What lies behind a file's first block: the same use of it goes on, that
    // of another header or nothing does, or what does not say.
    enum class behind : std::uint8_t { same, other, unknown };
    seastar::future<runtime::result<behind>> behind_first_block(std::uint32_t);
    seastar::future<runtime::result<void>> tell_copies();
    void judge_without_a_head();
    seastar::future<runtime::result<bool>> find_head();
    seastar::future<runtime::result<bool>> read_head(std::uint32_t file);
    seastar::future<runtime::result<void>> read_footers(std::uint32_t file);
    [[nodiscard]] bool learn(const decoded_journal_record&, bool first_write);
    seastar::future<runtime::result<void>> join_run();
    seastar::future<runtime::result<std::optional<journal_seal>>>
    seal_at(std::uint32_t file, journal_incarnation_id use, file_position end);
    seastar::future<runtime::result<std::optional<file_position>>> sealed_end(
      std::uint32_t file, journal_incarnation_id use, const journal_use& next);
    [[nodiscard]] file_position
    after(const scan_slot&, file_position end) const noexcept;
    [[nodiscard]] static bool
    names(const journal_seal& seal, const journal_use& next) noexcept {
        return seal.successor_sequence == next.sequence
               && seal.successor_header == next.header;
    }
    // Whether a read that failed so is gone on without: what did not read is
    // missed by whatever needs it, and then the read's failure is what ends it.
    [[nodiscard]] bool spares(const runtime::operation_error& why) {
        if (!unreadable(why)) return false;
        if (!unread_) unread_ = why;
        return true;
    }
    seastar::future<runtime::result<std::size_t>> choose_start();
    // Whether every group's needed entries were written after the file began.
    seastar::future<runtime::result<bool>> begins_late_enough(std::uint32_t);
    seastar::future<runtime::result<void>> look_at_seals(std::size_t start);
    seastar::future<runtime::result<void>> restore_groups();
    seastar::future<runtime::result<void>> load_snapshots();
    // One group's, or where it is not what the head names.
    seastar::future<runtime::result<std::optional<snapshot_damage>>>
    load_snapshot(facts&, const group_log&);
    seastar::future<runtime::result<void>> pass_over(std::size_t at);
    seastar::future<runtime::result<void>> pass_over_records(
      scan_reader&, const journal_use&, std::optional<std::uint64_t>& stopped);
    seastar::future<runtime::result<void>>
    take(decoded_journal_record&, const journal_use&);
    seastar::future<runtime::result<void>> take_entries(
      journal_entries&, model::file_byte_span extent, const journal_use&);
    // The chain before an entry that the log holds.
    seastar::future<runtime::result<entry_chain>>
    chain_before(const group_log&, log_index);
    [[nodiscard]] runtime::result<journal_change> change_of(
      replayed&,
      journal_entries&,
      log_index from,
      entry_chain before,
      model::file_byte_span,
      const journal_use&);
    void cut_back(replayed&, log_index from);
    seastar::future<runtime::result<void>> judge(std::size_t start);
    void judge_group(const group_id&, const facts&, replayed&);
    seastar::future<runtime::result<void>> sort_the_rest();
    void add(byte_count more) noexcept {
        auto& held = into_.state_.history_held;
        held = byte_count{held.value() + more.value()};
    }
    void drop(byte_count less) noexcept {
        auto& held = into_.state_.history_held;
        held = byte_count{held.value() - less.value()};
    }

    recovered_journal& into_;
    const journal_reading& how_;
    storage::workload_budget& budget_;
    journal_replay* replay_;
    codec::cooperative_work& work_;
    byte_count piece_;
    std::uint64_t unit_;

    std::vector<seen_file> seen_;
    std::map<group_id, facts> facts_;
    // As they were before the write being read, which counts only once it is
    // whole.
    std::map<group_id, std::optional<facts>> before_;
    std::map<group_id, replayed> groups_;
    std::vector<journal_entry_view> views_;
    // Of the head: what it says contradicts itself, it was left, a start served
    // on it, and nothing tells the number of the last one that did.
    bool contradicts_{false}, sealed_{false}, served_{false},
      footers_lost_{false};
    // A file is another journal's; one is not of the size its header says, or
    // is there twice.
    bool foreign_{false}, unusable_{false};
    // The file being read.
    std::uint32_t at_{0};
    // The first read that failed for the place it was of.
    std::optional<runtime::operation_error> unread_;
    // Of each file by its sequence, the damaged places.
    std::map<std::uint64_t, std::uint64_t> damages_;
};

void journal_reader::note(
  journal_damage_kind kind,
  std::uint64_t sequence,
  std::optional<std::uint32_t> file,
  std::uint64_t position,
  std::uint64_t bytes) {
    auto& kept = report().damage;
    const auto number = file ? std::optional{files()[*file].number}
                             : std::nullopt;
    // Damage that goes on is one.
    if (!kept.empty()) {
        auto& last = kept.back();
        if (
          kind == journal_damage_kind::record && last.kind == kind
          && last.sequence == sequence && last.file == number
          && last.position.value() + last.bytes.value() == position) {
            last.bytes = byte_count{last.bytes.value() + bytes};
            return;
        }
    }
    ++report().damages;
    ++damages_[sequence];
    if (kept.size() == journal_damage_kept) return;
    kept.push_back(
      {kind, sequence, number, file_position{position}, byte_count{bytes}});
}

seastar::future<runtime::result<void>> journal_reader::read() {
    if (auto looked = co_await look(); !looked) {
        auto why = looked.error();
        static_cast<void>(why.add_context(
          runtime::operation_context_key::stable_id, files()[at_].number));
        co_return runtime::failure(std::move(why));
    }
    if (unread_ && report().verdict != journal_verdict::sound)
        co_return runtime::failure(*unread_);
    co_return co_await sort_the_rest();
}

seastar::future<runtime::result<void>> journal_reader::look() {
    if (auto looked = co_await look_at_files(); !looked) co_return looked;
    if (unusable_) {
        report().verdict = journal_verdict::lost;
        co_return runtime::result<void>{};
    }
    const auto found = co_await find_head();
    if (!found) co_return runtime::failure(found.error());
    if (!*found) {
        judge_without_a_head();
        co_return runtime::result<void>{};
    }
    if (auto joined = co_await join_run(); !joined) co_return joined;
    const auto start = co_await choose_start();
    if (!start) co_return runtime::failure(start.error());
    if (auto looked = co_await look_at_seals(*start); !looked) co_return looked;
    if (auto restored = co_await restore_groups(); !restored)
        co_return restored;
    if (replay_)
        if (auto loaded = co_await load_snapshots(); !loaded) co_return loaded;
    for (auto at = *start; at != into_.state_.run.size(); ++at)
        if (auto passed = co_await pass_over(at); !passed) co_return passed;
    co_return co_await judge(*start);
}

// A header is one sector, so that no crash leaves another one than was written
// and no file that was begun leaves the set without one.
void journal_reader::judge_without_a_head() {
    bool unmade = true;
    for (std::uint32_t file = 0; file != files().size(); ++file) {
        const auto& seen = seen_[file];
        if (seen.as == begins::zeros) continue;
        unmade = false;
        if (seen.as != begins::elsewhere)
            note(
              journal_damage_kind::file_begin,
              seen.header.sequence,
              file,
              0,
              unit_);
    }
    report().verdict = unmade ? journal_verdict::unmade : journal_verdict::lost;
}

seastar::future<runtime::result<void>> journal_reader::look_at_files() {
    for (std::uint32_t file = 0; file != files().size(); ++file) {
        at_ = file;
        auto seen = co_await first_record(files()[file], how_, budget_, work_);
        if (!seen && !spares(seen.error()))
            co_return runtime::failure(seen.error());
        seen_.push_back(seen ? std::move(*seen) : seen_file{});
        const auto& now = seen_.back();
        if (now.as == begins::named || now.as == begins::elsewhere)
            report().begun = true;
        // A file of the log keeps the size it was begun with, and the journal
        // would write over all of it again.
        if (
          now.as == begins::named
          && now.header.capacity != files()[file].capacity) {
            unusable_ = true;
            note(
              journal_damage_kind::file_size,
              now.header.sequence,
              file,
              files()[file].capacity.value(),
              0);
        }
        // Not this journal's to write over, whatever it is doing here.
        if (seen_.back().as == begins::elsewhere) {
            foreign_ = true;
            note(journal_damage_kind::foreign_file, 0, file, 0, unit_);
        }
    }
    co_return co_await tell_copies();
}

// Each use of a file has an incarnation of its own, and two files that begin
// with one are a file and a copy of it or of its header: a write that went to
// another place. The header is the file's own where the same use goes on behind
// it. In each other one it is damage to that file alone, if what lies there
// surely is not of that use; else nothing says which one the journal wrote.
seastar::future<runtime::result<void>> journal_reader::tell_copies() {
    for (std::uint32_t first = 0; first != files().size(); ++first) {
        std::vector<std::uint32_t> copies;
        for (std::uint32_t file = first; file != files().size(); ++file)
            if (
              seen_[first].as == begins::named
              && seen_[file].as == begins::named
              && seen_[file].incarnation == seen_[first].incarnation)
                copies.push_back(file);
        if (copies.size() < 2) continue;
        std::optional<std::uint32_t> own;
        bool told = true;
        for (const auto file : copies) {
            at_ = file;
            const auto next = co_await behind_first_block(file);
            if (!next) co_return runtime::failure(next.error());
            told = told && *next != behind::unknown
                   && (*next != behind::same || !own);
            if (*next == behind::same) own = file;
        }
        for (const auto file : copies) {
            if (told && own) {
                if (file != *own) seen_[file] = {};
                continue;
            }
            unusable_ = true;
            if (file != first)
                note(
                  journal_damage_kind::copied_file,
                  seen_[file].header.sequence,
                  file,
                  0,
                  unit_);
        }
        if (unusable_) co_return runtime::result<void>{};
    }
    co_return runtime::result<void>{};
}

// The first sound record past the header's block tells, since a block is what
// goes astray, with whatever was written in it behind the header.
seastar::future<runtime::result<journal_reader::behind>>
journal_reader::behind_first_block(std::uint32_t file) {
    std::optional<behind> found;
    bool doubt = false;
    const auto read = co_await over_file(
      files()[file].file,
      budget_,
      0,
      records_end(file),
      windows_of(piece_),
      [&](this auto, scan_reader& reader)
        -> seastar::future<runtime::result<void>> {
          while (!found) {
              const auto slot = co_await reader.next(work_);
              if (!slot) co_return runtime::failure(slot.error());
              if (slot->kind == scan_slot_kind::end) break;
              const bool past = slot->position.value() >= unit_;
              if (past && slot->kind == scan_slot_kind::zero) break;
              if (past && slot->kind == scan_slot_kind::object) {
                  const auto object = co_await read_object(
                    reader, *slot, how_, seen_[file].incarnation, work_);
                  if (!object) co_return runtime::failure(object.error());
                  if (object->record)
                      found = behind::same;
                  else if (object->cause->code() == errc::wrong_context)
                      found = behind::other;
              }
              doubt = doubt || (past && !found);
              if (
                auto moved = reader.skip_to(after(*slot, reader.end())); !moved)
                  co_return moved;
          }
          co_return runtime::result<void>{};
      });
    if (!read) {
        if (!spares(read.error())) co_return runtime::failure(read.error());
        doubt = true;
    }
    co_return found.value_or(doubt ? behind::unknown : behind::other);
}

seastar::future<runtime::result<journal_reader::seen_file>>
journal_reader::first_record(
  journal_file& file,
  const journal_reading& how,
  storage::workload_budget& budget,
  codec::cooperative_work& work) {
    seen_file seen;
    const auto unit = how.config.alignment.bytes();
    const auto read = co_await over_file(
      file.file,
      budget,
      0,
      std::min(file.capacity, unit).value(),
      {.window_bytes = unit, .read_ahead = 0},
      [&](this auto, scan_reader& reader)
        -> seastar::future<runtime::result<void>> {
          const auto slot = co_await reader.next(work);
          if (!slot) co_return runtime::failure(slot.error());
          if (slot->kind == scan_slot_kind::zero) seen.as = begins::zeros;
          if (slot->kind != scan_slot_kind::object)
              co_return runtime::result<void>{};
          auto bytes = reader.object();
          if (!bytes) co_return runtime::failure(bytes.error());
          const auto digest = co_await storage::detail::hash_exact(
            *bytes, work, {});
          if (!digest) co_return refused(digest.error().code());
          const auto object = co_await read_object(
            reader, *slot, how, std::nullopt, work);
          if (!object) co_return runtime::failure(object.error());
          if (!object->record) {
              // The sums of such a one hold, so that its kind is known.
              const auto claim = claim_of(*bytes, how.config.alignment);
              if (
                object->cause->code() == errc::wrong_context && claim
                && claim->kind
                     == std::to_underlying(journal_record_kind::file_header))
                  seen.as = begins::elsewhere;
              co_return runtime::result<void>{};
          }
          const auto* header = std::get_if<journal_file_header>(
            &object->record->value);
          if (!header) co_return runtime::result<void>{};
          seen.as = begins::named;
          seen.header = *header;
          seen.incarnation = object->record->file;
          seen.digest = *digest;
          co_return runtime::result<void>{};
      });
    if (!read) co_return runtime::failure(read.error());
    co_return seen;
}

seastar::future<runtime::result<bool>> names_a_use(
  journal_file& file,
  const journal_reading& how,
  storage::workload_budget& budget,
  codec::cooperative_work& work) {
    const auto seen = co_await journal_reader::first_record(
      file, how, budget, work);
    if (!seen) co_return runtime::failure(seen.error());
    co_return seen->as == journal_reader::begins::named
      || seen->as == journal_reader::begins::elsewhere;
}

// The head's records as the passes over a log's last file read them. The first
// one learns what the head says of every group.
struct journal_reader::head_format final {
    using record = decoded_journal_record;

    journal_reader& of;
    journal_incarnation_id use;
    bool learning{true};
    tail_sight* sight{nullptr};
    // Where the first write ends, once it was seen whole, and the most that a
    // record of the content says was durable.
    std::uint64_t first_end{0};
    file_position certified;

    seastar::future<runtime::result<log_object<record>>>
    read(scan_reader& reader, const scan_slot& slot) {
        auto object = co_await read_object(
          reader, slot, of.how_, use, of.work_);
        if (!object || !object->record) co_return object;
        const auto& held = *object->record;
        if (std::holds_alternative<journal_seal>(held.value)) of.sealed_ = true;
        if (learning && written_here(held, slot.position)) {
            certified = std::max(certified, held.stamps.certified_end);
            if (!of.learn(held, first_end == 0)) of.contradicts_ = true;
            if (held.stamps.ends_write) {
                of.before_.clear();
                if (first_end == 0) first_end = held.extent.end().value();
            }
        }
        co_return object;
    }
    // A seal is where the content ends, and a file is begun once.
    [[nodiscard]] bool
    written_here(const record& held, file_position at) const noexcept {
        return first_end == 0 || at.value() < first_end
                 ? begins_file(held.value)
                 : is_content(held.value);
    }
    [[nodiscard]] static bool ends_write(const record& held) noexcept {
        return held.stamps.ends_write;
    }
    [[nodiscard]] static file_position
    certified_end(const record& held) noexcept {
        return held.stamps.certified_end;
    }
    seastar::future<runtime::result<void>>
    passed(scan_reader& reader, const scan_slot& slot, file_position next) {
        const auto at = slot.position.value();
        auto bytes = co_await reader.bytes(
          byte_count{next.value() - at}, of.work_);
        if (!bytes) co_return runtime::failure(bytes.error());
        sight->see(at, *bytes);
        if (slot.kind == scan_slot_kind::object)
            if (const auto claim = claim_of(*bytes, of.how_.config.alignment))
                sight->claim(
                  at + claim->data.value(), next.value(), claim->ends_write);
        co_return runtime::result<void>{};
    }
};

seastar::future<runtime::result<bool>> journal_reader::find_head() {
    std::vector<std::uint32_t> begun;
    for (std::uint32_t file = 0; file != files().size(); ++file)
        if (seen_[file].as == begins::named) begun.push_back(file);
    std::ranges::sort(begun, std::ranges::greater{}, [this](auto file) {
        return seen_[file].header.sequence;
    });
    // One whose first write is not whole was being begun when a crash came, and
    // nothing in it was reported; or it was damaged, which the seal of the file
    // before it says.
    for (const auto file : begun) {
        const auto whole = co_await read_head(file);
        if (!whole) co_return runtime::failure(whole.error());
        if (*whole) co_return true;
    }
    co_return false;
}

seastar::future<runtime::result<bool>>
journal_reader::read_head(std::uint32_t file) {
    facts_.clear();
    before_.clear();
    contradicts_ = sealed_ = served_ = footers_lost_ = false;
    at_ = file;
    auto& seen = seen_[file];
    head_format format{.of = *this, .use = seen.incarnation};
    const file_position end{records_end(file)};
    const auto content = co_await storage::detail::scan_log_content(
      files()[file].file,
      budget_,
      format,
      file_position{},
      end,
      false,
      windows_of(piece_),
      work_);
    if (!content) co_return runtime::failure(content.error());
    // The write that was not whole says nothing.
    for (auto& [id, was] : before_) {
        if (was)
            facts_.insert_or_assign(id, std::move(*was));
        else
            facts_.erase(id);
    }
    before_.clear();
    if (format.first_end == 0) co_return false;
    seen.first_end = format.first_end;

    auto proven = std::max(file_position{format.first_end}, format.certified);
    format.learning = false;
    tail_sight sight{
      content->end.value(), how_.config.cohort_bytes.value() + unit_};
    format.sight = &sight;
    const auto probed = co_await over_file(
      files()[file].file,
      budget_,
      content->end.value(),
      end.value(),
      windows_of(piece_),
      [&](this auto, scan_reader& reader)
        -> seastar::future<runtime::result<void>> {
          const auto survives = [](const scan_slot&, const auto&) {
              return seastar::make_ready_future<runtime::result<bool>>(true);
          };
          const auto done = co_await storage::detail::probe_log_tail(
            reader,
            format,
            byte_count{unit_},
            work_,
            content->stopped,
            proven,
            survives);
          if (!done) co_return runtime::failure(done.error());
          co_return runtime::result<void>{};
      });
    if (!probed) co_return runtime::failure(probed.error());

    into_.state_.run.push_back(
      {file,
       seen.header.sequence,
       seen.incarnation,
       seen.digest,
       content->end});
    report().tail = sight.shape();
    report().tail_end = file_position{
      (sight.nonzero_end() + unit_ - 1) / unit_ * unit_};
    report().start_number = seen.header.start_number;
    report().files.push_back(
      {files()[file].number, seen.header.sequence, content->end, proven});
    if (auto read = co_await read_footers(file); !read)
        co_return runtime::failure(read.error());
    co_return true;
}

seastar::future<runtime::result<void>>
journal_reader::read_footers(std::uint32_t file) {
    struct said final {
        std::uint32_t place;
        // Neither of one that does not read.
        std::uint64_t number{0}, end{0};
    };
    std::array<said, journal_footers> found{{{0}, {1}, {2}}};
    std::uint32_t unreadable = 0;
    const auto begin = records_end(file);
    const auto read = co_await over_file(
      files()[file].file,
      budget_,
      begin,
      files()[file].capacity.value(),
      {.window_bytes = byte_count{unit_}, .read_ahead = 0},
      [&](this auto, scan_reader& reader)
        -> seastar::future<runtime::result<void>> {
          for (auto& one : found) {
              const file_position at{begin + one.place * unit_};
              if (auto moved = reader.skip_to(at); !moved) co_return moved;
              const auto slot = co_await reader.next(work_);
              if (!slot) co_return runtime::failure(slot.error());
              const journal_footer* footer = nullptr;
              log_object<decoded_journal_record> object;
              if (slot->kind == scan_slot_kind::object) {
                  auto held = co_await read_object(
                    reader, *slot, how_, seen_[file].incarnation, work_);
                  if (!held) co_return runtime::failure(held.error());
                  object = std::move(*held);
                  if (object.record)
                      footer = std::get_if<journal_footer>(
                        &object.record->value);
              }
              if (footer) {
                  served_ = true;
                  one.number = footer->start_number;
                  one.end = object.record->stamps.certified_end.value();
                  continue;
              }
              if (slot->kind == scan_slot_kind::zero) {
                  const auto bytes = co_await reader.bytes(
                    byte_count{unit_}, work_);
                  if (!bytes) co_return runtime::failure(bytes.error());
                  if (all_zero(*bytes)) continue;
              }
              ++unreadable;
          }
          co_return runtime::result<void>{};
      });
    if (!read) co_return read;
    auto& kept = report();
    for (const auto& one : found) {
        kept.start_number = std::max(kept.start_number, one.number);
        kept.files.back().proven_end = std::max(
          kept.files.back().proven_end, file_position{one.end});
    }
    // The one being written over when the power goes may be neither what it was
    // nor what it was to be; no crash leaves two so.
    footers_lost_ = unreadable == journal_footers;
    if (unreadable > 1)
        note(
          journal_damage_kind::footers,
          seen_[file].header.sequence,
          file,
          begin,
          journal_footers * unit_);
    std::ranges::sort(found, {}, [](const said& one) {
        return std::pair{one.number, one.end};
    });
    std::ranges::transform(found, into_.footers_.begin(), &said::place);
    co_return read;
}

// What a record of the head says of its group. False where it contradicts what
// the head said before: nothing that a journal wrote.
bool journal_reader::learn(
  const decoded_journal_record& record, bool first_write) {
    return std::visit(
      [&]<typename T>(const T& what) -> bool {
          if constexpr (std::same_as<T, journal_file_header>) {
              return true;
          } else if constexpr (
            std::same_as<T, journal_seal> || std::same_as<T, journal_footer>) {
              return false;
          } else {
              group_id id{};
              if constexpr (std::same_as<T, journal_entries>)
                  id = what.group();
              else
                  id = what.group;
              if (
                id.kind == group_kind::vnode
                && id.number >= how_.config.ring_size)
                  report().outside_ring = id;
              const auto held = facts_.find(id);
              const bool there = held != facts_.end();
              if (!before_.contains(id))
                  before_.emplace(
                    id, there ? std::optional{held->second} : std::nullopt);
              if constexpr (std::same_as<T, group_summary>) {
                  if (there || !first_write || !goes_on(what.last_index))
                      return false;
                  if (facts_.size() == how_.config.groups) return false;
                  facts of{
                    .state = what.state,
                    .first = what.first_index,
                    .last = what.last_index,
                    .last_term = what.last_term,
                    .prior_term = what.prior_term,
                    .last_chain = what.last_chain,
                    .prior_chain = what.prior_chain,
                    .at_head = what.last_index};
                  if (what.snapshot)
                      of.snapshot = durable_snapshot{
                        *what.snapshot, empty_chain, *what.configuration};
                  facts_.emplace(id, std::move(of));
                  return true;
              } else if constexpr (std::same_as<T, hard_state_record>) {
                  if (!there) {
                      if (facts_.size() == how_.config.groups) return false;
                      facts_.emplace(id, facts{.state = what.state});
                      return true;
                  }
                  auto& of = held->second;
                  if (
                    of.state.replica != what.state.replica
                    || what.state.term < of.state.term)
                      return false;
                  of.state = what.state;
                  return true;
              } else {
                  if (!there) return false;
                  auto& of = held->second;
                  if constexpr (std::same_as<T, group_clean>) {
                      facts_.erase(held);
                      return true;
                  } else if constexpr (std::same_as<T, group_compaction>) {
                      if (what.index < of.first || what.index > of.last)
                          return false;
                      of.first = next(what.index);
                      of.prior_term = what.term;
                      of.prior_chain = what.chain;
                      return of.last >= of.first
                             || (of.last_chain == what.chain
                                 && of.last_term == what.term);
                  } else if constexpr (std::same_as<T, snapshot_marker>) {
                      const auto at = what.snapshot.last_index;
                      if (!goes_on(at)) return false;
                      if (of.snapshot && at <= of.snapshot->snapshot.last_index)
                          return false;
                      of.snapshot = durable_snapshot{
                        what.snapshot, what.chain, what.configuration};
                      of.snapshot_chain = true;
                      if (what.kind == snapshot_marker_kind::taken)
                          return at <= of.last && next(at) >= of.first;
                      of.first = next(at);
                      of.last = at;
                      of.last_term = of.prior_term = what.snapshot.last_term;
                      of.last_chain = of.prior_chain = what.chain;
                      return true;
                  } else {
                      if (
                        !goes_on(what.last_index())
                        || what.first_index() < of.first
                        || what.first_index() > next(of.last))
                          return false;
                      of.last = what.last_index();
                      of.last_term = what.entries().back().head.term;
                      of.last_chain = what.chain();
                      return true;
                  }
              }
          }
      },
      record.value);
}

// The files before the head, back to the oldest that joins. Two things join
// one: the header of the file after it, which says where it ends, and its own
// seal, which says what follows. Where the header of either file is damaged the
// seal alone does: all that they hold may be there.
seastar::future<runtime::result<void>> journal_reader::join_run() {
    auto& run = into_.state_.run;
    while (run.front().sequence > 1) {
        const auto first = run.front();
        std::optional<journal_use> before;
        if (const auto named = seen_[first.file].header.predecessor) {
            const auto end = named->sealed_end;
            const auto joins = [&](std::uint32_t file) {
                if (end.value() <= records_end(file))
                    before = journal_use{
                      file,
                      first.sequence - 1,
                      named->file,
                      named->header,
                      end};
            };
            for (std::uint32_t file = 0; file != seen_.size(); ++file) {
                const auto& seen = seen_[file];
                if (
                  seen.as == begins::named
                  && seen.header.sequence + 1 == first.sequence
                  && seen.incarnation == named->file
                  && seen.digest == named->header)
                    joins(file);
            }
            for (std::uint32_t file = 0; file != seen_.size() && !before;
                 ++file) {
                const auto as = seen_[file].as;
                if (as != begins::other && as != begins::zeros) continue;
                const auto seal = co_await seal_at(file, named->file, end);
                if (!seal) co_return runtime::failure(seal.error());
                if (*seal && names(**seal, first)) joins(file);
            }
        } else {
            for (std::uint32_t file = 0; file != seen_.size() && !before;
                 ++file) {
                const auto& seen = seen_[file];
                if (
                  seen.as != begins::named
                  || seen.header.sequence + 1 != first.sequence)
                    continue;
                const auto end = co_await sealed_end(
                  file, seen.incarnation, first);
                if (!end) co_return runtime::failure(end.error());
                if (*end)
                    before = journal_use{
                      file,
                      seen.header.sequence,
                      seen.incarnation,
                      seen.digest,
                      **end};
            }
        }
        if (!before) co_return runtime::result<void>{};
        seen_[before->file].incarnation = before->incarnation;
        run.insert(run.begin(), *before);
        report().files.insert(
          report().files.begin(),
          {files()[before->file].number,
           before->sequence,
           before->end,
           before->end});
    }
    co_return runtime::result<void>{};
}

// Where the file's seal stands that names `next`, if it has one: found from its
// beginning on, since the file after it does not say.
seastar::future<runtime::result<std::optional<file_position>>>
journal_reader::sealed_end(
  std::uint32_t file, journal_incarnation_id use, const journal_use& next) {
    std::optional<file_position> found;
    const auto read = co_await over_file(
      files()[file].file,
      budget_,
      0,
      records_end(file),
      windows_of(piece_),
      [&](this auto, scan_reader& reader)
        -> seastar::future<runtime::result<void>> {
          while (!found) {
              const auto slot = co_await reader.next(work_);
              if (!slot) co_return runtime::failure(slot.error());
              if (slot->kind == scan_slot_kind::end) break;
              const auto at = slot->position;
              const bool object = slot->kind == scan_slot_kind::object;
              if (object) {
                  const auto read = co_await read_object(
                    reader, *slot, how_, use, work_);
                  if (!read) co_return runtime::failure(read.error());
                  const auto* seal = read->record ? std::get_if<journal_seal>(
                                                      &read->record->value)
                                                  : nullptr;
                  if (seal && names(*seal, next)) found = at;
              }
              if (
                auto moved = reader.skip_to(after(*slot, reader.end())); !moved)
                  co_return moved;
          }
          co_return runtime::result<void>{};
      });
    if (!read && !spares(read.error()))
        co_return runtime::failure(read.error());
    co_return found;
}

// Where the next record may begin. One whose envelope's head holds says where
// it ends, whatever is wrong with it; behind anything else the next write
// begins at a boundary.
file_position
journal_reader::after(const scan_slot& slot, file_position end) const noexcept {
    const auto at = slot.position.value();
    return file_position{
      slot.kind == scan_slot_kind::object
        ? at + slot.prefix->encoded_bytes().value()
        : std::min(end.value(), (at / unit_ + 1) * unit_)};
}

seastar::future<runtime::result<std::size_t>> journal_reader::choose_start() {
    const auto& run = into_.state_.run;
    // The newest file that every group's needed entries were written after.
    if (std::ranges::all_of(facts_, [](const auto& held) {
            return !held.second.at_head
                   || *held.second.at_head < held.second.first;
        }))
        co_return run.size() - 1;
    for (auto at = run.size() - 1; at-- != 0;) {
        const auto late = co_await begins_late_enough(run[at].file);
        if (!late) co_return runtime::failure(late.error());
        if (*late) co_return at;
    }
    co_return std::size_t{0};
}

seastar::future<runtime::result<bool>>
journal_reader::begins_late_enough(std::uint32_t file) {
    bool late = true, whole = false;
    const auto read = co_await over_file(
      files()[file].file,
      budget_,
      0,
      std::min(
        journal_first_write_max(how_.config.alignment, how_.config.groups),
        records_end(file)),
      windows_of(piece_),
      [&](this auto, scan_reader& reader)
        -> seastar::future<runtime::result<void>> {
          while (late && !whole) {
              const auto slot = co_await reader.next(work_);
              if (!slot) co_return runtime::failure(slot.error());
              if (slot->kind != scan_slot_kind::object) break;
              const auto object = co_await read_object(
                reader, *slot, how_, seen_[file].incarnation, work_);
              if (!object) co_return runtime::failure(object.error());
              if (!object->record || !begins_file(object->record->value)) break;
              if (
                const auto* summary = std::get_if<group_summary>(
                  &object->record->value)) {
                  const auto held = facts_.find(summary->group);
                  late = held == facts_.end()
                         || held->second.state.replica != summary->state.replica
                         || summary->last_index < held->second.first;
              }
              whole = object->record->stamps.ends_write;
              if (auto moved = reader.advance(); !moved) co_return moved;
          }
          co_return runtime::result<void>{};
      });
    if (!read && !spares(read.error()))
        co_return runtime::failure(read.error());
    const bool enough = read && late && whole;
    co_return enough;
}

// The seal that this use of the file was left with at `end`, if one reads.
seastar::future<runtime::result<std::optional<journal_seal>>>
journal_reader::seal_at(
  std::uint32_t file, journal_incarnation_id use, file_position end) {
    std::optional<journal_seal> found;
    if (end.value() + unit_ > records_end(file)) co_return found;
    const auto read = co_await over_file(
      files()[file].file,
      budget_,
      end.value(),
      end.value() + unit_,
      {.window_bytes = byte_count{unit_}, .read_ahead = 0},
      [&](this auto, scan_reader& reader)
        -> seastar::future<runtime::result<void>> {
          const auto slot = co_await reader.next(work_);
          if (!slot) co_return runtime::failure(slot.error());
          if (slot->kind != scan_slot_kind::object)
              co_return runtime::result<void>{};
          const auto object = co_await read_object(
            reader, *slot, how_, use, work_);
          if (!object) co_return runtime::failure(object.error());
          if (object->record)
              if (
                const auto* seal = std::get_if<journal_seal>(
                  &object->record->value))
                  found = *seal;
          co_return runtime::result<void>{};
      });
    if (!read && !spares(read.error()))
        co_return runtime::failure(read.error());
    co_return found;
}

// Every file but the head was left with a seal that names the next one. One
// that is not there is damage, unless a crash ended the cut that left the file
// before the head: then nothing in the head was reported, and no write behind
// its first batches nor a footer was made.
seastar::future<runtime::result<void>>
journal_reader::look_at_seals(std::size_t start) {
    const auto& run = into_.state_.run;
    if (run.size() < 2) co_return runtime::result<void>{};
    const auto last = run.size() - 2;
    for (auto at = std::min(start, last); at <= last; ++at) {
        const auto& file = run[at];
        const auto& follows = run[at + 1];
        const auto seal = co_await seal_at(
          file.file, file.incarnation, file.end);
        if (!seal) co_return runtime::failure(seal.error());
        const bool sealed = *seal && names(**seal, follows);
        if (at == last) into_.seal_missing_ = !sealed;
        const bool durable = at != last || served_
                             || report().files.back().proven_end.value()
                                  > seen_[follows.file].first_end;
        if (!sealed && durable)
            note(
              journal_damage_kind::seal,
              file.sequence,
              file.file,
              file.end.value(),
              unit_);
    }
    co_return runtime::result<void>{};
}

seastar::future<runtime::result<void>> journal_reader::restore_groups() {
    for (auto& [id, of] : facts_) {
        if (
          auto ready = co_await storage::detail::path_checkpoint(work_); !ready)
            co_return ready;
        configuration_history::place_ptr configuration;
        if (of.snapshot) {
            configuration = std::make_unique<configuration_history::place>(
              log_index{}, of.snapshot->configuration);
            add(configuration_place_charge(configuration->value));
        }
        replayed group;
        group.log = seastar::make_lw_shared<group_log>(id);
        group.log->restore(
          {of.state, of.first, of.prior_term, of.prior_chain, of.snapshot},
          std::move(configuration));
        group.applied = std::max(
          previous(of.first),
          of.snapshot ? of.snapshot->snapshot.last_index : log_index{});
        if (group.applied == previous(of.first))
            group.applied_chain = of.prior_chain;
        groups_.emplace(id, std::move(group));
    }
    views_.reserve(journal_record_entries_max);
    if (into_.state_.history_held > how_.config.history_bytes)
        co_return over_budget();
    co_return runtime::result<void>{};
}

seastar::future<runtime::result<void>>
journal_reader::pass_over(std::size_t at) {
    const auto& use = into_.state_.run[at];
    const auto end = use.end.value();
    at_ = use.file;
    report().bytes += end;
    // A read that fails is of several blocks: from there on it is made of one
    // at a time, and goes on behind the one that does not read.
    bool by_blocks = false;
    for (std::uint64_t from = 0; from != end;) {
        std::optional<std::uint64_t> stopped;
        const auto read = co_await over_file(
          files()[use.file].file,
          budget_,
          from,
          end,
          by_blocks
            ? storage::
                scan_reader_limits{.window_bytes = byte_count{unit_}, .read_ahead = 0}
            : windows_of(piece_),
          [&](this auto, scan_reader& reader) {
              return pass_over_records(reader, use, stopped);
          });
        if (!read) co_return read;
        if (!stopped) break;
        from = *stopped;
        if (!std::exchange(by_blocks, true)) continue;
        const auto next = std::min(end, (from / unit_ + 1) * unit_);
        note(
          from == 0 ? journal_damage_kind::file_begin
                    : journal_damage_kind::record,
          use.sequence,
          use.file,
          from,
          next - from);
        from = next;
    }
    co_return runtime::result<void>{};
}

// Up to the reader's end, or to where `stopped` says that it cannot read.
seastar::future<runtime::result<void>> journal_reader::pass_over_records(
  scan_reader& reader,
  const journal_use& use,
  std::optional<std::uint64_t>& stopped) {
    for (;;) {
        const auto began = reader.position().value();
        const auto slot = co_await reader.next(work_);
        if (!slot) {
            if (!spares(slot.error())) co_return runtime::failure(slot.error());
            stopped = began;
            co_return runtime::result<void>{};
        }
        if (slot->kind == scan_slot_kind::end)
            co_return runtime::result<void>{};
        const auto position = slot->position.value();
        const auto next = after(*slot, reader.end());
        bool taken = false;
        if (slot->kind == scan_slot_kind::object) {
            auto read = co_await read_object(
              reader, *slot, how_, use.incarnation, work_);
            if (!read) co_return runtime::failure(read.error());
            if (
              read->record
              && (begins_file(read->record->value) || is_content(read->record->value))) {
                if (auto done = co_await take(*read->record, use); !done)
                    co_return done;
                taken = true;
                ++report().records;
            }
        }
        if (!taken) {
            note(
              position == 0 ? journal_damage_kind::file_begin
                            : journal_damage_kind::record,
              use.sequence,
              use.file,
              position,
              next.value() - position);
        }
        if (auto moved = reader.skip_to(next); !moved) co_return moved;
    }
}

void journal_reader::cut_back(replayed& group, log_index from) {
    auto& log = *group.log;
    if (from > log.last_index()) return;
    // Only from the first entry on: whatever is there goes on from what the
    // head says stands before it.
    const auto& of = facts_.at(log.id());
    const auto dropped = log.cut_back(from, of.prior_term, of.prior_chain);
    drop(dropped);
}

seastar::future<runtime::result<void>>
journal_reader::take(decoded_journal_record& record, const journal_use& use) {
    if (auto* entries = std::get_if<journal_entries>(&record.value))
        co_return co_await take_entries(*entries, record.extent, use);
    std::visit(
      [&]<typename T>(const T& what) {
          if constexpr (requires { what.group; }) {
              const auto found = groups_.find(what.group);
              if (found == groups_.end()) return;
              auto& group = found->second;
              const auto& replica = facts_.at(what.group).state.replica;
              const auto forget = [&] {
                  cut_back(group, group.log->first_index());
                  group.behind.reset();
                  group.other_past = false;
              };
              if constexpr (std::same_as<T, group_summary>) {
                  group.live = what.state.replica == replica;
              } else if constexpr (std::same_as<T, hard_state_record>) {
                  group.live = what.state.replica == replica;
              } else if constexpr (std::same_as<T, group_clean>) {
                  forget();
                  group.live = true;
              } else if constexpr (std::same_as<T, snapshot_marker>) {
                  if (
                    !group.live || what.kind != snapshot_marker_kind::installed)
                      return;
                  forget();
              }
          }
      },
      record.value);
    co_return runtime::result<void>{};
}

seastar::future<runtime::result<void>> journal_reader::load_snapshots() {
    for (auto& [id, of] : facts_) {
        if (!of.snapshot) continue;
        auto& group = groups_.at(id);
        const auto damage = co_await load_snapshot(of, *group.log);
        if (!damage) co_return runtime::failure(damage.error());
        group.unloaded = *damage;
        if (!*damage) ++report().snapshots;
    }
    co_return runtime::result<void>{};
}

seastar::future<runtime::result<std::optional<snapshot_damage>>>
journal_reader::load_snapshot(facts& of, const group_log& log) {
    auto& held = *of.snapshot;
    std::optional<entry_chain> chain;
    if (of.snapshot_chain)
        chain = held.chain;
    else if (held.snapshot.last_index == previous(of.first))
        chain = of.prior_chain;
    snapshot_pages pages{
      {log.id(), of.state.replica},
      held.snapshot,
      replay_->open,
      budget_,
      work_};
    std::optional<snapshot_damage> damage;
    runtime::first_failure failed;
    try {
        failed.observe(co_await pages.open(chain));
        if (!failed.failed()) {
            // Where the head does not state it, the log is held to it.
            held.chain = pages.identity().chain;
            of.snapshot_chain = true;
            if (pages.configuration() != held.configuration) {
                damage = pages.at();
            } else {
                failed.observe(co_await replay_->restore(log, pages));
                KWAQUE_INVARIANT(
                  invariant_id{"KQ-SNAPSHOT-DRAWN"},
                  failed.failed() || pages.ended(),
                  "a machine took a part of its snapshot for the whole");
            }
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (pages.damage()) damage = pages.damage();
    const auto at = pages.at();
    co_await pages.close();
    if (damage) co_return damage;
    if (!failed.failed()) co_return std::nullopt;
    const auto why = storage::detail::settled(failed);
    switch (why.error().code()) {
    case errc::corrupt_data:
    case errc::malformed_data:
    case errc::wrong_context:
        // What the pages hold is no state of the group's.
        co_return at;
    default:
        co_return runtime::failure(why.error());
    }
}

seastar::future<runtime::result<entry_chain>>
journal_reader::chain_before(const group_log& log, log_index index) {
    const auto* held = log.records().at_or_before(index);
    const auto& place = held->value;
    if (held->from == index) co_return place.before;
    const auto& run = into_.state_.run;
    const auto& use = run[place_in_run(place, run.front().sequence)];
    co_return co_await read_chain_before(
      files()[use.file].file,
      context_of(how_, use.incarnation),
      log.id(),
      *held,
      index,
      budget_,
      piece_,
      work_);
}

runtime::result<journal_change> journal_reader::change_of(
  replayed& group,
  journal_entries& entries,
  log_index from,
  entry_chain before,
  model::file_byte_span extent,
  const journal_use& use) {
    const auto held = entries.entries().subspan(
      static_cast<std::size_t>(from.value() - entries.first_index().value()));
    views_.clear();
    for (const auto& entry : held)
        views_.push_back({entry.head.term, entry.head.kind, nullptr});
    journal_change change{group.log, appended_entries{from, views_}};
    change.first = from;
    change.chain = entries.chain();
    auto unpadded = journal_entries_record_bytes;
    for (const auto& entry : entries.entries())
        unpadded += journal_entry_bytes(entry.head.bytes);
    change.records.push_back(
      std::make_unique<record_history::place>(
        from,
        place_of(
          use.sequence,
          extent.begin(),
          extent.size().value(),
          unpadded,
          before)));
    add(record_place_charge);
    log_term term;
    for (std::size_t i = 0; i != held.size(); ++i) {
        const log_index index{from.value() + i};
        if (held[i].head.term != term) {
            term = held[i].head.term;
            change.terms.push_back(
              std::make_unique<term_history::place>(index, term));
            add(term_place_charge);
        }
        if (held[i].head.kind != entry_kind::configuration) continue;
        const auto data = entries.data(held[i]);
        // Kwaque's own error, of a share that could not be allocated.
        if (!data) return refused(errc::resource_exhausted);
        auto configuration = decode_configuration_entry(*data);
        // The record's own decode took it for one.
        if (!configuration) return refused(errc::invariant_violation);
        change.configurations.push_back(
          std::make_unique<configuration_history::place>(
            index, std::move(*configuration)));
        add(configuration_place_charge(change.configurations.back()->value));
    }
    return change;
}

seastar::future<runtime::result<void>> journal_reader::take_entries(
  journal_entries& entries,
  model::file_byte_span extent,
  const journal_use& use) {
    const auto found = groups_.find(entries.group());
    if (found == groups_.end() || !found->second.live)
        co_return runtime::result<void>{};
    auto& group = found->second;
    auto& log = *group.log;
    const auto last = entries.last_index();
    if (!goes_on(last)) co_return runtime::result<void>{};
    const auto first = log.first_index();
    const auto from = std::max(entries.first_index(), first);
    const auto ordinal = [&](log_index index) {
        return static_cast<std::size_t>(
          index.value() - entries.first_index().value());
    };
    // It replaces everything from its first entry on, whether or not it goes on
    // from what is held.
    if (entries.first_index() < first) cut_back(group, first);
    if (last < first) co_return runtime::result<void>{};
    const auto fold = [&](log_index begin, log_index end, entry_chain before) {
        return fold_journal_entries(
          entries,
          ordinal(begin),
          static_cast<std::size_t>(end.value() - begin.value()),
          before,
          work_);
    };
    const auto goes_behind =
      [&](this auto) -> seastar::future<runtime::result<void>> {
        const auto term = entries.entries()[ordinal(from)].head.term;
        const bool joins = group.behind && from == next(group.behind_last);
        if (joins) {
            const auto chain = co_await fold(
              from, next(last), group.behind_chain);
            if (!chain) co_return refused(chain.error().code());
            if (*chain != entries.chain()) group.behind = log_point{term, from};
        } else {
            group.behind = log_point{term, from};
        }
        group.behind_last = last;
        group.behind_chain = entries.chain();
        co_return runtime::result<void>{};
    };
    if (from > next(log.last_index())) co_return co_await goes_behind();

    // It goes on from an entry held, if its own chain says so.
    auto before = facts_.at(log.id()).prior_chain;
    if (from == next(log.last_index())) {
        before = log.last_chain();
    } else if (from != first) {
        const auto told = co_await chain_before(log, from);
        if (!told) co_return runtime::failure(told.error());
        before = *told;
    }
    // Its chain at the points that must agree with what is known of them.
    const auto snapshot = log.snapshot() ? log.snapshot()->snapshot.last_index
                                         : log_index{};
    std::array points{snapshot, replay_ ? group.applied : log_index{}};
    std::ranges::sort(points);
    std::array<std::optional<entry_chain>, 2> at_points;
    auto chain = before;
    auto done = from;
    for (std::size_t i = 0; i != points.size(); ++i) {
        if (points[i] < from || points[i] > last) continue;
        const auto told = co_await fold(done, next(points[i]), chain);
        if (!told) co_return refused(told.error().code());
        chain = *told;
        done = next(points[i]);
        at_points[i] = chain;
    }
    const auto whole = co_await fold(done, next(last), chain);
    if (!whole) co_return refused(whole.error().code());
    const auto term = entries.entries()[ordinal(from)].head.term;
    if (
      *whole != entries.chain() || term.value() == 0
      || term < *log.term(previous(from))) {
        // An entry before it was replaced, and the record that did so is lost.
        // What is held before its first one may still be the group's.
        if (from <= log.last_index()) {
            const auto told = *log.term(previous(from));
            const auto dropped = log.cut_back(from, told, before);
            drop(dropped);
        }
        group.other_past = true;
        co_return co_await goes_behind();
    }
    group.other_past = false;
    group.behind.reset();
    for (std::size_t i = 0; i != points.size(); ++i) {
        if (!at_points[i]) continue;
        if (points[i] == snapshot) group.snapshot_chain = at_points[i];
        if (points[i] == group.applied && replay_) {
            if (group.applied_chain && *group.applied_chain != *at_points[i])
                group.differs = true;
            group.applied_chain = at_points[i];
        }
    }
    auto change = change_of(group, entries, from, before, extent, use);
    if (!change) co_return runtime::failure(change.error());
    const auto dropped = log.replay(*change);
    drop(dropped);
    if (into_.state_.history_held > how_.config.history_bytes)
        co_return over_budget();
    if (replay_ && last > group.applied && !group.differs && !group.unloaded) {
        const auto onward = std::max(from, next(group.applied));
        if (
          auto applied = co_await replay_->apply(log, onward, entries);
          !applied)
            co_return applied;
        group.applied = last;
        group.applied_chain = entries.chain();
    }
    co_return runtime::result<void>{};
}

void journal_reader::judge_group(
  const group_id& id, const facts& of, replayed& group) {
    auto& log = *group.log;
    recovered_group told{.id = id, .end = {of.last_term, of.last}};
    const bool whole = log.last_index() == of.last
                       && log.last_chain() == of.last_chain;
    if (!whole) {
        const auto first = group.other_past || log.last_index() >= of.last
                             ? of.first
                             : next(log.last_index());
        const auto before = log.term(previous(first));
        told.missing = missing_entries{
          first, of.last, before.value_or(log_term{}), log_term{}};
        // Entries behind them that reach the end the head tells are the
        // group's too.
        if (
          group.behind && group.behind_last == of.last
          && group.behind_chain == of.last_chain
          && group.behind->index > first) {
            told.missing->last = previous(group.behind->index);
            told.missing->after = group.behind->term;
        }
    }
    // The snapshot is of the log that was found. An entry it held may have been
    // another before, but not when it was taken.
    if (of.snapshot) {
        const auto there = of.snapshot->snapshot.last_index
                               == previous(of.first)
                             ? std::optional{of.prior_chain}
                             : group.snapshot_chain;
        if (!there || (of.snapshot_chain && of.snapshot->chain != *there))
            told.lost = true;
        else
            log.snapshot_chain(*there);
    }
    told.snapshot = group.unloaded;
    told.lost
      = told.lost || !whole || group.differs || group.unloaded
        || (replay_ && log.last_index() < group.applied)
        || (whole && !is_sound(log.summary()))
        || (how_.terms_are_numbers && of.last_term.value() > report().start_number);
    log.restored(replay_ ? log.last_index() : previous(log.first_index()));
    report().groups.push_back(told);
    into_.state_.groups.emplace(id, group.log);
}

seastar::future<runtime::result<void>>
journal_reader::judge(std::size_t start) {
    auto& kept = report();
    auto& run = into_.state_.run;
    bool lost = contradicts_ || foreign_ || footers_lost_;
    for (auto& [id, of] : facts_) {
        if (
          auto ready = co_await storage::detail::path_checkpoint(work_); !ready)
            co_return ready;
        judge_group(id, of, groups_.at(id));
        lost = lost || kept.groups.back().lost;
    }
    const auto& head = run.back();
    const auto& told = kept.files.back();
    if (sealed_) {
        // Something was reported in the file that it names, which is not there
        // or does not say what every group was.
        const auto next = std::ranges::find_if(
          seen_, [&](const seen_file& seen) {
              return seen.as == begins::named
                     && seen.header.sequence == head.sequence + 1;
          });
        if (next == seen_.end())
            note(
              journal_damage_kind::missing_file,
              head.sequence + 1,
              std::nullopt,
              0,
              0);
        else
            note(
              journal_damage_kind::file_begin,
              head.sequence + 1,
              static_cast<std::uint32_t>(next - seen_.begin()),
              0,
              unit_);
        lost = true;
    }
    if (told.content_end < told.proven_end) {
        note(
          journal_damage_kind::record,
          head.sequence,
          head.file,
          told.content_end.value(),
          told.proven_end.value() - told.content_end.value());
        lost = true;
    }
    // Entries that are nowhere, and nothing found that would have held them:
    // they were in a file before these.
    if (
      lost && kept.damages == 0 && start == 0
      && seen_[run.front().file].header.predecessor)
        note(
          journal_damage_kind::missing_file,
          run.front().sequence - 1,
          std::nullopt,
          0,
          0);
    // A file older than every group's entries is given back, whatever its bytes
    // are.
    auto needed = head.sequence;
    if (!lost)
        for (const auto& [id, group] : groups_)
            if (const auto* first = group.log->first_record())
                needed = std::min(
                  needed,
                  run.front().sequence
                    + place_in_run(first->value, run.front().sequence));
    if (!lost) {
        const auto unneeded = [&](const journal_damage& one) {
            return one.sequence < needed;
        };
        const auto [from, to] = std::ranges::remove_if(kept.damage, unneeded);
        kept.damage.erase(from, to);
        // More of them than the list has room for.
        for (const auto& [sequence, count] : damages_)
            if (sequence < needed) kept.damages -= count;
    }
    kept.verdict = kept.outside_ring ? journal_verdict::other_ring
                   : lost            ? journal_verdict::lost
                                     : journal_verdict::sound;
    co_return runtime::result<void>{};
}

// Whether each other file reads as zeros where a first write may go: then the
// rest of it does too, since it was zeroed before that.
seastar::future<runtime::result<void>> journal_reader::sort_the_rest() {
    auto& state = into_.state_;
    // Of a first write that is not whole, up to the first of its parts: the
    // next is begun once that one is durable, and the file's header with it.
    const auto span = std::min(
      journal_first_write_max(how_.config.alignment, how_.config.groups),
      journal_payload_bytes_max.value());
    for (std::uint32_t file = 0; file != files().size(); ++file) {
        if (std::ranges::contains(state.run, file, &journal_use::file))
            continue;
        bool zeros = seen_[file].as == begins::zeros;
        const auto end = std::min(span, files()[file].capacity.value());
        if (zeros) {
            const auto read = co_await over_file(
              files()[file].file,
              budget_,
              0,
              end,
              windows_of(piece_),
              [&](this auto, scan_reader& reader)
                -> seastar::future<runtime::result<void>> {
                  while (zeros && reader.position().value() != end) {
                      const auto at = reader.position().value();
                      const auto length = std::min(end - at, piece_.value());
                      const auto bytes = co_await reader.bytes(
                        byte_count{length}, work_);
                      if (!bytes) co_return runtime::failure(bytes.error());
                      zeros = all_zero(*bytes);
                      if (
                        auto moved = reader.skip_to(file_position{at + length});
                        !moved)
                          co_return moved;
                  }
                  co_return runtime::result<void>{};
              });
            // One that does not read is written over before it is used.
            if (!read && !unreadable(read.error())) co_return read;
            zeros = zeros && read;
        }
        (zeros ? state.free : state.dirty).push_back(file);
    }
    co_return runtime::result<void>{};
}

runtime::result<byte_count> journal_reader::held_bytes(
  const storage::workload_budget& budget, const journal_config& config) {
    // A group in each of the maps, with its place there, its log, and the
    // lists; what every decode holds; the histories, whose places are charged
    // to nobody else until the journal goes on with them.
    constexpr auto node = 4 * sizeof(void*) + sizeof(group_id);
    std::uint64_t total = config.history_bytes.value()
                          + decode_metadata.value();
    const std::uint64_t groups = config.groups;
    for (const auto& [count, bytes] : {
           std::pair{std::uint64_t{1}, std::uint64_t{sizeof(journal_reader)}},
           std::pair{groups, std::uint64_t{node + sizeof(facts)}},
           std::pair{
             groups, std::uint64_t{node + sizeof(std::optional<facts>)}},
           std::pair{groups, std::uint64_t{node + sizeof(replayed)}},
           std::pair{groups, std::uint64_t{node + sizeof(group_log_ptr)}},
           std::pair{groups, std::uint64_t{sizeof(group_log) + 16}},
           std::pair{groups, 2 * std::uint64_t{sizeof(recovered_group)}},
           // The configuration of each snapshot, as the head says it now and as
           // it was before a write that may not be whole.
           std::pair{2 * groups, journal_summary_bytes_max.value()},
           std::pair{
             std::uint64_t{1},
             std::uint64_t{
               journal_record_entries_max * sizeof(journal_entry_view)}},
           std::pair{
             std::uint64_t{1},
             std::uint64_t{journal_damage_kept * sizeof(journal_damage)}},
           std::pair{
             std::uint64_t{1},
             (config.cohort_bytes.value() + config.alignment.bytes().value())
               / sector},
         }) {
        const auto charge = budget.allocation_charge(byte_count{bytes});
        if (!charge) return runtime::failure(charge.error());
        total += count * charge->value();
    }
    return byte_count{total};
}

runtime::result<storage::workload_charge> journal_reading_charge(
  const storage::workload_budget& budget, const journal_config& config) {
    const auto piece = storage::largest_chargeable(
      budget, config.alignment.bytes());
    if (!piece) return runtime::failure(piece.error());
    // One record read again for its chain, wherever it begins. It may have been
    // written in larger cohorts than there are now.
    const auto again = record_read_size::of(
      budget,
      piece->value() - 1,
      journal_payload_bytes_max.value(),
      *piece,
      config.alignment);
    if (!again) return runtime::failure(again.error());
    const auto reader = scan_reader::charge(budget, windows_of(*piece));
    const auto object = scan_reader::object_charge(
      budget, windows_of(*piece), journal_payload_bytes_max);
    const auto reread = storage::reservation_units(budget, again->bytes());
    const auto bytes = journal_reader::held_bytes(budget, config);
    if (!bytes) return runtime::failure(bytes.error());
    const auto held = storage::reservation_units(budget, *bytes);
    // The snapshots come before the log, each read alone.
    const auto snapshot = snapshot_pages::charge(budget);
    for (const auto* part : {&reader, &object, &reread, &held, &snapshot})
        if (!*part) return runtime::failure(part->error());
    return storage::either({*reader + *object + *reread, *snapshot}) + *held;
}

seastar::future<runtime::result<std::unique_ptr<recovered_journal>>>
read_journal(
  std::vector<journal_file> files,
  journal_reading how,
  storage::workload_budget& budget,
  journal_replay* replay,
  codec::cooperative_work& work) {
    std::unique_ptr<recovered_journal> found;
    runtime::first_failure failed;
    try {
        found = std::make_unique<recovered_journal>();
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (!found) {
        static_cast<void>(co_await close_files(files));
        const auto why = storage::detail::settled(failed);
        co_return runtime::failure(why.error());
    }
    found->state_.files = std::move(files);
    try {
        const auto bytes = journal_reader::held_bytes(budget, how.config);
        const auto piece = storage::largest_chargeable(
          budget, how.config.alignment.bytes());
        if (!bytes) {
            failed.observe(bytes);
        } else if (!piece) {
            failed.observe(piece);
        } else if (auto held = budget.try_reserve(*bytes); !held) {
            failed.observe(held);
        } else {
            found->held_ = std::move(*held);
            journal_reader reader{*found, how, budget, replay, work, *piece};
            failed.observe(co_await reader.read());
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (!failed.failed()) co_return std::move(found);
    co_await found->close();
    const auto why = storage::detail::settled(failed);
    co_return runtime::failure(why.error());
}

seastar::future<runtime::result<void>> repair_journal(
  recovered_journal& found,
  journal_reading how,
  runtime::file& head,
  runtime::file* previous,
  storage::device_latch_ptr latch,
  storage::zero_chunk& zeros,
  codec::cooperative_work& work) {
    auto& state = found.state();
    const auto& report = found.report();
    if (
      report.verdict != journal_verdict::sound
      || (state.run.size() > 1) != (previous != nullptr))
        co_return refused(errc::invalid_argument);
    const auto flushed = [&](this auto, runtime::file& file)
      -> seastar::future<runtime::result<void>> {
        const auto done = storage::latched(latch, co_await file.flush());
        if (!done) co_return done;
        co_return storage::latch_proof(latch);
    };
    const auto& last = state.run.back();
    // What a crash left of a write would follow a shorter one written there.
    if (
      const auto zeroed = storage::latched(
        latch,
        co_await storage::detail::zero_fill(
          head,
          zeros,
          last.end.value(),
          std::max(last.end, report.tail_end).value(),
          work));
      !zeroed)
        co_return zeroed;
    if (auto done = co_await flushed(head); !done) co_return done;
    if (previous) {
        const auto& left = state.run[state.run.size() - 2];
        if (found.seal_missing()) {
            const auto sealed = co_await write_record_alone(
              state.files[left.file].file,
              context_of(how, left.incarnation),
              journal_seal{last.sequence, last.header},
              left.end,
              left.end,
              latch);
            if (!sealed) co_return sealed;
        }
        if (auto done = co_await flushed(*previous); !done) co_return done;
    }
    state.start_number = report.start_number + 1;
    auto& file = state.files[last.file];
    const auto footers = journal_records_end(
      file.capacity, how.config.alignment.bytes());
    for (const auto place : found.footers_by_age()) {
        const auto written = co_await write_record_alone(
          file.file,
          context_of(how, last.incarnation),
          journal_footer{state.start_number},
          file_position{footers + place * how.config.alignment.bytes().value()},
          last.end,
          latch);
        if (!written) co_return written;
    }
    co_return runtime::result<void>{};
}

seastar::future<runtime::result<void>> begin_journal(
  journal_file& file,
  const journal_reading& how,
  journal_incarnation_id use,
  storage::device_latch_ptr latch) {
    co_return co_await write_record_alone(
      file.file,
      context_of(how, use),
      journal_file_header{
        .sequence = 1,
        .capacity = file.capacity,
        .predecessor = std::nullopt,
        .start_number = 1},
      file_position{},
      file_position{},
      latch);
}

} // namespace kwaque::raft
