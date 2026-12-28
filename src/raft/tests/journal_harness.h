#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/codec/xxh3.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_charge.h"
#include "src/raft/journal_directory.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/snapshot_pages.h"
#include "src/resource/resource_manager.h"
#include "src/resource/workload_class.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/file.h"
#include "src/runtime/file_position.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/time.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_types.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/thread.hh>
#include <seastar/util/noncopyable_function.hh>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <initializer_list>
#include <memory>
#include <new>
#include <optional>
#include <source_location>
#include <span>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

// A shard's journal over the files of a file system, fake or native, what they
// hold, and its starts. Every function here runs on a Seastar thread.
namespace kwaque::raft::testing {

// Says what failed before anything is unwound: an owner that is destroyed on
// the way out before it is closed ends the process.
[[noreturn]] inline void
fail_case(const std::string& what, const std::source_location& at) {
    std::fprintf(
      stderr,
      "error: %s at %s:%u\n",
      what.c_str(),
      at.file_name(),
      static_cast<unsigned>(at.line()));
    throw std::runtime_error(what);
}
template<typename T>
T must(
  runtime::result<T> outcome,
  const std::source_location& at = std::source_location::current()) {
    if (!outcome) fail_case(outcome.error().render(), at);
    if constexpr (!std::is_void_v<T>) return std::move(*outcome);
}
template<typename T>
T must(
  codec::result<T> outcome,
  const std::source_location& at = std::source_location::current()) {
    if (!outcome)
        fail_case(
          "a codec refused with code "
            + std::to_string(static_cast<int>(outcome.error().code())),
          at);
    if constexpr (!std::is_void_v<T>) return std::move(*outcome);
}

template<typename Id>
Id numbered(std::uint8_t value) {
    std::array<std::uint8_t, Id::width> bytes{};
    bytes.fill(value);
    return Id::make(bytes).value();
}
inline voter_key voter(std::uint8_t value) {
    return {
      numbered<model::broker_id>(value),
      numbered<replica_incarnation_id>(value)};
}
inline group_configuration voters(std::initializer_list<std::uint8_t> of) {
    group_configuration::lists lists;
    for (const auto one : of)
        lists.voters.push_back(voter(one));
    return group_configuration::make(lists).value();
}
inline snapshot_reference reference(std::uint64_t index, std::uint64_t term) {
    codec::content_digest digest{};
    digest.fill(static_cast<unsigned char>(index));
    return {
      .last_index = log_index{index},
      .last_term = log_term{term},
      .file_count = 1,
      .root_bytes = byte_count{4096},
      .root_position = 8192,
      .root_digest = codec::immutable_object_digest{digest},
      .state_bytes = byte_count{12288}};
}
constexpr group_id vnode(std::uint32_t number) {
    return {group_kind::vnode, number};
}

inline bytes::fragmented_buffer bytes_of(const std::string& text) {
    if (text.empty()) return {};
    bytes::fragmented_buffer_builder builder;
    if (!builder.append(std::span<const char>{text}))
        throw std::runtime_error("a test's bytes do not fit a buffer");
    return builder.finish().value();
}
inline std::string text_of(const bytes::fragmented_buffer& data) {
    std::string text;
    for (const auto part : data)
        text.append(part.data(), part.size());
    return text;
}

// An entry as a case states it.
struct stated_entry final {
    std::uint64_t term;
    entry_kind kind{entry_kind::command};
    std::string data;
    bool operator==(const stated_entry&) const = default;
};
// A command of `size` bytes that no other `seed` gives.
inline stated_entry
command(std::uint64_t term, std::uint64_t seed, std::size_t size = 40) {
    std::string data(size, '\0');
    for (std::size_t i = 0; i != size; ++i)
        data[i] = static_cast<char>(
          (seed >> (8 * (i % 8))) + 31 * (i / 8) + i % 7);
    return {term, entry_kind::command, std::move(data)};
}
inline stated_entry
configured(std::uint64_t term, const group_configuration& of) {
    return {
      term,
      entry_kind::configuration,
      text_of(must(encode_configuration_entry(of)))};
}

// A batch with what its entries name.
class staged_batch final {
public:
    explicit staged_batch(
      journal_durability durability = journal_durability::now)
      : batch(durability) {}

    void append(
      group_log_ptr group,
      std::optional<log_index> first,
      const std::vector<stated_entry>& entries) {
        const auto& views = viewed(entries);
        if (first)
            batch.append_at(std::move(group), *first, views);
        else
            batch.append(std::move(group), views);
    }
    // The group's whole log again, read from `first` on.
    void carry(
      const group_log_ptr& group,
      log_index first,
      const std::vector<stated_entry>& entries) {
        batch.carry(group, first, viewed(entries), group->replacements());
    }
    // A machine was given what a snapshot of it holds.
    void mark(const group_log_ptr& group, snapshot_marker marker) {
        const auto held = std::min(
          marker.snapshot.last_index, group->last_index());
        while (marker.kind == snapshot_marker_kind::taken
               && group->applied() < held)
            group->apply(next(group->applied()));
        batch.mark_snapshot(group, std::move(marker));
    }

    journal_batch batch;

private:
    const std::vector<journal_entry_view>&
    viewed(const std::vector<stated_entry>& entries) {
        auto& views = views_.emplace_back();
        for (const auto& entry : entries) {
            data_.push_back(bytes_of(entry.data));
            views.push_back({log_term{entry.term}, entry.kind, &data_.back()});
        }
        return views;
    }

    std::deque<bytes::fragmented_buffer> data_;
    std::deque<std::vector<journal_entry_view>> views_;
};

struct written_record final {
    journal_incarnation_id use;
    std::uint64_t position;
    byte_count bytes;
    journal_stamps stamps;
    journal_record value;
};
// The records of one write.
using written = std::vector<written_record>;

inline journal_config small_journal() {
    journal_config config{
      .alignment = storage::storage_alignment::make(byte_count{4096}).value()};
    config.ring_size = 256;
    config.groups = 257;
    config.files = 4;
    config.file_bytes = byte_count{8_MiB};
    config.history_bytes = byte_count{4_MiB};
    return config;
}

inline std::string rendered(const journal_report& of) {
    auto text = "verdict " + std::to_string(static_cast<int>(of.verdict))
                + ", tail " + std::to_string(static_cast<int>(of.tail))
                + ", start " + std::to_string(of.start_number);
    for (const auto& file : of.files)
        text += "; file " + std::to_string(file.number) + " sequence "
                + std::to_string(file.sequence) + " to "
                + std::to_string(file.content_end.value()) + " proven "
                + std::to_string(file.proven_end.value());
    for (const auto& one : of.damage)
        text += "; damage " + std::to_string(static_cast<int>(one.kind))
                + " sequence " + std::to_string(one.sequence) + " at "
                + std::to_string(one.position.value()) + " of "
                + std::to_string(one.bytes.value());
    for (const auto& group : of.groups) {
        if (!group.lost) continue;
        text += "; group " + std::to_string(group.id.number)
                + " lost, to end at " + std::to_string(group.end.index.value());
        if (group.snapshot)
            text += ", its snapshot not whole in file "
                    + std::to_string(group.snapshot->file) + " at "
                    + std::to_string(group.snapshot->position.value());
        if (group.missing)
            text += ", missing " + std::to_string(group.missing->first.value())
                    + " to " + std::to_string(group.missing->last.value());
    }
    return text;
}

struct journal_options final {
    // Of the files the journal asks for, those that a case gives it beside its
    // first one.
    std::uint32_t free_files{2};
    bool synchronous{true};
    // Of its directory, among those a case makes.
    std::uint32_t number{0};
    // Whether every step of a contract is followed by a restart.
    bool restarts{false};
    // Whether the case lays the files itself, and starts on them.
    bool existing{false};
    // Whether its first start is the case's to make.
    bool rests{false};
    // Whether its entries are of the terms that its starts' numbers are.
    bool terms_are_numbers{false};
};

template<typename Files, typename Driver>
class shard_journal final {
public:
    using directory = journal_directory<Files>;

    shard_journal(
      Files& files,
      const runtime::file_path& root,
      storage::local_store_context owner,
      resource::resource_manager& manager,
      runtime::deadlines_handle deadlines,
      Driver drive,
      journal_config config = small_journal(),
      journal_options options = {})
      : drive(std::move(drive))
      , config(config)
      , options(options)
      , files_(files)
      , root_(root)
      , path_(
          runtime::file_path::make(
            root.value() + "/journal-" + std::to_string(options.number))
            .value())
      , owner_(owner)
      , manager_(manager)
      , deadlines_(deadlines)
      , latch(seastar::make_lw_shared<storage::device_latch>()) {
        cut_budgets();
        free_at_start_.reserve(journal_files_max);
        if (options.existing) {
            make_directory();
            return;
        }
        make();
        if (!options.rests) open();
    }
    ~shard_journal() {
        if (!log || closed_) return;
        if (const auto closed = close(); !closed)
            std::fprintf(stderr, "%s\n", closed.error().render().c_str());
    }
    shard_journal(const shard_journal&) = delete;
    shard_journal& operator=(const shard_journal&) = delete;

    [[nodiscard]] journal_reading reading() const {
        auto with = config;
        with.files = 1 + options.free_files;
        return {
          .owner = owner_,
          .config = with,
          .terms_are_numbers = options.terms_are_numbers};
    }
    [[nodiscard]] directory names() {
        return directory{files_, root_, path_, latch, reading()};
    }
    // What a start reads, with nothing changed. Its files stay open.
    runtime::result<std::unique_ptr<recovered_journal>>
    read(journal_replay* replay = nullptr) {
        auto from = names();
        return read(from, replay);
    }
    runtime::result<std::unique_ptr<recovered_journal>>
    read(directory& from, journal_replay* replay = nullptr) {
        return read_as(from, reading(), replay);
    }
    runtime::result<std::unique_ptr<recovered_journal>> read_as(
      directory& from, journal_reading how, journal_replay* replay = nullptr) {
        seastar::abort_source never;
        return done(reading_as(from, std::move(how), replay, never));
    }
    seastar::future<runtime::result<std::unique_ptr<recovered_journal>>>
    reading_with(directory& from, seastar::abort_source& stop) {
        return reading_as(from, reading(), nullptr, stop);
    }
    // A start: a read that must find the journal sound, its repair, and the
    // journal that goes on.
    void open(journal_replay* replay = nullptr) { must(start(replay)); }
    // One that fails leaves no file open and no journal.
    runtime::result<void> start(journal_replay* replay = nullptr) {
        auto from = names();
        auto found = read(from, replay);
        if (!found) return runtime::failure(found.error());
        if ((*found)->report().verdict != journal_verdict::sound) {
            done((*found)->close());
            fail_case(
              "a start refuses the journal: " + rendered((*found)->report()),
              std::source_location::current());
        }
        runtime::result<void> gone_on;
        try {
            gone_on = go_on(from, **found);
        } catch (const std::bad_alloc&) {
            gone_on = runtime::failure(
              storage::detail::path_error(errc::resource_exhausted));
        }
        if (!gone_on) {
            done((*found)->close());
            return gone_on;
        }
        if (auto started = done(log->start()); !started) {
            end();
            return started;
        }
        return {};
    }
    runtime::result<void> go_on(directory& from, recovered_journal& found) {
        try {
            report = found.report();
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              storage::detail::path_error(errc::resource_exhausted));
        }
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        const auto piece = must(
          storage::largest_chargeable(*budget, config.alignment.bytes()));
        if (auto repaired = done(from.repair(found, *zeros, work)); !repaired)
            return repaired;
        const auto swept = done(from.sweep(found.state(), work));
        if (!swept) return runtime::failure(swept.error());
        unswept = *swept;
        const auto fitted = done(from.fit(found.state(), *zeros, piece, work));
        if (!fitted) return runtime::failure(fitted.error());
        unmade = *fitted;
        if (!options.synchronous) reopen_ordinary(found.state().files);
        free_at_start_.clear();
        for (const auto file : found.state().free)
            free_at_start_.push_back(found.state().files[file].number);
        found.release();
        from.release();
        auto made = journal::make(
          {.budget = budget.get(),
           .owner = owner_,
           .latch = latch,
           .commits = seastar::current_scheduling_group(),
           .deadlines = deadlines_,
           .zeros = zeros,
           .mint = [this]() noexcept { return incarnation(); },
           .failed =
             [this](const runtime::first_failure& why) noexcept {
                 ++failures_told;
                 if (on_failure) on_failure(why);
             },
           .held_back = [this](bool held) noexcept { told_waiting = held; },
           .slow_write =
             [this](runtime::monotonic_duration took) noexcept {
                 slow.push_back(took);
             }},
          config,
          found.state());
        if (!made) return runtime::failure(made.error());
        log = std::move(*made);
        closed_ = false;
        return {};
    }
    void restart() {
        must(close());
        log.reset();
        open();
    }
    // The next start's keys, with no journal running.
    void configure(std::uint32_t files, byte_count bytes) {
        config.files = files;
        config.file_bytes = bytes;
        options.free_files = files - 1;
        zeros = nullptr;
        budget.reset();
        cut_budgets();
    }
    // A start that may meet a failure, and then ends with nothing changed that
    // the next one does not go on from.
    void try_open() {
        auto from = names();
        auto found = read(from);
        if (!found) return;
        if ((*found)->report().verdict != journal_verdict::sound) {
            report = (*found)->report();
            done((*found)->close());
            fail_case(
              "a start refuses the journal: " + rendered(report),
              std::source_location::current());
        }
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        static_cast<void>(done(from.repair(**found, *zeros, work)));
        done((*found)->close());
    }
    // Whether the last start found the file free.
    [[nodiscard]] bool starts_free(std::uint32_t number) const {
        return std::ranges::contains(free_at_start_, number);
    }
    // What is left of a journal whose device failed under it: nothing. The next
    // start knows nothing of the failure.
    void end() {
        if (log && !closed_) {
            [[maybe_unused]] const auto last = close();
        }
        log.reset();
        latch = seastar::make_lw_shared<storage::device_latch>();
    }

    // Closes the journal; answers its first failure. It stays until the case
    // is over, since what its batches hold is given back to it.
    runtime::result<void> close() {
        closed_ = true;
        return done(log->close());
    }

    // The same, before it has run.
    seastar::future<runtime::result<void>> closing() {
        closed_ = true;
        return log->close();
    }

    // By whoever drives it.
    runtime::result<void>
    closed_by(seastar::future<runtime::result<void>> closing) {
        closed_ = true;
        return done(std::move(closing));
    }

    template<typename T>
    T done(seastar::future<T> pending) {
        auto ended = drive.lifecycle(std::move(pending));
        if constexpr (std::is_void_v<T>)
            ended.get();
        else
            return ended.get();
    }

    // Accepted and durable.
    runtime::result<void> write(staged_batch& of) {
        return done(durable(log->write(of.batch), of));
    }
    runtime::result<void>
    propose(staged_batch& of, journal_lane lane = journal_lane::ordinary) {
        return done(durable(log->propose(of.batch, lane), of));
    }
    // A group of one replica, whose first entry is its configuration.
    group_log_ptr create(std::uint32_t number, std::uint8_t replica = 7) {
        auto group = must(log->group(vnode(number)));
        staged_batch first;
        first.batch.put_hard_state(
          group,
          {log_term{1}, voter(replica), log_index{}, voter(replica).replica});
        first.append(group, log_index{1}, {configured(1, voters({replica}))});
        must(write(first));
        return group;
    }

    [[nodiscard]] runtime::file_path path(std::uint32_t file = 0) const {
        return storage::local_child_path(path_, journal_file_name(file))
          .value();
    }
    [[nodiscard]] const runtime::file_path& directory_path() const noexcept {
        return path_;
    }
    [[nodiscard]] const runtime::file_path& root_path() const noexcept {
        return root_;
    }
    [[nodiscard]] Files& files() noexcept { return files_; }
    [[nodiscard]] const storage::local_store_context& owner() const noexcept {
        return owner_;
    }
    // One that no use of a file had.
    [[nodiscard]] journal_incarnation_id incarnation() noexcept {
        std::array<std::uint8_t, journal_incarnation_id::width> bytes{};
        bytes.fill(0x5a);
        ++minted_;
        for (std::size_t i = 0; i != 8; ++i)
            bytes[i] = static_cast<std::uint8_t>(minted_ >> (8 * i));
        return *journal_incarnation_id::make(bytes);
    }

    [[nodiscard]] journal_opener opener() {
        return [this](runtime::file_name name) {
            return files_.open(
              storage::local_child_path(path_, name).value(),
              {.access = runtime::file_access::read_only});
        };
    }
    // A start's replay that draws every page of a snapshot and gives the
    // entries to `apply`.
    [[nodiscard]] journal_replay replaying(journal_apply apply) {
        return {
          opener(),
          [](const group_log&, snapshot_pages& pages)
            -> seastar::future<runtime::result<void>> {
              for (;;) {
                  const auto page = co_await pages.next();
                  if (!page) co_return runtime::failure(page.error());
                  if (!*page) co_return runtime::result<void>{};
              }
          },
          std::move(apply)};
    }
    // The files of a snapshot that says `state` of its group, a page each of
    // the group's own and of as many more, durable at once, and a marker that
    // names them.
    snapshot_marker
    laid(snapshot_marker of, const std::string& state, std::uint32_t more = 0) {
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        const snapshot_identity at{
          of.group, of.snapshot.last_index, of.snapshot.last_term, of.chain};
        std::string whole;
        for (std::uint32_t page = 0; page != 1 + more; ++page)
            whole += text_of(
              must(encode_snapshot_page(
                     at,
                     {.objects = page == 0 ? snapshot_class::group_state
                                           : snapshot_class::ranges,
                      .place = {0, page},
                      .count = 1,
                      .width = static_cast<std::uint32_t>(state.size()),
                      .first = page == 0 ? 0U : page - 1U},
                     bytes_of(state),
                     work,
                     byte_count{1_MiB},
                     bytes::charge)
                     .get()));
        const auto size = must(snapshot_root_bytes(of.configuration, 1));
        codec::xxh3_128_hasher digest;
        digest.update(whole.data(), whole.size());
        const snapshot_root root{
          of.configuration,
          {{2 + more,
            byte_count{whole.size() + size.value()},
            codec::immutable_object_digest{std::move(digest).final()}}}};
        const auto last = must(
          encode_snapshot_root(at, root, work, byte_count{1_MiB}, bytes::charge)
            .get());
        whole += text_of(last.bytes);
        auto file = must(done(files_.open(
          storage::local_child_path(
            path_,
            snapshot_file_name(
              {{of.group, voter(7).replica}, at.last_index, 0}))
            .value(),
          {.access = runtime::file_access::read_write,
           .create = true,
           .truncate = true,
           .synchronous = true})));
        must(done(file.write(runtime::file_position{}, bytes_of(whole))));
        must(done(file.close()));
        must(done(files_.sync_directory(path_)));
        of.snapshot = last.reference;
        return of;
    }

    // The bytes of a file, and other ones put there, durable at once.
    std::string
    bytes(std::uint32_t number, std::uint64_t at, std::uint64_t length) {
        auto file = must(done(files_.open(
          path(number), {.access = runtime::file_access::read_only})));
        auto data = read_bytes(file, at, length);
        auto text = text_of(data);
        data = {};
        must(done(file.close()));
        return text;
    }
    void put(std::uint32_t number, std::uint64_t at, const std::string& with) {
        const auto unit = config.alignment.bytes().value();
        const auto begin = at / unit * unit;
        const auto end = (at + with.size() + unit - 1) / unit * unit;
        auto whole = bytes(number, begin, end - begin);
        whole.replace(static_cast<std::size_t>(at - begin), with.size(), with);
        auto file = must(done(files_.open(
          path(number),
          {.access = runtime::file_access::read_write, .synchronous = true})));
        must(done(file.write(runtime::file_position{begin}, bytes_of(whole))));
        must(done(file.close()));
    }
    // Writes records of a file's present use at `at`, as one write that says
    // nothing before `certified` is in doubt. Returns where it ends.
    std::uint64_t put_records(
      std::uint32_t number,
      std::uint64_t at,
      const std::vector<journal_fixed_record>& records,
      std::uint64_t certified) {
        const auto use = scan(number, 1).front().front().use;
        bytes::fragmented_buffer_builder out;
        for (std::size_t i = 0; i != records.size(); ++i)
            must(append_journal_record(
              out,
              records[i],
              {owner_, use, config.alignment, config.ring_size},
              runtime::file_position{at + out.size().value()},
              {.ends_write = i + 1 == records.size(),
               .certified_end = runtime::file_position{certified}},
              codec::limits::defaults()));
        const auto data = text_of(out.finish().value());
        put(number, at, data);
        return at + data.size();
    }
    // Makes what a file holds durable.
    void flush(std::uint32_t number) {
        auto file = must(done(files_.open(
          path(number), {.access = runtime::file_access::read_write})));
        must(done(file.flush()));
        must(done(file.close()));
    }
    // A whole file, and nothing else under its name.
    void lay(std::uint32_t number, const std::string& with) {
        auto file = must(done(files_.open(
          path(number),
          {.access = runtime::file_access::read_write,
           .create = true,
           .truncate = true,
           .synchronous = true})));
        must(done(file.write(runtime::file_position{}, bytes_of(with))));
        must(done(file.close()));
        must(done(files_.sync_directory(path_)));
    }
    void flip(std::uint32_t number, std::uint64_t at) {
        auto byte = bytes(
          number, at / 4096 * 4096, 4096)[static_cast<std::size_t>(at % 4096)];
        byte = static_cast<char>(byte ^ 0x10);
        put(number, at, std::string(1, byte));
    }

    // The records of one write that lies at `at` in the file `use`, which only
    // a file's first write tells itself. A footer certifies what was written
    // before it elsewhere.
    written decoded(
      bytes::fragmented_buffer data,
      std::uint64_t at,
      std::optional<journal_incarnation_id> use) {
        written into;
        static_cast<void>(scan_write(std::move(data), at, use, into, false));
        return into;
    }
    // Every write a file holds from its first block to the first one that was
    // never written, at most `most` of them, decoded from the device.
    std::vector<written>
    scan(std::uint32_t number = 0, std::size_t most = SIZE_MAX) {
        auto file = must(done(files_.open(
          path(number), {.access = runtime::file_access::read_only})));
        const auto capacity = journal_records_end(
          config.file_bytes, config.alignment.bytes());
        std::vector<written> found;
        std::optional<journal_incarnation_id> use;
        try {
            for (std::uint64_t at = 0; at < capacity && found.size() != most;) {
                // A file's first write may be larger than any other.
                const auto length = std::min(
                  capacity - at,
                  std::max(
                    config.cohort_bytes.value(),
                    journal_first_write_max(config.alignment, config.groups)));
                auto data = read_bytes(file, at, length);
                const auto text = text_of(data);
                if (text.find_first_not_of('\0') == std::string::npos) break;
                at += scan_write(
                  std::move(data), at, use, found.emplace_back());
            }
        } catch (...) {
            must(done(file.close()));
            throw;
        }
        must(done(file.close()));
        return found;
    }

    Driver drive;
    journal_config config;
    journal_options options;
    std::unique_ptr<storage::workload_budget> budget, reads;
    storage::zero_chunk_ptr zeros;
    // Of the last start, the files it could not make, and those of snapshots
    // that it could not unlink.
    journal_report report;
    std::uint32_t unmade{0}, unswept{0};

private:
    // Once the batch, taken by `accepting`, is durable.
    static seastar::future<runtime::result<void>> durable(
      seastar::future<runtime::result<void>> accepting, staged_batch& of) {
        if (auto taken = co_await std::move(accepting); !taken) co_return taken;
        co_return co_await of.batch.reported();
    }
    seastar::future<runtime::result<std::unique_ptr<recovered_journal>>>
    reading_as(
      directory& from,
      journal_reading how,
      journal_replay* replay,
      seastar::abort_source& stop) {
        codec::cooperative_work work{codec::limits::defaults(), stop};
        auto opened = co_await from.open(*budget, work);
        if (!opened) co_return runtime::failure(opened.error());
        co_return co_await read_journal(
          std::move(*opened), std::move(how), *budget, replay, work);
    }
    // Of what the journal's configuration asks for.
    void cut_budgets() {
        const auto cut = [this](storage::workload_budget_limits limits) {
            return storage::cut_budget(
              manager_.acquire_workload(resource::workload_class::metadata),
              limits);
        };
        const auto whole = cut(
          {64, manager_.hard_budget(resource::workload_class::metadata), 64});
        const auto held = must(journal_charge(*whole, config));
        budget = cut(
          {static_cast<std::uint32_t>(held.tasks),
           held.bytes,
           static_cast<std::uint32_t>(held.handles)});
        reads = cut({16, byte_count{8_MiB}, 4});
        zeros = must(storage::zero_chunk::make(*budget));
    }
    void make_directory() {
        must(done(files_.create_directories(path_)));
        must(done(files_.sync_directory(root_)));
    }
    // The set, zeros and durable with its names, and then the header of its
    // first file.
    void make() {
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        const auto piece = must(
          storage::largest_chargeable(*budget, config.alignment.bytes()));
        make_directory();
        auto to = names();
        journal_state none;
        if (must(done(to.fit(none, *zeros, piece, work))) != 0)
            throw std::runtime_error("a case's journal could not be made");
        must(done(
          begin_journal(none.files.front(), reading(), incarnation(), latch)));
        for (auto& file : none.files)
            must(done(file.file.close()));
    }
    // A journal over handles whose completed writes are not durable.
    void reopen_ordinary(std::vector<journal_file>& files) {
        std::vector<journal_file> ordinary;
        for (auto& file : files) {
            must(done(file.file.close()));
            ordinary.push_back(
              {file.number,
               file.capacity,
               must(done(files_.open(
                 path(file.number),
                 {.access = runtime::file_access::read_write})))});
        }
        files = std::move(ordinary);
    }
    bytes::fragmented_buffer
    read_bytes(runtime::file& file, std::uint64_t at, std::uint64_t length) {
        // Pieces a decode is admitted with under any charge.
        constexpr std::uint64_t piece = 64_KiB;
        bytes::fragmented_buffer_builder whole{
          {.initial_fragment_bytes = byte_count{1},
           .max_fragment_bytes = byte_count{1},
           .max_total_bytes = byte_count{length},
           .max_retained_bytes = byte_count{length + piece},
           .max_fragments = length / piece + 1}};
        for (std::uint64_t taken = 0; taken != length;) {
            const auto count = std::min(length - taken, piece);
            auto part = must(done(file.read(
              runtime::file_position{at + taken}, byte_count{count})));
            if (part.data().size().value() != count)
                throw std::runtime_error("a journal file ended early");
            if (!whole.append_buffer(std::move(part).take_data()))
                throw std::runtime_error("a scan's pieces do not join");
            taken += count;
        }
        return whole.finish().value();
    }
    std::uint64_t scan_write(
      bytes::fragmented_buffer data,
      std::uint64_t at,
      std::optional<journal_incarnation_id>& use,
      written& into,
      bool in_place = true) {
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        bytes::fragmented_buffer_parser input{std::move(data)};
        const auto admitted = must(
          codec::reserve_decode_input(
            input,
            work.policy(),
            {byte_count{16_MiB}, byte_count{1_MiB}, bytes::charge}));
        for (auto position = at;;) {
            auto record = must(decode_journal_record(
                                 input,
                                 {.owner = owner_,
                                  .file = use,
                                  .alignment = config.alignment,
                                  .position = runtime::file_position{position},
                                  .group = std::nullopt},
                                 admitted,
                                 work)
                                 .get());
            use = record.file;
            const auto size = record.extent.size();
            // Nothing in a write is certain but what was durable before it.
            if (in_place && record.stamps.certified_end.value() != at)
                throw std::runtime_error(
                  "a record does not certify the start of its write");
            into.push_back(
              {record.file,
               position,
               size,
               record.stamps,
               std::move(record.value)});
            position += size.value();
            if (record.stamps.ends_write) return position - at;
        }
    }

    Files& files_;
    runtime::file_path root_, path_;
    storage::local_store_context owner_;
    resource::resource_manager& manager_;
    runtime::deadlines_handle deadlines_;
    std::uint64_t minted_{0};
    std::vector<std::uint32_t> free_at_start_;
    bool closed_{false};

public:
    storage::device_latch_ptr latch;
    // How often its journals told their owner of a failure, and what is done
    // about it.
    unsigned failures_told{0};
    // Whether they said that a proposal waits for room.
    bool told_waiting{false};
    // What each slow write took.
    std::vector<runtime::monotonic_duration> slow;
    seastar::noncopyable_function<void(const runtime::first_failure&) noexcept>
      on_failure;
    std::unique_ptr<journal> log;
};

} // namespace kwaque::raft::testing
