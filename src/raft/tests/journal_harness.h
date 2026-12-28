#pragma once

#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/resource/resource_manager.h"
#include "src/resource/workload_class.h"
#include "src/runtime/file.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_types.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/thread.hh>

#include <array>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <memory>
#include <optional>
#include <source_location>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

// A shard's journal over one file of a file system, fake or native, and what
// that file holds. Every function here runs on a Seastar thread.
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
        auto& views = views_.emplace_back();
        for (const auto& entry : entries) {
            data_.push_back(bytes_of(entry.data));
            views.push_back({log_term{entry.term}, entry.kind, &data_.back()});
        }
        if (first)
            batch.append_at(std::move(group), *first, views);
        else
            batch.append(std::move(group), views);
    }

    journal_batch batch;

private:
    std::deque<bytes::fragmented_buffer> data_;
    std::deque<std::vector<journal_entry_view>> views_;
};

struct written_record final {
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
    config.file_bytes = byte_count{8_MiB};
    config.history_bytes = byte_count{4_MiB};
    return config;
}

template<typename Files, typename Driver>
class shard_journal final {
public:
    shard_journal(
      Files& files,
      const runtime::file_path& root,
      storage::local_store_context owner,
      resource::resource_manager& manager,
      Driver drive,
      journal_config config = small_journal(),
      std::uint32_t free_files = 2,
      bool synchronous = true,
      // Of its file, among those a case makes.
      std::uint32_t number = 0)
      : drive(std::move(drive))
      , files_(files)
      , path_(
          runtime::file_path::make(
            root.value() + "/journal-0" + std::to_string(number))
            .value())
      , owner_(owner)
      , config_(config)
      , latch(seastar::make_lw_shared<storage::device_latch>()) {
        const auto cut = [&manager](storage::workload_budget_limits limits) {
            return storage::cut_budget(
              manager.acquire_workload(resource::workload_class::metadata),
              limits);
        };
        const auto whole = cut(
          {64, manager.hard_budget(resource::workload_class::metadata), 64});
        const auto held = must(journal::charge(*whole, config));
        budget = cut(
          {static_cast<std::uint32_t>(held.tasks),
           held.bytes,
           static_cast<std::uint32_t>(held.handles)});
        reads = cut({16, byte_count{8_MiB}, 4});
        make_file(*whole);
        journal_head head{
          .file = open(synchronous),
          .incarnation = incarnation(),
          .end = runtime::file_position{config.alignment.bytes().value()}};
        log = must(
          journal::make(
            {.budget = budget.get(),
             .owner = owner,
             .latch = latch,
             .commits = seastar::current_scheduling_group()},
            config,
            head,
            free_files));
        must(done(log->start()));
    }
    ~shard_journal() {
        if (!log || closed_) return;
        if (const auto closed = close(); !closed)
            std::fprintf(stderr, "%s\n", closed.error().render().c_str());
    }
    shard_journal(const shard_journal&) = delete;
    shard_journal& operator=(const shard_journal&) = delete;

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
        if (auto taken = done(log->write(of.batch)); !taken) return taken;
        return done(of.batch.reported());
    }
    runtime::result<void>
    propose(staged_batch& of, journal_lane lane = journal_lane::ordinary) {
        if (auto taken = done(log->propose(of.batch, lane)); !taken)
            return taken;
        return done(of.batch.reported());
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

    // Every write the file holds from its first block to the first one that
    // was never written, decoded from the device.
    std::vector<written> scan() {
        auto file = must(done(
          files_.open(path_, {.access = runtime::file_access::read_only})));
        const auto capacity = config_.file_bytes.value();
        std::vector<written> found;
        try {
            for (std::uint64_t at = 0; at < capacity;) {
                const auto length = std::min<std::uint64_t>(
                  capacity - at, config_.cohort_bytes.value());
                auto data = read(file, at, length);
                const auto text = text_of(data);
                if (text.find_first_not_of('\0') == std::string::npos) break;
                at += scan_write(std::move(data), at, found.emplace_back());
            }
        } catch (...) {
            must(done(file.close()));
            throw;
        }
        must(done(file.close()));
        return found;
    }
    [[nodiscard]] const runtime::file_path& path() const noexcept {
        return path_;
    }
    [[nodiscard]] static journal_incarnation_id incarnation() {
        return numbered<journal_incarnation_id>(0x5a);
    }

    Driver drive;
    std::unique_ptr<storage::workload_budget> budget, reads;

private:
    runtime::file open(bool synchronous) {
        return must(done(files_.open(
          path_,
          {.access = runtime::file_access::read_write,
           .synchronous = synchronous})));
    }
    // Zeros, made durable, and then the file's header.
    void make_file(storage::workload_budget& pay) {
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        auto zeros = must(storage::zero_chunk::make(pay));
        auto made = must(done(files_.open(
          path_,
          {.access = runtime::file_access::read_write,
           .create = true,
           .exclusive = true})));
        {
            auto metadata = must(made.try_reserve_metadata());
            must(done(
              storage::detail::zero_range(
                made, *zeros, 0, config_.file_bytes.value(), metadata, work)));
        }
        must(done(made.close()));
        bytes::fragmented_buffer_builder header;
        static_cast<void>(must(append_journal_file_header(
          header,
          {.sequence = 1,
           .capacity = config_.file_bytes,
           .predecessor = std::nullopt,
           .start_number = 1},
          {owner_, incarnation(), config_.alignment, config_.ring_size},
          runtime::file_position{},
          {.ends_write = true, .certified_end = {}},
          codec::limits::defaults())));
        auto file = open(true);
        must(
          done(file.write(runtime::file_position{}, header.finish().value())));
        must(done(file.close()));
    }
    bytes::fragmented_buffer
    read(runtime::file& file, std::uint64_t at, std::uint64_t length) {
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
    std::uint64_t
    scan_write(bytes::fragmented_buffer data, std::uint64_t at, written& into) {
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
                                  .file = incarnation(),
                                  .alignment = config_.alignment,
                                  .position = runtime::file_position{position},
                                  .group = std::nullopt},
                                 admitted,
                                 work)
                                 .get());
            const auto size = record.extent.size();
            // Nothing in a write is certain but what was durable before it.
            if (record.stamps.certified_end.value() != at)
                throw std::runtime_error(
                  "a record does not certify the start of its write");
            into.push_back(
              {position, size, record.stamps, std::move(record.value)});
            position += size.value();
            if (record.stamps.ends_write) return position - at;
        }
    }

    Files& files_;
    runtime::file_path path_;
    storage::local_store_context owner_;
    journal_config config_;
    bool closed_{false};

public:
    storage::device_latch_ptr latch;
    std::unique_ptr<journal> log;
};

} // namespace kwaque::raft::testing
