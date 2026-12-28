#include "src/raft/snapshot_pages.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/bytes/allocation_profile.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/error.h"
#include "src/codec/integer.h"
#include "src/codec/limits.h"
#include "src/raft/journal_files.h"
#include "src/runtime/first_failure.h"
#include "src/storage/local_paths.h"

#include <seastar/core/coroutine.hh>

#include <exception>
#include <new>
#include <utility>

namespace kwaque::raft {
namespace {
using runtime::file_position;
using storage::scan_slot_kind;

// What a page's decode holds beside its bytes, and the root's table of files.
constexpr byte_count decode_metadata{96_KiB};
// A page or two ahead of the one being decoded.
constexpr storage::scan_reader_limits windows{
  .window_bytes = snapshot_page_bytes_max,
  .read_ahead = 1,
  .maximum_object_bytes = snapshot_page_bytes_max};

std::unexpected<runtime::operation_error> failed(errc code) noexcept {
    return runtime::failure(
      runtime::operation_error{code, runtime::operation_kind::journal});
}
runtime::result<codec::decode_budget> budget_of(
  const bytes::fragmented_buffer_parser& input,
  const codec::limits& policy) noexcept {
    // The page shares the reader's windows, which the codec counts whole though
    // they are the reader's.
    const auto memory = codec::reserve_decode_input(
      input,
      policy,
      {byte_count{4 * windows.window_bytes.value() + decode_metadata.value()},
       decode_metadata,
       bytes::charge},
      {},
      codec::input_boundary::complete);
    if (!memory) return failed(memory.error().code());
    return *memory;
}
} // namespace

snapshot_pages::~snapshot_pages() {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-SNAPSHOT-PAGES-CLOSED"},
      !file_ && !reader_,
      "a snapshot's reader was destroyed before it was closed");
}

runtime::result<storage::workload_charge>
snapshot_pages::charge(const storage::workload_budget& budget) {
    const auto held = storage::reservation_units(budget, decode_metadata, 1);
    const auto reader = storage::scan_reader::charge(budget, windows);
    if (!held) return runtime::failure(held.error());
    if (!reader) return runtime::failure(reader.error());
    return *held + *reader;
}

std::unexpected<runtime::operation_error> snapshot_pages::damaged() noexcept {
    damage_ = at_;
    return failed(errc::corrupt_data);
}
std::unexpected<runtime::operation_error>
snapshot_pages::refused(const codec::error& why) noexcept {
    switch (why.code()) {
    case errc::unsupported_format:
    case errc::resource_exhausted:
    case errc::aborted:
    case errc::invalid_argument:
        return failed(why.code());
    default:
        return damaged();
    }
}

seastar::future<runtime::result<void>> snapshot_pages::begin(
  std::uint32_t file, std::uint64_t begin, std::uint64_t end) {
    at_ = {file, file_position{begin}};
    auto opened = co_await open_(
      snapshot_file_name({of_, reference_.last_index, file}));
    if (!opened) {
        // A marker is durable only behind the files that it names.
        if (opened.error().code() == errc::not_found) co_return damaged();
        co_return runtime::failure(opened.error());
    }
    file_.emplace(std::move(*opened));
    const auto size = co_await file_->size();
    if (!size) co_return runtime::failure(size.error());
    // Nothing follows what is read of it but the root page.
    const bool last = file + 1 == reference_.file_count;
    const auto whole = last ? reference_.root_position
                                + reference_.root_bytes.value()
                            : end;
    if (*size != whole) co_return damaged();
    auto made = storage::scan_reader::make(
      *file_, budget_, file_position{begin}, file_position{end}, windows);
    if (!made) co_return runtime::failure(made.error());
    reader_ = std::move(*made);
    co_return runtime::result<void>{};
}

seastar::future<runtime::result<void>> snapshot_pages::end_file() noexcept {
    if (reader_) {
        co_await reader_->close();
        reader_.reset();
    }
    if (!file_) co_return runtime::result<void>{};
    runtime::first_failure closed;
    try {
        closed.observe(co_await file_->close());
    } catch (...) {
        closed.observe(std::current_exception());
    }
    file_.reset();
    co_return storage::detail::settled(closed);
}

seastar::future<> snapshot_pages::close() noexcept {
    // Read alone: nothing is lost with it.
    static_cast<void>(co_await end_file());
    held_.reset();
}

seastar::future<runtime::result<void>>
snapshot_pages::open(std::optional<entry_chain> chain) {
    auto held = budget_.try_reserve(decode_metadata);
    if (!held) co_return runtime::failure(held.error());
    if (auto handle = held->try_acquire_handles(1); !handle)
        co_return runtime::failure(handle.error());
    held_ = std::move(*held);
    const auto begun = co_await begin(
      reference_.file_count - 1,
      reference_.root_position,
      reference_.root_position + reference_.root_bytes.value());
    if (!begun) co_return begun;
    const auto slot = co_await reader_->next(work_);
    if (!slot) co_return runtime::failure(slot.error());
    if (slot->kind != scan_slot_kind::object) co_return damaged();
    auto page = reader_->object();
    if (!page) co_return runtime::failure(page.error());
    {
        bytes::fragmented_buffer_parser input{std::move(*page)};
        const auto memory = budget_of(input, work_.policy());
        if (!memory) co_return runtime::failure(memory.error());
        auto root = co_await decode_snapshot_root(
          input,
          of_.group,
          reference_,
          chain,
          *memory,
          work_,
          {.origin = reference_.root_position},
          codec::input_boundary::complete);
        if (!root) co_return refused(root.error());
        root_.emplace(std::move(root->value));
        identity_ = snapshot_identity{
          of_.group, reference_.last_index, reference_.last_term, root->chain};
    }
    co_return co_await end_file();
}

seastar::future<runtime::result<std::optional<decoded_snapshot_page>>>
snapshot_pages::next() {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-SNAPSHOT-PAGES-OPEN"},
      root_ && !damage_,
      "a snapshot was read before its root, or on past damage");
    const auto files = static_cast<std::uint32_t>(root_->files.size());
    while (place_.file != files) {
        const auto& file = root_->files[place_.file];
        const bool last = place_.file + 1 == files;
        // The root is a page of the last file, and no part of its digest.
        const auto end = last ? reference_.root_position : file.bytes.value();
        const auto pages = file.pages - (last ? 1U : 0U);
        if (place_.page == pages) {
            if (pages != 0) {
                at_ = {place_.file, file_position{}};
                if (
                  reader_->position().value() != end
                  || codec::immutable_object_digest{std::move(*digest_).final()}
                       != file.digest)
                    co_return damaged();
                if (auto closed = co_await end_file(); !closed)
                    co_return runtime::failure(closed.error());
            } else if (
              codec::immutable_object_digest{codec::xxh3_128_empty}
              != file.digest) {
                co_return damaged();
            }
            place_ = {place_.file + 1, 0};
            continue;
        }
        if (place_.page == 0) {
            digest_.emplace();
            const auto begun = co_await begin(place_.file, 0, end);
            if (!begun) co_return runtime::failure(begun.error());
        }
        at_ = {place_.file, reader_->position()};
        const auto slot = co_await reader_->next(work_);
        if (!slot) co_return runtime::failure(slot.error());
        if (slot->kind != scan_slot_kind::object) co_return damaged();
        auto bytes = reader_->object();
        if (!bytes) co_return runtime::failure(bytes.error());
        for (const auto part : *bytes)
            digest_->update(part.data(), part.size());
        bytes::fragmented_buffer_parser input{std::move(*bytes)};
        const auto memory = budget_of(input, work_.policy());
        if (!memory) co_return runtime::failure(memory.error());
        auto page = co_await decode_snapshot_page(
          input,
          *identity_,
          place_,
          *memory,
          work_,
          {.origin = at_.position.value()},
          codec::input_boundary::complete);
        if (!page) co_return refused(page.error());
        if (auto moved = reader_->advance(); !moved)
            co_return runtime::failure(moved.error());
        ++place_.page;
        co_return std::optional{std::move(*page)};
    }
    ended_ = true;
    co_return std::optional<decoded_snapshot_page>{};
}

} // namespace kwaque::raft
