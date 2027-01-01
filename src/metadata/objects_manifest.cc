#include "src/metadata/objects_manifest.h"

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/error.h"
#include "src/codec/format_registry.h"
#include "src/codec/wire.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/runtime/time.h"

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
constexpr std::uint16_t manifest_field = 76;
constexpr codec::field_context context{
  static_cast<std::uint16_t>(codec::format_family::metadata_snapshot)};

// What holds the users of a piece, before its rows.
constexpr std::uint64_t piece_head = 48;
} // namespace

bool is_valid(const segment_facts& of, std::uint64_t offsets) noexcept {
    if (offsets == 0)
        return of.records == 0 && of.data == byte_count{}
               && of.first_append == runtime::wall_time{}
               && of.max_append == runtime::wall_time{};
    return of.records != 0 && of.records <= offsets && of.data != byte_count{}
           && of.data <= segment_data_max
           && of.first_append != runtime::wall_time{}
           && of.first_append <= of.max_append;
}

bool is_valid(const closed_segment& of) noexcept {
    if (
      of.segment.is_nil() || !of.generation.is_valid() || of.end <= of.begin
      || !of.ended_at.is_valid() || of.reasons.empty())
        return false;
    const auto offsets = of.end.value() - of.begin.value();
    switch (of.state) {
    case closed_state::closing:
        return of.facts == segment_facts{};
    case closed_state::sealed:
        return is_valid(of.facts, offsets);
    case closed_state::lost:
        // Before its seal, or after it.
        return of.facts == segment_facts{} || is_valid(of.facts, offsets);
    }
    return false;
}

void write(codec::wire_writer& out, const closed_segment& of) noexcept {
    out.id(of.segment)
      .number(of.generation.value())
      .number(of.begin.value())
      .number(of.end.value())
      .number(of.facts.records)
      .digest(of.facts.content)
      .number(of.facts.first_append.unix_nanoseconds())
      .number(of.facts.max_append.unix_nanoseconds())
      .number(of.facts.max_record.unix_nanoseconds())
      .number(of.ended_at.nanoseconds())
      .number(of.facts.data.value())
      .number(of.reasons.bits())
      .number(static_cast<std::uint8_t>(of.state))
      .zeros(5);
}

codec::result<closed_segment> read_closed_segment(
  std::span<const char, closed_segment_bytes.value()> object) noexcept {
    codec::wire_reader in{object, context, manifest_field};
    closed_segment made;
    made.segment = in.id<model::segment_id>();
    const auto generation = model::segment_generation::make(
      in.number<std::uint64_t>());
    made.generation = generation.value_or(model::segment_generation{});
    made.begin = model::range_logical_end{in.number<std::uint64_t>()};
    made.end = model::range_logical_end{in.number<std::uint64_t>()};
    made.facts.records = in.number<std::uint64_t>();
    made.facts.content = in.digest<codec::segment_content_digest>();
    made.facts.first_append = runtime::wall_time{in.number<std::int64_t>()};
    made.facts.max_append = runtime::wall_time{in.number<std::int64_t>()};
    made.facts.max_record = runtime::wall_time{in.number<std::int64_t>()};
    made.ended_at = model::served_time{in.number<std::uint64_t>()};
    made.facts.data = byte_count{in.number<std::uint64_t>()};
    made.reasons = end_reasons{in.number<std::uint16_t>()};
    made.state = static_cast<closed_state>(in.number<std::uint8_t>());
    in.zeros(5);
    in.require(is_valid(made), closed_segment_bytes.value());
    if (const auto sound = in.outcome(); !sound)
        return codec::failure(sound.error());
    return made;
}

void write(codec::wire_writer& out, const manifest_run& of) noexcept {
    out.id(of.range).number(of.first).number(of.count).zeros(4);
}
codec::result<manifest_run> read_manifest_run(
  std::span<const char, manifest_run_bytes.value()> object) noexcept {
    codec::wire_reader in{object, context, manifest_field};
    manifest_run made;
    made.range = in.id<model::range_id>();
    made.first = in.number<std::uint64_t>();
    made.count = in.number<std::uint32_t>();
    in.require(made.count != 0, sizeof(std::uint32_t));
    in.zeros(4);
    if (const auto sound = in.outcome(); !sound)
        return codec::failure(sound.error());
    return made;
}

manifest manifest::shared() const {
    manifest made;
    made.pieces_ = pieces_;
    made.capacity_ = capacity_;
    made.first_ = first_;
    made.size_ = size_;
    return made;
}
manifest::manifest(const manifest& other)
  : manifest(other.shared()) {
    for (auto& one : pieces_) {
        auto rows = std::make_shared<closed_segment[]>(capacity_);
        std::copy_n(one.rows.get(), capacity_, rows.get());
        one.rows = std::move(rows);
    }
}
manifest& manifest::operator=(const manifest& other) {
    return *this = manifest{other};
}
manifest::manifest(manifest&& other) noexcept
  : pieces_(std::exchange(other.pieces_, {}))
  , capacity_(std::exchange(other.capacity_, 0))
  , first_(std::exchange(other.first_, 0))
  , size_(std::exchange(other.size_, 0)) {}
manifest& manifest::operator=(manifest&& other) noexcept {
    pieces_ = std::exchange(other.pieces_, {});
    capacity_ = std::exchange(other.capacity_, 0);
    first_ = std::exchange(other.first_, 0);
    size_ = std::exchange(other.size_, 0);
    return *this;
}

bool manifest::operator==(const manifest& other) const noexcept {
    if (size_ != other.size_) return false;
    for (std::uint32_t at = 0; at != size_; ++at)
        if (!((*this)[at] == other[at])) return false;
    return true;
}

// Of rows of which none holds after one that does not.
template<typename Holds>
std::uint32_t manifest::count_while(const Holds& holds) const noexcept {
    std::uint32_t least = 0, most = size_;
    while (least != most) {
        const auto middle = least + (most - least) / 2;
        if (holds((*this)[middle]))
            least = middle + 1;
        else
            most = middle;
    }
    return least;
}
std::uint32_t
manifest::ended_by(model::range_logical_end offset) const noexcept {
    return count_while(
      [&](const closed_segment& row) { return row.end <= offset; });
}
std::optional<std::uint32_t>
manifest::place_of(model::segment_generation of) const noexcept {
    const auto at = count_while(
      [&](const closed_segment& row) { return row.generation < of; });
    if (at == size_ || (*this)[at].generation != of) return std::nullopt;
    return at;
}
const closed_segment*
manifest::find(model::segment_generation of) const noexcept {
    const auto at = place_of(of);
    return at ? &(*this)[*at] : nullptr;
}

std::uint64_t manifest::readable_from(std::uint32_t at) const noexcept {
    std::uint64_t sum = 0;
    const auto place = first_ + at;
    for (std::size_t i = place / piece_rows; i < pieces_.size(); ++i)
        sum += pieces_[i].readable;
    // Those before it in its piece are not among them.
    for (auto before = place / piece_rows == 0 ? first_
                                               : place - place % piece_rows;
         before < place && at < size_;
         ++before)
        if (
          const auto& row = (*this)[before - first_];
          row.state == closed_state::sealed)
            sum -= row.facts.data.value();
    return at < size_ ? sum : 0;
}

std::uint32_t manifest::before_last(std::uint64_t readable) const noexcept {
    std::uint64_t after = 0;
    for (auto i = static_cast<std::uint32_t>(pieces_.size()); i-- != 0;) {
        if (after + pieces_[i].readable < readable) {
            after += pieces_[i].readable;
            continue;
        }
        const auto begin = i == 0 ? first_ : i * piece_rows;
        for (auto place = std::min(first_ + size_, (i + 1) * piece_rows);
             place-- != begin;) {
            const auto& row = (*this)[place - first_];
            if (row.state == closed_state::sealed)
                after += row.facts.data.value();
            if (after >= readable) return place - first_;
        }
    }
    return 0;
}

std::vector<closed_segment>
manifest::window(model::range_logical_end offset, std::uint32_t most) const {
    const auto from = ended_by(offset);
    const auto count = std::min(most, size_ - from);
    std::vector<closed_segment> rows;
    rows.reserve(count);
    for (std::uint32_t i = 0; i != count; ++i)
        rows.push_back((*this)[from + i]);
    return rows;
}

closed_segment& manifest::own(std::uint32_t at) {
    const auto place = first_ + at;
    auto& in = pieces_[place / piece_rows];
    if (in.rows.use_count() != 1) {
        auto made = std::make_shared<closed_segment[]>(capacity_);
        std::copy_n(in.rows.get(), capacity_, made.get());
        in.rows = std::move(made);
    }
    return in.rows[place % piece_rows];
}
void manifest::gather(std::uint32_t capacity) {
    piece into{.rows = std::make_shared<closed_segment[]>(capacity)};
    for (std::uint32_t at = 0; at != size_; ++at)
        into.rows[at] = (*this)[at];
    into.readable = readable_from(0);
    std::vector<piece> only;
    only.push_back(std::move(into));
    pieces_ = std::move(only);
    capacity_ = capacity;
    first_ = 0;
}
void manifest::add_piece() {
    if (pieces_.size() == pieces_.capacity())
        pieces_.reserve(std::bit_ceil(pieces_.size() + 1));
    pieces_.push_back({.rows = std::make_shared<closed_segment[]>(capacity_)});
}

std::uint32_t manifest::least_capacity(std::uint32_t rows) noexcept {
    return std::bit_ceil(std::max(2 * rows, 4U));
}
void manifest::fit() {
    if (size_ == 0) {
        *this = manifest{};
        return;
    }
    if (size_ <= piece_rows / 2)
        if (
          const auto capacity = least_capacity(size_);
          pieces_.size() != 1 || capacity_ > capacity)
            gather(capacity);
    if (
      const auto places = std::bit_ceil(pieces_.size());
      pieces_.capacity() > places) {
        std::vector<piece> fewer;
        fewer.reserve(places);
        std::ranges::move(pieces_, std::back_inserter(fewer));
        pieces_ = std::move(fewer);
    }
}

void manifest::close(const closed_segment& row) {
    if (pieces_.empty()) {
        capacity_ = least_capacity(0);
        add_piece();
    } else if (first_ + size_ == pieces_.size() * capacity_) {
        // One piece alone is filled again from its start while it is half
        // empty, and is doubled until it is whole.
        if (pieces_.size() == 1 && size_ <= capacity_ / 2)
            gather(capacity_);
        else if (capacity_ < piece_rows)
            gather(2 * capacity_);
        else
            add_piece();
    }
    ++size_;
    own(size_ - 1) = row;
    if (row.state == closed_state::sealed)
        pieces_.back().readable += row.facts.data.value();
}
void manifest::shorten(
  model::range_logical_end end, end_reason found, model::served_time at) {
    if (end != back().begin) {
        auto& last = own(size_ - 1);
        last.end = end;
        last.ended_at = at;
        last.reasons.add(found);
        return;
    }
    --size_;
    if ((first_ + size_) % piece_rows == 0) pieces_.pop_back();
    fit();
}
void manifest::complete(std::uint32_t at, const segment_facts& facts) {
    auto& row = own(at);
    row.facts = facts;
    row.state = closed_state::sealed;
    pieces_[(first_ + at) / piece_rows].readable += facts.data.value();
}
void manifest::lose(std::uint32_t at) {
    auto& row = own(at);
    if (row.state == closed_state::sealed)
        pieces_[(first_ + at) / piece_rows].readable -= row.facts.data.value();
    row.state = closed_state::lost;
}
void manifest::release(std::uint32_t count) {
    if (count == 0) return;
    const auto place = first_ + count;
    const auto whole = place / piece_rows;
    // What goes of a piece that stays.
    std::uint64_t gone = 0;
    for (auto at = whole == 0 ? first_ : whole * piece_rows; at != place; ++at)
        if (
          const auto& row = (*this)[at - first_];
          row.state == closed_state::sealed)
            gone += row.facts.data.value();
    pieces_.erase(
      pieces_.begin(), pieces_.begin() + static_cast<std::ptrdiff_t>(whole));
    if (!pieces_.empty()) pieces_.front().readable -= gone;
    first_ = place % piece_rows;
    size_ -= count;
    fit();
}

byte_count manifest::piece_charge(std::uint32_t capacity) noexcept {
    return bytes::charge(
      byte_count{piece_head + capacity * sizeof(closed_segment)});
}
byte_count manifest::piece_charge() noexcept {
    return piece_charge(piece_rows);
}
byte_count manifest::spine_charge(std::uint32_t rows) noexcept {
    if (rows == 0) return {};
    const std::uint64_t pieces = rows <= piece_rows / 2
                                   ? 1
                                   : (rows + piece_rows - 2) / piece_rows + 1;
    return bytes::charge(byte_count{std::bit_ceil(pieces) * sizeof(piece)});
}
byte_count manifest::charge(std::uint32_t rows) noexcept {
    // A piece goes once all of its rows did, so rows that begin at the end of
    // one take a piece more; but a few stay in one, where they are moved
    // together.
    if (rows == 0) return {};
    const auto pieces = rows <= piece_rows / 2
                          ? piece_charge(least_capacity(rows)).value()
                          : ((rows + piece_rows - 2) / piece_rows + 1)
                              * piece_charge().value();
    return byte_count{pieces + spine_charge(rows).value()};
}
byte_count manifest::unshared_bytes() const noexcept {
    std::uint64_t sum = spine_charge(size_).value();
    for (const auto& one : pieces_)
        if (one.rows.use_count() == 1) sum += piece_charge(capacity_).value();
    return byte_count{sum};
}

allowed_expiry allowed_by(
  const model::topic_policy& policy,
  const manifest& of,
  std::uint32_t fixed,
  model::served_time at) noexcept {
    const auto& values = policy.values();
    // The first that ended too late for a rule stops those after it too.
    const auto older_than = [&](std::uint64_t age, bool strictly) {
        std::uint32_t least = 0, most = fixed;
        while (least != most) {
            const auto middle = least + (most - least) / 2;
            const auto ended = of[middle].ended_at.nanoseconds();
            const auto now = at.nanoseconds();
            const bool old
              = now >= ended
                && (strictly ? now - ended > age : now - ended >= age);
            if (old)
                least = middle + 1;
            else
                most = middle;
        }
        return least;
    };
    const auto resolved = older_than(values.retry_window.nanoseconds(), false);
    const auto by_time = values.retention_time == model::unlimited_time
                           ? 0
                           : older_than(
                               values.retention_time.nanoseconds(), true);
    const auto by_bytes = values.retention_bytes == model::unlimited_bytes
                            ? 0
                            : of.before_last(values.retention_bytes.value());
    return {
      .by_time = std::min(resolved, by_time),
      .by_bytes = std::min(resolved, by_bytes)};
}

} // namespace kwaque::metadata
