#pragma once

#include "src/base/units.h"
#include "src/codec/digest.h"
#include "src/codec/error.h"
#include "src/codec/wire.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/runtime/time.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

namespace kwaque::metadata {

// Why a segment ended.
enum class end_reason : std::uint8_t {
    size = 0,
    count = 1,
    retry_state = 2,
    stream_table = 3,
    busy_age = 4,
    // A start found it, or its device or its shard failed it: its end is where
    // its records were durable, and is final.
    recovered = 5,
    failed = 6,
    restart_bound = 7,
    idle_age = 8,
    admin = 9,
    policy = 10,
    device_low = 11,
    device_stalled = 12,
    topic = 13,
    stop = 14,
    // Another range needed its place among the segments that are written to.
    place = 15,
};
class end_reasons final {
public:
    constexpr end_reasons() noexcept = default;
    constexpr explicit end_reasons(std::uint16_t bits) noexcept
      : bits_(bits) {}
    constexpr explicit end_reasons(end_reason one) noexcept
      : bits_(bit(one)) {}
    [[nodiscard]] constexpr std::uint16_t bits() const noexcept {
        return bits_;
    }
    [[nodiscard]] constexpr bool empty() const noexcept { return bits_ == 0; }
    [[nodiscard]] constexpr bool has(end_reason one) const noexcept {
        return (bits_ & bit(one)) != 0;
    }
    constexpr end_reasons& add(end_reason one) noexcept {
        bits_ = static_cast<std::uint16_t>(bits_ | bit(one));
        return *this;
    }
    // Whether its end was found and not decided, so that nothing lowers it.
    [[nodiscard]] constexpr bool found() const noexcept {
        return has(end_reason::recovered) || has(end_reason::failed);
    }
    bool operator==(const end_reasons&) const = default;

private:
    [[nodiscard]] static constexpr std::uint16_t bit(end_reason one) noexcept {
        return static_cast<std::uint16_t>(1U << static_cast<unsigned>(one));
    }
    std::uint16_t bits_{0};
};

enum class closed_state : std::uint8_t {
    // Its end is fixed, and its seal, which says the rest, is still to come.
    closing = 1,
    sealed = 2,
    // Declared so by an operator: none of its records is read any more.
    lost = 3,
};

// What a seal says of a segment. Nothing in it is of one copy of the segment
// alone.
struct segment_facts final {
    std::uint64_t records{0};
    byte_count data;
    // Of its batches one after another: two copies that hold the same have the
    // same.
    codec::segment_content_digest content{codec::content_digest{}};
    // By its server's clock, and of its records the newest by their clients'.
    runtime::wall_time first_append, max_append, max_record;
    bool operator==(const segment_facts&) const = default;
};
// More than any segment's file, so that a range's are counted together.
inline constexpr byte_count segment_data_max{std::uint64_t{1} << 40U};
// Whether a segment that spans so many offsets can be so.
[[nodiscard]] bool
is_valid(const segment_facts&, std::uint64_t offsets) noexcept;

// A segment that takes no more appends.
struct closed_segment final {
    model::segment_id segment;
    model::segment_generation generation;
    model::range_logical_end begin, end;
    // When its end was fixed. Above that of every one before it.
    model::served_time ended_at;
    segment_facts facts;
    end_reasons reasons;
    closed_state state{closed_state::closing};
    bool operator==(const closed_segment&) const = default;
};
static_assert(sizeof(closed_segment) == 112);

inline constexpr byte_count closed_segment_bytes{128};
[[nodiscard]] bool is_valid(const closed_segment&) noexcept;
void write(codec::wire_writer&, const closed_segment&) noexcept;
[[nodiscard]] codec::result<closed_segment> read_closed_segment(
  std::span<const char, closed_segment_bytes.value()> object) noexcept;

// Some of a range's closed segments, one after another, as a snapshot has them:
// this and then each.
struct manifest_run final {
    model::range_id range;
    // Which of those that the range has the first one is.
    std::uint64_t first{0};
    std::uint32_t count{0};
    bool operator==(const manifest_run&) const = default;
};
inline constexpr byte_count manifest_run_bytes{32};
void write(codec::wire_writer&, const manifest_run&) noexcept;
[[nodiscard]] codec::result<manifest_run> read_manifest_run(
  std::span<const char, manifest_run_bytes.value()> object) noexcept;

// With the one that takes appends. A constant of the commands' first version,
// since it decides what one answers.
inline constexpr std::uint32_t range_segments_max = 65'536;

// A range's closed segments that were not let go yet, the oldest first, each
// beginning where the one before it ends.
//
// They lie in pieces of so many rows, of which whole ones go at the front. A
// copy has rows of its own, wherever it goes. But a walk's shares them: whoever
// of the two writes to a piece that the other has too copies it first, so it
// costs no rows and shows what there was. There is one such at the most, and
// both stay on one shard.
class manifest final {
public:
    static constexpr std::uint32_t piece_rows = 64;

    manifest() = default;
    manifest(const manifest&);
    manifest& operator=(const manifest&);
    manifest(manifest&&) noexcept;
    manifest& operator=(manifest&&) noexcept;
    ~manifest() = default;
    [[nodiscard]] manifest shared() const;

    [[nodiscard]] std::uint32_t size() const noexcept { return size_; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
    [[nodiscard]] const closed_segment&
    operator[](std::uint32_t at) const noexcept {
        const auto place = first_ + at;
        return pieces_[place / piece_rows].rows[place % piece_rows];
    }
    [[nodiscard]] const closed_segment& back() const noexcept {
        return (*this)[size_ - 1];
    }
    bool operator==(const manifest&) const noexcept;

    // How many end at or below that offset: the place of the first that has
    // something above it.
    [[nodiscard]] std::uint32_t
    ended_by(model::range_logical_end offset) const noexcept;
    // Null for one that has no row.
    [[nodiscard]] const closed_segment*
      find(model::segment_generation) const noexcept;
    [[nodiscard]] std::optional<std::uint32_t>
      place_of(model::segment_generation) const noexcept;
    // What the segments from that place on hold that can be read: of one that
    // is lost nothing, and of one that is not sealed yet nothing that is known.
    [[nodiscard]] std::uint64_t readable_from(std::uint32_t at) const noexcept;
    // How many may go so that as much as this can be read after them, which is
    // not nothing.
    [[nodiscard]] std::uint32_t
    before_last(std::uint64_t readable) const noexcept;
    // The segment that the offset lies in and those after it, up to so many.
    [[nodiscard]] std::vector<closed_segment>
    window(model::range_logical_end offset, std::uint32_t most) const;

    // A segment's end was fixed, above that of the last.
    void close(const closed_segment&);
    // The last one ends lower than was said, at what was found there. One of
    // which nothing is left goes.
    void shorten(
      model::range_logical_end end, end_reason found, model::served_time at);
    // The seal of one that is closing came.
    void complete(std::uint32_t at, const segment_facts&);
    void lose(std::uint32_t at);
    // Lets go of the oldest so many.
    void release(std::uint32_t count);

    // The most that so many rows ever take, whichever came and went.
    [[nodiscard]] static byte_count charge(std::uint32_t rows) noexcept;
    // One piece, and what lists the pieces of so many rows.
    [[nodiscard]] static byte_count piece_charge() noexcept;
    [[nodiscard]] static byte_count spine_charge(std::uint32_t rows) noexcept;
    // What this one takes that none it is shared with has too.
    [[nodiscard]] byte_count unshared_bytes() const noexcept;

private:
    struct piece final {
        std::shared_ptr<closed_segment[]> rows;
        // Of its rows that are still in the list.
        std::uint64_t readable{0};
    };
    [[nodiscard]] static std::uint32_t
    least_capacity(std::uint32_t rows) noexcept;
    [[nodiscard]] static byte_count
    piece_charge(std::uint32_t capacity) noexcept;
    template<typename Holds>
    [[nodiscard]] std::uint32_t count_while(const Holds&) const noexcept;
    // The row there, in a piece that nobody else has.
    [[nodiscard]] closed_segment& own(std::uint32_t at);
    // All of them into one piece of that many rows.
    void gather(std::uint32_t capacity);
    void add_piece();
    // Into no more than they are charged for.
    void fit();

    std::vector<piece> pieces_;
    // Of the only piece; where there are more, each is whole.
    std::uint32_t capacity_{0};
    // Where the oldest lies in the first piece.
    std::uint32_t first_{0};
    std::uint32_t size_{0};
};

// How far a range's start may rise by its policy: how many of the oldest
// segments each of its rules lets go.
struct allowed_expiry final {
    std::uint32_t by_time{0}, by_bytes{0};
    [[nodiscard]] std::uint32_t segments() const noexcept {
        return by_time < by_bytes ? by_bytes : by_time;
    }
    bool operator==(const allowed_expiry&) const = default;
};
// At a time: one goes once its retry window is over, and either it ended before
// the retention time or as much as is to be kept can be read after it. The end
// of the first `fixed` cannot fall any more. The sweep that proposes an expiry
// and the command that applies it both ask this.
[[nodiscard]] allowed_expiry allowed_by(
  const model::topic_policy&,
  const manifest&,
  std::uint32_t fixed,
  model::served_time at) noexcept;

} // namespace kwaque::metadata
