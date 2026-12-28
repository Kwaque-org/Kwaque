#pragma once

#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/codec/error.h"
#include "src/codec/integer.h"
#include "src/raft/journal_types.h"

#include <seastar/core/byteorder.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

namespace kwaque::raft::detail {

// Little-endian fields one after another in a caller's array, whose size the
// caller has checked.
class wire_writer final {
public:
    explicit wire_writer(std::span<char> out) noexcept
      : out_(out) {}
    template<codec::fixed_width_integer T>
    wire_writer& number(T value) noexcept {
        seastar::write_le<T>(take(sizeof(T)), value);
        return *this;
    }
    template<typename Id>
    wire_writer& id(const Id& value) noexcept {
        std::copy(value.bytes().begin(), value.bytes().end(), take(Id::width));
        return *this;
    }
    template<typename Digest>
    wire_writer& digest(const Digest& value) noexcept {
        const auto raw = value.bytes();
        std::copy(raw.begin(), raw.end(), take(raw.size()));
        return zeros(codec::digest_slot_bytes - raw.size());
    }
    wire_writer& zeros(std::size_t count) noexcept {
        std::fill_n(take(count), count, '\0');
        return *this;
    }
    wire_writer& voter(const voter_key& key) noexcept {
        return id(key.broker).id(key.replica);
    }
    wire_writer& text(std::string_view value) noexcept {
        std::copy(value.begin(), value.end(), take(value.size()));
        return *this;
    }
    [[nodiscard]] std::size_t size() const noexcept { return at_; }

private:
    char* take(std::size_t count) noexcept {
        auto* here = out_.subspan(at_, count).data();
        at_ += count;
        return here;
    }
    std::span<char> out_;
    std::size_t at_{0};
};

// The same fields read back. The first field that is not what it must be is
// kept with its place; what is read after it is of no use.
class wire_reader final {
public:
    wire_reader(
      std::span<const char> in,
      codec::field_context context,
      std::uint16_t field) noexcept
      : in_(in)
      , context_(context)
      , field_(field) {}

    template<codec::fixed_width_integer T>
    [[nodiscard]] T number() noexcept {
        return seastar::read_le<T>(take(sizeof(T)));
    }
    // A value of an enumeration from 1 to `last`: 0 is malformed, one above is
    // of a newer format.
    [[nodiscard]] std::uint16_t code(std::uint16_t last) noexcept {
        const auto value = number<std::uint16_t>();
        require(value != 0, 2);
        require(value <= last, 2, errc::unsupported_format);
        return value;
    }
    template<typename Id>
    [[nodiscard]] Id id() noexcept {
        const auto value = maybe<Id>();
        require(value.has_value(), Id::width);
        return value.value_or(Id{});
    }
    // Nothing for the nil ID.
    template<typename Id>
    [[nodiscard]] std::optional<Id> maybe() noexcept {
        std::array<std::uint8_t, Id::width> raw{};
        const auto* from = take(Id::width);
        std::transform(from, from + Id::width, raw.begin(), [](char byte) {
            return static_cast<std::uint8_t>(byte);
        });
        const auto value = Id::make(raw);
        return value ? std::optional{*value} : std::nullopt;
    }
    template<typename Digest>
    [[nodiscard]] Digest digest() noexcept {
        codec::content_digest raw{};
        const auto* from = take(raw.size());
        std::transform(from, from + raw.size(), raw.begin(), [](char byte) {
            return static_cast<unsigned char>(byte);
        });
        zeros(codec::digest_slot_bytes - raw.size());
        return Digest{raw};
    }
    void zeros(std::size_t count) noexcept {
        const auto* from = take(count);
        require(
          std::all_of(from, from + count, [](char byte) { return byte == 0; }),
          count);
    }
    [[nodiscard]] std::string_view text(std::size_t count) noexcept {
        return {take(count), count};
    }
    [[nodiscard]] voter_key voter() noexcept {
        const auto broker = id<model::broker_id>();
        return {broker, id<replica_incarnation_id>()};
    }
    // Refuses the field of `width` bytes just read.
    void require(
      bool holds,
      std::size_t width,
      errc reason = errc::malformed_data) noexcept {
        if (holds || failed_) return;
        failed_ = codec::error{
          reason, context_.family, field_, context_.origin + at_ - width};
    }
    [[nodiscard]] codec::result<void> outcome() const noexcept {
        if (failed_) return codec::failure(*failed_);
        return {};
    }
    [[nodiscard]] std::size_t size() const noexcept { return at_; }

private:
    const char* take(std::size_t count) noexcept {
        const auto* here = in_.subspan(at_, count).data();
        at_ += count;
        return here;
    }
    std::span<const char> in_;
    codec::field_context context_;
    std::uint16_t field_;
    std::size_t at_{0};
    std::optional<codec::error> failed_;
};

inline void put_group(wire_writer& out, const group_id& group) noexcept {
    out.number(static_cast<std::uint16_t>(group.kind))
      .zeros(2)
      .number(group.number);
}
[[nodiscard]] inline group_id read_group(wire_reader& in) noexcept {
    const auto kind = static_cast<group_kind>(in.code(2));
    in.zeros(2);
    const group_id group{kind, in.number<std::uint32_t>()};
    in.require(is_valid(group), 4);
    return group;
}

inline constexpr std::size_t voter_bytes = 32;
inline constexpr std::size_t configuration_head_bytes = 16;
inline constexpr std::size_t configuration_members_max
  = 4 * maximum_configuration_voters;

// The head alone, all zeros for no configuration; the members lie after the
// rest of the fixed fields.
inline void put_configuration_head(
  wire_writer& out, const group_configuration* of) noexcept {
    if (!of) {
        out.zeros(configuration_head_bytes);
        return;
    }
    out.number(static_cast<std::uint16_t>(of->voters().size()))
      .number(static_cast<std::uint16_t>(of->outgoing().size()))
      .number(static_cast<std::uint16_t>(of->learners().size()))
      .number(static_cast<std::uint16_t>(of->learners_next().size()))
      .number(static_cast<std::uint8_t>(of->auto_leave() ? 1 : 0))
      .zeros(7);
}
struct configuration_head final {
    std::uint16_t voters, outgoing, learners, learners_next;
    bool auto_leave;
    [[nodiscard]] std::size_t members() const noexcept {
        return std::size_t{voters} + outgoing + learners + learners_next;
    }
};
[[nodiscard]] inline configuration_head
read_configuration_head(wire_reader& in) noexcept {
    const auto count = [&in] {
        const auto value = in.number<std::uint16_t>();
        in.require(value <= maximum_configuration_voters, 2);
        return value;
    };
    configuration_head head{};
    head.voters = count();
    head.outgoing = count();
    head.learners = count();
    head.learners_next = count();
    const auto leaves = in.number<std::uint8_t>();
    in.require(leaves <= 1, 1);
    head.auto_leave = leaves != 0;
    in.zeros(7);
    return head;
}
// `members` keeps the capacity its caller reserved for the head's count.
[[nodiscard]] inline std::optional<group_configuration> read_members(
  wire_reader& in,
  const configuration_head& head,
  std::vector<voter_key> members) {
    for (std::size_t i = 0; i != head.members(); ++i)
        members.push_back(in.voter());
    auto made = group_configuration::make(
      std::move(members),
      head.voters,
      head.outgoing,
      head.learners,
      head.auto_leave);
    in.require(made.has_value(), head.members() * voter_bytes);
    if (!made) return std::nullopt;
    return std::move(*made);
}

// Admits the work of `bytes` fixed fields in steps that any policy with room
// for one storage page's head has room for.
[[nodiscard]] inline seastar::future<codec::result<void>> admit_fields(
  codec::cooperative_work& work, std::size_t bytes, codec::error anchor) {
    for (std::size_t done = 0; done < bytes; done += 512) {
        if (
          auto ready = co_await work.admit(
            byte_count{1_KiB}, item_count{64}, anchor);
          !ready)
            co_return codec::failure(ready.error());
        if (auto ready = work.poll(anchor); !ready)
            co_return codec::failure(ready.error());
    }
    co_return codec::result<void>{};
}

} // namespace kwaque::raft::detail
