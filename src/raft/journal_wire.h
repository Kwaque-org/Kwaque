#pragma once

#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/error.h"
#include "src/codec/wire.h"
#include "src/raft/journal_types.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <utility>
#include <vector>

namespace kwaque::raft::detail {

using codec::wire_reader;
using codec::wire_writer;

inline void put_voter(wire_writer& out, const voter_key& key) noexcept {
    out.id(key.broker).id(key.replica);
}
[[nodiscard]] inline voter_key read_voter(wire_reader& in) noexcept {
    const auto broker = in.id<model::broker_id>();
    return {broker, in.id<replica_incarnation_id>()};
}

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
        members.push_back(read_voter(in));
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
