#pragma once

#include "src/base/result.h"
#include "src/base/units.h"
#include "src/codec/digest.h"
#include "src/model/identity.h"

#include <compare>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

namespace kwaque::raft {
namespace detail {
struct replica_incarnation_id_tag;
struct journal_incarnation_id_tag;
struct operator_request_id_tag;
struct log_index_tag;
struct log_term_tag;
struct entry_chain_tag;
} // namespace detail

// One replica of one group on one store, minted when it is created there and
// never used again: a replica removed and made again is another voter.
using replica_incarnation_id
  = model::detail::object_id<detail::replica_incarnation_id_tag>;
// One use of a journal file, from the cut that takes it to its zeroing.
using journal_incarnation_id
  = model::detail::object_id<detail::journal_incarnation_id_tag>;
using operator_request_id
  = model::detail::object_id<detail::operator_request_id_tag>;

// Entries count from index 1 in terms from 1; index 0 stands before the first.
using log_index = kwaque::detail::strong_count<detail::log_index_tag>;
using log_term = kwaque::detail::strong_count<detail::log_term_tag>;
[[nodiscard]] constexpr log_index next(log_index index) noexcept {
    return log_index{index.value() + 1};
}
[[nodiscard]] constexpr log_index previous(log_index index) noexcept {
    return log_index{index.value() - 1};
}

// The digest of a group's log up to an entry: that of the entry before it, the
// entry's index, its head and its data. It depends on the entries alone, not on
// the records, files or replicas that held them.
using entry_chain = codec::detail::digest_value<detail::entry_chain_tag>;
inline constexpr entry_chain empty_chain{codec::content_digest{}};

// The most vnodes a cluster's ring has.
inline constexpr std::uint32_t vnode_groups_max = 4096;
enum class group_kind : std::uint16_t { vnode = 1, shard_catalog = 2 };
struct group_id final {
    group_kind kind;
    // A vnode's place in the ring, or the shard whose catalog it is.
    std::uint32_t number;
    auto operator<=>(const group_id&) const = default;
};
[[nodiscard]] constexpr bool is_valid(const group_id& group) noexcept {
    return group.kind == group_kind::vnode
             ? group.number < vnode_groups_max
             : group.kind == group_kind::shard_catalog;
}

// One replica of a group on its store. A group's number may be another
// replica's once this one left.
struct group_replica final {
    group_id group;
    replica_incarnation_id replica;
    bool operator==(const group_replica&) const = default;
};

struct voter_key final {
    model::broker_id broker;
    replica_incarnation_id replica;
    bool operator==(const voter_key&) const = default;
    [[nodiscard]] bool canonical_less(const voter_key& other) const noexcept {
        return broker == other.broker ? replica.canonical_less(other.replica)
                                      : broker.canonical_less(other.broker);
    }
};

struct hard_state final {
    log_term term;
    // None while the replica has not voted in this term.
    std::optional<voter_key> vote;
    log_index commit;
    replica_incarnation_id replica;
    bool operator==(const hard_state&) const = default;
};

inline constexpr std::size_t maximum_configuration_voters = 16;

// A group's members. Joint while it has outgoing voters: a decision then needs
// a majority of both lists of voters.
class group_configuration final {
public:
    struct lists final {
        std::vector<voter_key> voters{};
        std::vector<voter_key> outgoing{};
        std::vector<voter_key> learners{};
        // Voters of the outgoing list that become learners when it goes.
        std::vector<voter_key> learners_next{};
        bool auto_leave{false};
    };
    // Each list sorted, at most sixteen and with one replica a broker, since a
    // store holds one of a group; a replica that replaces another on its broker
    // comes in as that one goes out. At least one voter; learners are voters of
    // neither list; learners_next are voters of the outgoing list alone; only a
    // joint configuration has them or leaves by itself.
    [[nodiscard]] static result<group_configuration> make(const lists&);
    // The same of the four lists one after another in `members`.
    [[nodiscard]] static result<group_configuration> make(
      std::vector<voter_key> members,
      std::size_t voters,
      std::size_t outgoing,
      std::size_t learners,
      bool auto_leave) noexcept;
    // Whether make() would take them.
    [[nodiscard]] static bool valid(
      std::span<const voter_key> members,
      std::size_t voters,
      std::size_t outgoing,
      std::size_t learners,
      bool auto_leave) noexcept;

    [[nodiscard]] std::span<const voter_key> voters() const noexcept {
        return part(0, voters_);
    }
    [[nodiscard]] std::span<const voter_key> outgoing() const noexcept {
        return part(voters_, outgoing_);
    }
    [[nodiscard]] std::span<const voter_key> learners() const noexcept {
        return part(voters_ + outgoing_, learners_);
    }
    [[nodiscard]] std::span<const voter_key> learners_next() const noexcept {
        const auto before = voters_ + outgoing_ + learners_;
        return part(before, members_.size() - before);
    }
    // All four, in that order.
    [[nodiscard]] std::span<const voter_key> members() const noexcept {
        return members_;
    }
    [[nodiscard]] bool joint() const noexcept { return outgoing_ != 0; }
    [[nodiscard]] bool auto_leave() const noexcept { return auto_leave_; }
    bool operator==(const group_configuration&) const = default;

private:
    group_configuration(
      std::vector<voter_key> members,
      std::size_t voters,
      std::size_t outgoing,
      std::size_t learners,
      bool auto_leave) noexcept
      : members_(std::move(members))
      , voters_(voters)
      , outgoing_(outgoing)
      , learners_(learners)
      , auto_leave_(auto_leave) {}
    [[nodiscard]] std::span<const voter_key>
    part(std::size_t first, std::size_t count) const noexcept {
        return std::span<const voter_key>{members_}.subspan(first, count);
    }
    std::vector<voter_key> members_;
    std::size_t voters_, outgoing_, learners_;
    bool auto_leave_;
};

// A snapshot's pages and files. The page size is the format's, not the store's
// alignment: a snapshot is the same bytes on every device.
inline constexpr byte_count snapshot_page_unit{4_KiB};
inline constexpr byte_count snapshot_page_bytes_max{64_KiB};
inline constexpr std::uint32_t snapshot_file_pages_max = 256;
inline constexpr std::uint32_t snapshot_files_max = 1024;

// Names a snapshot by its root page, the last page of its last file.
struct snapshot_reference final {
    log_index last_index;
    log_term last_term;
    std::uint32_t file_count;
    byte_count root_bytes;
    // In the last file.
    std::uint64_t root_position;
    codec::immutable_object_digest root_digest;
    // Of every file.
    byte_count state_bytes;
    bool operator==(const snapshot_reference&) const = default;
};
[[nodiscard]] result<void>
validate_snapshot_reference(const snapshot_reference&) noexcept;

} // namespace kwaque::raft
