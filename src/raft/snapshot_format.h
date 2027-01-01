#pragma once

#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/codec/error.h"
#include "src/codec/integer.h"
#include "src/codec/transaction.h"
#include "src/raft/journal_types.h"

#include <seastar/core/future.hh>

#include <cstdint>
#include <optional>
#include <vector>

namespace kwaque::raft {

// A group's snapshot is files of pages. A page names the snapshot and its own
// place, and holds objects of one class; the root page, the last of the last
// file, holds the configuration and each file's length and digest. Nothing in a
// page is of the replica that wrote it.

// Its envelope and its head.
inline constexpr byte_count snapshot_page_overhead{120};
inline constexpr byte_count snapshot_page_entries_max{
  snapshot_page_bytes_max.value() - snapshot_page_overhead.value()};

enum class snapshot_class : std::uint16_t {
    root = 1,
    group_state = 2,
    topics = 3,
    topic_ranges = 4,
    ranges = 5,
    manifest = 6,
    producers = 7,
    catalog_rows = 8
};
enum class snapshot_field : std::uint16_t {
    head = 64,
    configuration,
    file_reference,
    padding
};

// The state of `group` as its log's entries up to last_index made it.
struct snapshot_identity final {
    group_id group;
    log_index last_index;
    log_term last_term;
    entry_chain chain;
    bool operator==(const snapshot_identity&) const = default;
};
struct snapshot_place final {
    std::uint32_t file{0};
    std::uint32_t page{0};
    bool operator==(const snapshot_place&) const = default;
};
struct snapshot_page_head final {
    // Any but the root's. A group's state is one object, in the first page of
    // the first file, and that page holds nothing else.
    snapshot_class objects;
    snapshot_place place;
    std::uint32_t count;
    // Of every object, or 0 where each states its own.
    std::uint32_t width;
    // The first object's ordinal in its class.
    std::uint64_t first;
    bool operator==(const snapshot_page_head&) const = default;
};

// `objects` is their encoding, whole and at most snapshot_page_entries_max.
[[nodiscard]] seastar::future<codec::result<bytes::fragmented_buffer>>
encode_snapshot_page(
  snapshot_identity,
  snapshot_page_head,
  bytes::fragmented_buffer objects,
  codec::cooperative_work&,
  byte_count remaining,
  bytes::allocation_charge_fn);
struct decoded_snapshot_page final {
    snapshot_page_head head;
    // Zero-copy. Their count and width hold of its length; what they say is
    // their owner's to check.
    bytes::fragmented_buffer objects;
    codec::decode_budget remaining;
};
// A sound page of another snapshot or another place, the root among them, is
// wrong_context. A failure restores the input.
[[nodiscard]] seastar::future<codec::result<decoded_snapshot_page>>
decode_snapshot_page(
  bytes::fragmented_buffer_parser&,
  snapshot_identity,
  snapshot_place,
  codec::decode_budget,
  codec::cooperative_work&,
  codec::field_context = {},
  codec::input_boundary = codec::input_boundary::open);

struct snapshot_file_reference final {
    std::uint32_t pages;
    byte_count bytes;
    // Of the whole file; of the last, of what stands before the root page.
    codec::immutable_object_digest digest;
    bool operator==(const snapshot_file_reference&) const = default;
};
struct snapshot_root final {
    // As of the snapshot's last index.
    group_configuration configuration;
    // Every file in order. The last counts the root page.
    std::vector<snapshot_file_reference> files;
    bool operator==(const snapshot_root&) const = default;
};
[[nodiscard]] codec::result<byte_count>
snapshot_root_bytes(const group_configuration&, std::uint32_t files) noexcept;
// The most that one of so many files takes, whatever its configuration.
[[nodiscard]] byte_count snapshot_root_bytes_max(std::uint64_t files) noexcept;
struct encoded_snapshot_root final {
    bytes::fragmented_buffer bytes;
    // What a marker names the snapshot by.
    snapshot_reference reference;
};
// The last file's length counts the root page, of snapshot_root_bytes(). The
// root stays alive and unmoved until the call ends.
[[nodiscard]] seastar::future<codec::result<encoded_snapshot_root>>
encode_snapshot_root(
  snapshot_identity,
  const snapshot_root&,
  codec::cooperative_work&,
  byte_count remaining,
  bytes::allocation_charge_fn);
struct decoded_snapshot_root final {
    snapshot_root value;
    entry_chain chain;
    codec::decode_budget remaining;
};
// The page `reference` names: its bytes are those the reference's digest is of,
// and its files are the reference's in number and length. Without a `chain`, as
// when a log kept from below its snapshot has lost the marker that states one,
// the root's own is returned for that log to be held to.
[[nodiscard]] seastar::future<codec::result<decoded_snapshot_root>>
decode_snapshot_root(
  bytes::fragmented_buffer_parser&,
  group_id,
  const snapshot_reference&,
  std::optional<entry_chain> chain,
  codec::decode_budget,
  codec::cooperative_work&,
  codec::field_context = {},
  codec::input_boundary = codec::input_boundary::open);

} // namespace kwaque::raft
