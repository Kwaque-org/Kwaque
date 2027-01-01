#pragma once

#include "src/codec/tests/format_fixture.h"
#include "src/raft/journal_format.h"
#include "src/raft/snapshot_format.h"
#include "src/storage/tests/segment_test_support.h"

#include <array>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

// One group's short history on one shard, as testdata/journal states it byte by
// byte: a store's first file, a topic's creation, a snapshot, the cut to a
// second file, and the footer a second start leaves in it. What stands here is
// what those bytes say.
namespace kwaque::raft::testing {
using storage::testing::alignment;
using storage::testing::buffer;
using storage::testing::charge;
using storage::testing::flat;
using storage::testing::repair;
using storage::testing::reserve;

inline std::string fixture(std::string_view name) {
    return codec::testing::format_fixture::read_file(
      "src/raft/tests/testdata/journal/" + std::string{name} + ".hex", 65536);
}
template<typename Id>
Id named(std::string_view text) {
    const auto raw = storage::testing::hex(text);
    std::array<std::uint8_t, Id::width> bytes{};
    for (std::size_t i = 0; i != bytes.size(); ++i)
        bytes.at(i) = static_cast<std::uint8_t>(raw.at(i));
    return Id::make(bytes).value();
}
template<typename Digest>
Digest digest_of(std::string_view text) {
    const auto raw = storage::testing::hex(text);
    codec::content_digest bytes{};
    for (std::size_t i = 0; i != bytes.size(); ++i)
        bytes.at(i) = static_cast<unsigned char>(raw.at(i));
    return Digest{bytes};
}

inline storage::local_store_context owner(std::uint32_t shard = 0) {
    return storage::local_store_context::make(
             named<model::cluster_id>("9057767f9c7545cca62b5e7eb1627eeb"),
             named<model::broker_id>("641bbfcd6b504288879c3ff4d2621077"),
             named<storage::device_store_id>(
               "960a803bfaa544b2a6e62601d9a75379"),
             shard)
      .value();
}
inline journal_incarnation_id first_file() {
    return named<journal_incarnation_id>("078bfd7920ea407282c74856ce079f53");
}
inline journal_incarnation_id second_file() {
    return named<journal_incarnation_id>("cfceabf0860443e9acacf572282970bd");
}
inline journal_file_context file_context(
  journal_incarnation_id file = first_file(),
  std::uint64_t unit = 4096,
  std::uint32_t shard = 0) {
    return {owner(shard), file, alignment(unit), 1};
}
inline voter_key self() {
    return {
      owner().broker(),
      named<replica_incarnation_id>("851635ec4bff4a8f881c3a30208b3309")};
}
inline constexpr group_id vnode_zero{group_kind::vnode, 0};
inline entry_chain chain_at_two() {
    return digest_of<entry_chain>("eae4885bd19800743faccc357ae5709e");
}
inline entry_chain chain_at_six() {
    return digest_of<entry_chain>("e8e9924e836ec0e9360084c952843f99");
}
inline group_configuration one_voter() {
    return group_configuration::make({.voters = {self()}}).value();
}
inline snapshot_reference snapshot_at_six() {
    return {
      .last_index = log_index{6},
      .last_term = log_term{1},
      .file_count = 1,
      .root_bytes = byte_count{4096},
      .root_position = 20480,
      .root_digest = digest_of<codec::immutable_object_digest>(
        "126786995077dd5a7a6f482a44d2f189"),
      .state_bytes = byte_count{24576}};
}

// A fixed record of the history: its bytes' name, its value, and where it lies.
struct placed_record final {
    std::string_view name;
    journal_fixed_record value;
    journal_incarnation_id file;
    std::uint64_t position;
    journal_stamps stamps;
};
inline journal_stamps
stamped(bool ends_write, std::uint64_t certified_end) noexcept {
    return {ends_write, runtime::file_position{certified_end}};
}
inline std::vector<placed_record> placed_records() {
    const byte_count capacity{16_MiB};
    return {
      {"journal_file_header",
       journal_file_header{
         .sequence = 1,
         .capacity = capacity,
         .predecessor = std::nullopt,
         .start_number = 1},
       first_file(),
       0,
       stamped(true, 0)},
      {"journal_hard_state",
       hard_state_record{
         vnode_zero, {log_term{1}, self(), log_index{0}, self().replica}},
       first_file(),
       4096,
       stamped(false, 0)},
      {"journal_snapshot_marker",
       snapshot_marker{
         vnode_zero,
         snapshot_marker_kind::taken,
         snapshot_at_six(),
         chain_at_six(),
         one_voter()},
       first_file(),
       12288,
       stamped(true, 12288)},
      {"journal_compact",
       group_compaction{vnode_zero, log_index{6}, log_term{1}, chain_at_six()},
       first_file(),
       16384,
       stamped(true, 16384)},
      {"journal_sealed",
       journal_seal{
         2,
         digest_of<codec::immutable_object_digest>(
           "b1204419138ff4316b92e3dcbb0b1ca9")},
       first_file(),
       20480,
       stamped(true, 20480)},
      {"journal_next_file_header",
       journal_file_header{
         .sequence = 2,
         .capacity = capacity,
         .predecessor
         = journal_predecessor{first_file(), runtime::file_position{20480}, digest_of<codec::immutable_object_digest>("dfd2f17343c38ccc011fb08f36f66c3a")},
         .start_number = 1},
       second_file(),
       0,
       stamped(false, 0)},
      {"journal_group_summary",
       group_summary{
         .group = vnode_zero,
         .state = {log_term{1}, self(), log_index{6}, self().replica},
         .first_index = log_index{7},
         .last_index = log_index{6},
         .last_term = log_term{1},
         .last_chain = chain_at_six(),
         .prior_term = log_term{1},
         .prior_chain = chain_at_six(),
         .snapshot = snapshot_at_six(),
         .configuration = one_voter()},
       second_file(),
       248,
       stamped(true, 0)},
      {"journal_hard_state_no_vote",
       hard_state_record{
         vnode_zero, {log_term{2}, std::nullopt, log_index{6}, self().replica}},
       second_file(),
       4096,
       stamped(true, 4096)},
      {"journal_footer",
       journal_footer{2},
       second_file(),
       capacity.value() - 4096,
       stamped(true, 8192)}};
}

struct placed_entries final {
    std::string_view name;
    std::uint64_t first;
    std::vector<journal_entry_head> heads;
    // Of the entry before the first, and of the last.
    entry_chain before, after;
    std::uint64_t position;
    journal_stamps stamps;
};
inline std::vector<placed_entries> placed_entry_records() {
    const auto command = [](std::uint32_t bytes) {
        return journal_entry_head{log_term{1}, entry_kind::command, bytes};
    };
    return {
      {"journal_entries_bootstrap",
       1,
       {{log_term{1}, entry_kind::configuration, 48}, command(80)},
       empty_chain,
       chain_at_two(),
       4280,
       stamped(true, 0)},
      {"journal_entries_create",
       3,
       {command(216), command(112), command(136), command(176)},
       chain_at_two(),
       chain_at_six(),
       8192,
       stamped(true, 8192)}};
}
// The entries' data as they lie in a record's bytes: each after its head, the
// first after the entries' own.
inline std::vector<std::string>
entry_data(const std::string& wire, const std::vector<journal_entry_head>& of) {
    std::vector<std::string> data;
    std::size_t at = journal_record_overhead.value() + 24;
    for (const auto& head : of) {
        data.push_back(wire.substr(at + 16, head.bytes));
        at += 16 + (head.bytes + 7) / 8 * 8;
    }
    return data;
}

inline operator_request request_of_fixture() {
    return {
      .request = named<operator_request_id>("f90835691c314598bc12d5af646d9f0c"),
      .action = operator_action::quarantine_segment,
      .target = named<model::segment_id>("ed06b44464b740ccb803baa7c42b0496"),
      .created_at = runtime::wall_time{1767225600000000050},
      .reason = "flipped byte found by inspection"};
}
inline storage::local_store_context whole_store() {
    return storage::local_store_context::make(
             owner().cluster(),
             owner().broker(),
             owner().device(),
             storage::local_store_shard)
      .value();
}

inline snapshot_identity snapshot_of_fixture() {
    return {vnode_zero, log_index{6}, log_term{1}, chain_at_six()};
}
inline snapshot_root root_of_fixture() {
    return {
      one_voter(),
      {{6,
        byte_count{24576},
        digest_of<codec::immutable_object_digest>(
          "796d98ed50b390d9d2122abd8cb41b30")}}};
}
struct placed_page final {
    std::string_view name;
    snapshot_page_head head;
    std::size_t object_bytes;
};
inline std::vector<placed_page> placed_pages() {
    return {
      {"snapshot_group_state",
       {snapshot_class::group_state, {0, 0}, 1, 64, 0},
       64},
      {"snapshot_topics", {snapshot_class::topics, {0, 1}, 1, 0, 0}, 184},
      {"snapshot_topic_ranges",
       {snapshot_class::topic_ranges, {0, 2}, 1, 112, 0},
       112},
      {"snapshot_ranges", {snapshot_class::ranges, {0, 3}, 1, 0, 0}, 344},
      {"snapshot_manifest", {snapshot_class::manifest, {0, 4}, 1, 0, 0}, 160}};
}
} // namespace kwaque::raft::testing
