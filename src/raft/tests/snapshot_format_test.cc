#include "src/codec/xxh3.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/tests/journal_fixture.h"

#include <seastar/core/abort_source.hh>

#include <gtest/gtest.h>

#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::raft {
namespace {
using namespace testing;
using bytes::fragmented_buffer_parser;

constexpr std::size_t head_at = 32, objects_at = 120;

struct account final {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
};
codec::result<decoded_snapshot_page> read_page(
  const std::string& wire,
  snapshot_place place,
  const snapshot_identity& snapshot = snapshot_of_fixture(),
  std::size_t width = 67) {
    account account;
    fragmented_buffer_parser input{buffer(wire, width)};
    auto decoded
      = decode_snapshot_page(
          input, snapshot, place, reserve(input, account.work), account.work)
          .get();
    EXPECT_EQ(
      input.bytes_consumed().value(), decoded ? wire.size() : std::size_t{0});
    return decoded;
}
codec::result<decoded_snapshot_root> read_root(
  const std::string& wire,
  const snapshot_reference& reference = snapshot_at_six(),
  group_id group = vnode_zero,
  std::optional<entry_chain> chain = chain_at_six()) {
    account account;
    // Wide enough for the largest root in one buffer of the fixtures' own.
    fragmented_buffer_parser input{buffer(wire, 137)};
    auto decoded = decode_snapshot_root(
                     input,
                     group,
                     reference,
                     chain,
                     reserve(input, account.work),
                     account.work)
                     .get();
    EXPECT_EQ(
      input.bytes_consumed().value(), decoded ? wire.size() : std::size_t{0});
    return decoded;
}
template<typename T>
errc code_of(const codec::result<T>& result) {
    return result ? errc::success : result.error().code();
}
snapshot_reference naming(const std::string& wire) {
    auto reference = snapshot_at_six();
    reference.root_digest = codec::immutable_object_digest{
      codec::xxh3_128(wire.data(), wire.size())};
    return reference;
}

TEST(SnapshotFormatTest, EachPageIsItsStatedBytes) {
    for (const auto& test : placed_pages()) {
        SCOPED_TRACE(test.name);
        const auto wire = fixture(test.name);
        const auto objects = wire.substr(objects_at, test.object_bytes);
        account account;
        const auto encoded = encode_snapshot_page(
                               snapshot_of_fixture(),
                               test.head,
                               buffer(objects, 31),
                               account.work,
                               byte_count{4_MiB},
                               charge)
                               .get();
        ASSERT_TRUE(encoded.has_value());
        EXPECT_EQ(flat(*encoded), wire);
        for (const std::size_t width : {7U, 67U, 4096U}) {
            const auto decoded = read_page(
              wire, test.head.place, snapshot_of_fixture(), width);
            ASSERT_TRUE(decoded.has_value());
            EXPECT_EQ(decoded->head, test.head);
            EXPECT_EQ(flat(decoded->objects), objects);
        }
        auto damaged = wire;
        for (std::size_t at = 0; at != wire.size(); ++at) {
            damaged[at] ^= 0x10;
            EXPECT_FALSE(read_page(damaged, test.head.place).has_value()) << at;
            damaged[at] ^= 0x10;
        }
    }
}

TEST(SnapshotFormatTest, TheRootIsItsStatedBytesAndNamesTheSnapshot) {
    const auto wire = fixture("snapshot_root");
    account account;
    const auto encoded = encode_snapshot_root(
                           snapshot_of_fixture(),
                           root_of_fixture(),
                           account.work,
                           byte_count{4_MiB},
                           charge)
                           .get();
    ASSERT_TRUE(encoded.has_value());
    EXPECT_EQ(flat(encoded->bytes), wire);
    EXPECT_EQ(encoded->reference, snapshot_at_six());
    EXPECT_EQ(snapshot_root_bytes(one_voter(), 1).value().value(), wire.size());
    const auto decoded = read_root(wire);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->value, root_of_fixture());
    EXPECT_EQ(decoded->chain, chain_at_six());
}

TEST(SnapshotFormatTest, APagesBoundsAreRefused) {
    constexpr auto malformed = errc::malformed_data;
    struct change final {
        std::size_t at;
        std::uint64_t value;
        std::size_t width;
        errc reason;
    };
    const auto check = [](
                         std::string_view name,
                         snapshot_place place,
                         const std::vector<change>& changes) {
        for (const auto& one : changes) {
            auto wire = fixture(name);
            storage::testing::put(wire, head_at + one.at, one.value, one.width);
            repair(wire);
            EXPECT_EQ(code_of(read_page(wire, place)), one.reason)
              << name << ' ' << one.at << " = " << one.value;
        }
    };
    check(
      "snapshot_manifest",
      {0, 4},
      {{0, 0, 2, malformed},
       {0, 9, 2, errc::unsupported_format},
       // The root's class, in an ordinary page's place.
       {0, 1, 2, errc::wrong_context},
       // A group's state stands first, alone.
       {0, 2, 2, malformed},
       {2, 0, 2, malformed},
       {2, 2, 2, errc::unsupported_format},
       {4, 0, 2, malformed},
       {4, 3, 2, errc::unsupported_format},
       {6, 1, 1, malformed},
       {8, 4096, 4, malformed},
       {8, 1, 4, errc::wrong_context},
       {12, 3815, 4, malformed},
       {12, 4096, 4, malformed},
       // Where each object states its own length, only their owner can tell
       // that the last ends before the padding begins.
       {12, 3808, 4, errc::success},
       {16, 0, 8, errc::wrong_context},
       {32, 1, 1, malformed},
       {47, 1, 1, malformed},
       {48, 0, 8, malformed},
       {48, 7, 8, errc::wrong_context},
       {56, 0, 8, malformed},
       {56, 2, 8, errc::wrong_context},
       {64, 1024, 4, malformed},
       {64, 1, 4, errc::wrong_context},
       {68, 256, 4, malformed},
       {68, 2, 4, errc::wrong_context},
       {72, 0, 4, malformed},
       {72, 21, 4, malformed},
       {76, 159, 4, malformed},
       {76, 160, 4, errc::success},
       {80, std::numeric_limits<std::uint64_t>::max(), 8, malformed}});
    check(
      "snapshot_group_state",
      {0, 0},
      {{0, 3, 2, malformed},
       {12, 3904, 4, malformed},
       {12, 0, 4, malformed},
       {72, 2, 4, malformed},
       {76, 32, 4, malformed},
       {76, 0, 4, errc::success},
       {80, 1, 8, malformed}});
    // A page ends on the format's unit and pads no more than it must.
    const auto resized = [&](std::size_t bytes) {
        auto body = fixture("snapshot_manifest").substr(32);
        body.resize(bytes - 32, '\0');
        storage::testing::put(body, 12, bytes - 32 - 88 - 160, 4);
        return code_of(
          read_page(storage::testing::frame(std::move(body), 13), {0, 4}));
    };
    EXPECT_EQ(resized(4096), errc::success);
    EXPECT_EQ(resized(4088), malformed);
    EXPECT_EQ(resized(8192), malformed);
    // Padding is zeros.
    auto dirty = fixture("snapshot_manifest");
    dirty.back() = '\1';
    repair(dirty);
    EXPECT_EQ(code_of(read_page(dirty, {0, 4})), malformed);
}

TEST(SnapshotFormatTest, ARootsBoundsAreRefused) {
    constexpr auto malformed = errc::malformed_data;
    struct change final {
        std::size_t at;
        std::uint64_t value;
        std::size_t width;
        errc reason;
    };
    // The configuration, one voter, then the one file.
    constexpr std::size_t counts = 88, file = counts + 16 + 32;
    const std::vector<change> changes{
      {0, 3, 2, errc::wrong_context},
      {12, 3872, 4, malformed},
      {48, 7, 8, errc::wrong_context},
      {64, 1, 4, malformed},
      {68, 1, 4, malformed},
      {72, 0, 4, malformed},
      {72, 2, 4, malformed},
      {76, 0, 4, malformed},
      {76, 32, 4, malformed},
      {80, 1, 8, malformed},
      {counts, 0, 2, malformed},
      {counts, 2, 2, malformed},
      {counts, 17, 2, malformed},
      {counts + 2, 1, 2, malformed},
      {counts + 8, 1, 1, malformed},
      {counts + 9, 1, 1, malformed},
      {counts + 15, 1, 1, malformed},
      {file, 1, 4, malformed},
      {file + 4, 0, 4, malformed},
      {file + 4, 2, 4, malformed},
      {file + 4, 257, 4, malformed},
      {file + 8, 24575, 8, malformed},
      {file + 8, 20480, 8, malformed},
      // A sound root, of a longer file than the one asked for.
      {file + 8, 28672, 8, errc::wrong_context},
      {file + 32, 1, 1, malformed},
      {file + 47, 1, 1, malformed}};
    for (const auto& one : changes) {
        auto wire = fixture("snapshot_root");
        storage::testing::put(wire, head_at + one.at, one.value, one.width);
        repair(wire);
        EXPECT_EQ(code_of(read_root(wire, naming(wire))), one.reason)
          << one.at << " = " << one.value;
    }
}

// The marker pins the root's very bytes: a sound root of other contents is
// refused though it names the same snapshot.
TEST(SnapshotFormatTest, ARootIsReadOnlyAsItsReferenceNamesIt) {
    const auto wire = fixture("snapshot_root");
    auto other = wire;
    other[head_at + 88 + 16 + 32 + 16] ^= 1;
    repair(other);
    EXPECT_EQ(code_of(read_root(other)), errc::corrupt_data);
    EXPECT_EQ(code_of(read_root(other, naming(other))), errc::success);

    EXPECT_EQ(
      code_of(read_root(wire, snapshot_at_six(), {group_kind::vnode, 1})),
      errc::wrong_context);
    EXPECT_EQ(
      code_of(read_root(wire, snapshot_at_six(), vnode_zero, chain_at_two())),
      errc::wrong_context);
    // A log kept from below its snapshot learns the chain from the root.
    const auto unchained = read_root(
      wire, snapshot_at_six(), vnode_zero, std::nullopt);
    ASSERT_TRUE(unchained.has_value());
    EXPECT_EQ(unchained->chain, chain_at_six());
    EXPECT_EQ(
      code_of(read_root(wire, snapshot_at_six(), vnode_zero, empty_chain)),
      errc::invalid_argument);
    auto reference = snapshot_at_six();
    reference.last_index = log_index{7};
    EXPECT_EQ(code_of(read_root(wire, reference)), errc::wrong_context);
    reference = snapshot_at_six();
    reference.last_term = log_term{2};
    EXPECT_EQ(code_of(read_root(wire, reference)), errc::wrong_context);
    reference = snapshot_at_six();
    reference.file_count = 2;
    reference.state_bytes = byte_count{28672};
    EXPECT_EQ(code_of(read_root(wire, reference)), errc::wrong_context);
    reference = snapshot_at_six();
    reference.last_term = {};
    EXPECT_EQ(code_of(read_root(wire, reference)), errc::invalid_argument);
    // Neither page reads as the other.
    EXPECT_EQ(code_of(read_page(wire, {0, 5})), errc::wrong_context);
    const auto page = fixture("snapshot_manifest");
    EXPECT_EQ(code_of(read_root(page, naming(page))), errc::wrong_context);
}

TEST(SnapshotFormatTest, ALargestRootAndPageRoundTrip) {
    std::vector<voter_key> keys;
    for (std::uint8_t i = 1; i <= 48; ++i)
        keys.push_back(
          {storage::testing::id<model::broker_id>(i),
           storage::testing::id<replica_incarnation_id>(i)});
    const auto part = [&](std::ptrdiff_t from) {
        return std::vector<voter_key>(
          keys.begin() + from, keys.begin() + from + 16);
    };
    snapshot_root root{
      group_configuration::make({.voters = part(0),
                                 .outgoing = part(16),
                                 .learners = part(32),
                                 .learners_next = part(16)})
        .value(),
      {}};
    const auto digest = snapshot_at_six().root_digest;
    root.files.assign(1024, {256, byte_count{256 * 65536}, digest});
    const auto size = snapshot_root_bytes(root.configuration, 1024).value();
    EXPECT_LE(size, snapshot_page_bytes_max);
    root.files.back() = {1, size, digest};
    account account;
    const auto encoded
      = encode_snapshot_root(
          snapshot_of_fixture(), root, account.work, byte_count{4_MiB}, charge)
          .get();
    ASSERT_TRUE(encoded.has_value());
    EXPECT_EQ(encoded->reference.root_position, 0U);
    const auto wire = flat(encoded->bytes);
    EXPECT_EQ(wire.size(), size.value());
    const auto decoded = read_root(wire, encoded->reference);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->value, root);

    const std::string objects(snapshot_page_entries_max.value(), 'o');
    snapshot_page_head head{
      snapshot_class::topics,
      {1023, 255},
      static_cast<std::uint32_t>(objects.size() / 8),
      8,
      std::numeric_limits<std::uint64_t>::max() - objects.size() / 8};
    const auto page = encode_snapshot_page(
                        snapshot_of_fixture(),
                        head,
                        buffer(objects, 137),
                        account.work,
                        byte_count{4_MiB},
                        charge)
                        .get();
    ASSERT_TRUE(page.has_value());
    EXPECT_EQ(page->size(), snapshot_page_bytes_max);
    const auto back = read_page(
      flat(*page), head.place, snapshot_of_fixture(), 137);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(back->head, head);
    EXPECT_EQ(flat(back->objects), objects);
}

TEST(SnapshotFormatTest, WhatCannotBeReadIsNotWritten) {
    account account;
    const auto page = [&](auto change, std::size_t bytes = 64) {
        auto head = placed_pages()[0].head;
        head.objects = snapshot_class::topics;
        head.place = {0, 1};
        change(head);
        return code_of(encode_snapshot_page(
                         snapshot_of_fixture(),
                         head,
                         buffer(std::string(bytes, 'p'), 4096),
                         account.work,
                         byte_count{4_MiB},
                         charge)
                         .get());
    };
    constexpr auto invalid = errc::invalid_argument;
    EXPECT_EQ(page([](auto&) {}), errc::success);
    EXPECT_EQ(page([](auto& h) { h.objects = snapshot_class::root; }), invalid);
    EXPECT_EQ(page([](auto& h) { h.objects = snapshot_class{9}; }), invalid);
    EXPECT_EQ(page([](auto& h) { h.place = {0, 0}; }), invalid);
    EXPECT_EQ(
      page([](auto& h) { h.objects = snapshot_class::group_state; }), invalid);
    EXPECT_EQ(page([](auto& h) { h.place = {1024, 0}; }), invalid);
    EXPECT_EQ(page([](auto& h) { h.place = {0, 256}; }), invalid);
    EXPECT_EQ(page([](auto& h) { h.count = 0; }), invalid);
    EXPECT_EQ(page([](auto& h) { h.count = 2; }), invalid);
    EXPECT_EQ(
      page([](auto& h) {
          h.width = 0;
          h.count = 8;
      }),
      errc::success);
    EXPECT_EQ(
      page([](auto& h) {
          h.width = 0;
          h.count = 9;
      }),
      invalid);
    EXPECT_EQ(page([](auto& h) { h.width = 0; }, 60), invalid);
    const auto over = snapshot_page_entries_max.value() + 1;
    EXPECT_EQ(
      page([&](auto& h) { h.width = static_cast<std::uint32_t>(over); }, over),
      invalid);

    const auto root = [&](auto change) {
        auto value = root_of_fixture();
        change(value);
        return code_of(encode_snapshot_root(
                         snapshot_of_fixture(),
                         value,
                         account.work,
                         byte_count{4_MiB},
                         charge)
                         .get());
    };
    EXPECT_EQ(root([](auto&) {}), errc::success);
    for (const std::uint32_t files : {0U, 1025U})
        EXPECT_EQ(code_of(snapshot_root_bytes(one_voter(), files)), invalid);
    // Of a file before the last.
    const auto first = [&](std::uint32_t pages, std::uint64_t bytes) {
        return root([&](auto& r) {
            r.files.insert(
              r.files.begin(), {pages, byte_count{bytes}, r.files[0].digest});
        });
    };
    EXPECT_EQ(first(256, 256 * 65536), errc::success);
    EXPECT_EQ(first(2, 8192), errc::success);
    EXPECT_EQ(first(0, 0), invalid);
    EXPECT_EQ(first(257, 257 * 4096), invalid);
    EXPECT_EQ(first(2, 8193), invalid);
    EXPECT_EQ(first(2, 4096), invalid);
    EXPECT_EQ(first(2, 135168), invalid);
    // A root alone, of a group with no state; and one that begins a second
    // file.
    EXPECT_EQ(
      root([](auto& r) {
          r.files[0].pages = 1;
          r.files[0].bytes = byte_count{4096};
      }),
      invalid);
    EXPECT_EQ(
      root([](auto& r) {
          r.files[0].pages = 1;
          r.files[0].bytes = byte_count{4096};
          r.files.push_back(r.files[0]);
      }),
      errc::success);
    // More before the root than its file's other page can hold.
    EXPECT_EQ(
      root([](auto& r) {
          r.files[0].pages = 2;
          r.files[0].bytes = byte_count{65536 + 4096};
      }),
      errc::success);
    EXPECT_EQ(
      root([](auto& r) {
          r.files[0].pages = 2;
          r.files[0].bytes = byte_count{65536 + 8192};
      }),
      invalid);
    // A root of two units after one page, whose file is two units long.
    EXPECT_EQ(
      root([](auto& r) {
          r.files.assign(100, {2, byte_count{8192}, r.files[0].digest});
      }),
      invalid);
    for (const auto& wrong : std::vector<snapshot_identity>{
           {vnode_zero, log_index{0}, log_term{1}, chain_at_six()},
           {vnode_zero, log_index{6}, log_term{0}, chain_at_six()},
           {vnode_zero, log_index{6}, log_term{1}, empty_chain},
           {{group_kind::vnode, 4096},
            log_index{6},
            log_term{1},
            chain_at_six()},
           {group_id{}, log_index{6}, log_term{1}, chain_at_six()}}) {
        EXPECT_EQ(
          code_of(
            encode_snapshot_root(
              wrong, root_of_fixture(), account.work, byte_count{4_MiB}, charge)
              .get()),
          invalid);
        EXPECT_EQ(
          code_of(encode_snapshot_page(
                    wrong,
                    placed_pages()[0].head,
                    buffer(std::string(64, 'p'), 4096),
                    account.work,
                    byte_count{4_MiB},
                    charge)
                    .get()),
          invalid);
        EXPECT_EQ(
          code_of(read_page(fixture("snapshot_manifest"), {0, 4}, wrong)),
          invalid);
    }
    EXPECT_EQ(root([](auto& r) { r.files.clear(); }), invalid);
    EXPECT_EQ(
      root([](auto& r) {
          const auto one = r.files[0];
          r.files.assign(1025, one);
      }),
      invalid);
    EXPECT_EQ(root([](auto& r) { r.files[0].pages = 0; }), invalid);
    EXPECT_EQ(root([](auto& r) { r.files[0].pages = 7; }), invalid);
    EXPECT_EQ(root([](auto& r) { r.files[0].pages = 1; }), invalid);
    EXPECT_EQ(
      root([](auto& r) { r.files[0].bytes = byte_count{24577}; }), invalid);

    // Nothing is made that the operation has no room for.
    EXPECT_EQ(
      code_of(encode_snapshot_root(
                snapshot_of_fixture(),
                root_of_fixture(),
                account.work,
                byte_count{64},
                charge)
                .get()),
      errc::resource_exhausted);
}
} // namespace
} // namespace kwaque::raft
