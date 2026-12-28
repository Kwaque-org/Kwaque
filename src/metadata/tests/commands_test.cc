#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/error.h"
#include "src/codec/tests/format_fixture.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/model/identity.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata {
namespace {
using bytes::fragmented_buffer;

std::string fixture(std::string_view name) {
    return codec::testing::format_fixture::read_file(
      "src/raft/tests/testdata/journal/" + std::string{name} + ".hex", 65536);
}
// The 16 bytes of `wire` from `at` on.
template<typename Id>
Id id_at(const std::string& wire, std::size_t at) {
    std::array<std::uint8_t, Id::width> raw{};
    std::transform(
      wire.data() + at, wire.data() + at + raw.size(), raw.begin(), [](char c) {
          return static_cast<std::uint8_t>(c);
      });
    return Id::make(raw).value();
}
fragmented_buffer buffer(const std::string& wire) {
    return fragmented_buffer::copy_of(std::span<const char>{wire}).value();
}
std::string flat(const fragmented_buffer& data) {
    std::string text;
    for (const auto part : data)
        text.append(part.bytes());
    return text;
}
template<typename T>
errc code_of(const codec::result<T>& result) {
    return result ? errc::success : result.error().code();
}

constexpr runtime::wall_time first_time{1767225600000000001};
command vnode_command() {
    const auto wire = fixture("cmd_vnode_bootstrap");
    return {
      .id = id_at<model::command_id>(wire, 8),
      .proposed_at = first_time,
      .body = vnode_bootstrap{
        0,
        {id_at<model::cluster_id>(wire, 32),
         1,
         id_at<model::tenant_id>(wire, 56)}}};
}
command catalog_command() {
    const auto wire = fixture("cmd_catalog_bootstrap");
    return {
      .id = id_at<model::command_id>(wire, 8),
      .proposed_at = first_time,
      .body = catalog_bootstrap{
        0,
        {id_at<model::cluster_id>(wire, 32),
         id_at<model::broker_id>(wire, 48),
         1}}};
}

TEST(MetadataCommandsTest, EachCommandIsItsStatedBytes) {
    const auto both = {
      std::pair{"cmd_vnode_bootstrap", vnode_command()},
      std::pair{"cmd_catalog_bootstrap", catalog_command()}};
    for (const auto& [name, what] : both) {
        SCOPED_TRACE(name);
        const auto wire = fixture(name);
        const auto encoded = encode_command(what);
        ASSERT_TRUE(encoded);
        EXPECT_EQ(flat(*encoded), wire);
        const auto read = decode_command(buffer(wire));
        ASSERT_TRUE(read);
        EXPECT_EQ(*read, what);
    }
}

// A byte of a command that is not what it must be, and what it is refused for.
struct changed final {
    std::size_t at;
    char value;
    errc reason;
};
TEST(MetadataCommandsTest, AFieldThatIsNotWhatItMustBeIsRefused) {
    using enum errc;
    const auto refuses =
      [](const std::string& wire, const std::vector<changed>& changes) {
          for (const auto& one : changes) {
              SCOPED_TRACE(one.at);
              auto other = wire;
              ASSERT_NE(other[one.at], one.value);
              other[one.at] = one.value;
              EXPECT_EQ(code_of(decode_command(buffer(other))), one.reason);
          }
      };
    const std::vector<changed> of_both{
      {0, 0, malformed_data},
      {0, 3, unsupported_format},
      {1, 1, unsupported_format},
      {2, 0, unsupported_format},
      {2, 2, unsupported_format},
      {4, 5, malformed_data},
      {6, 1, malformed_data},
      {31, '\x80', malformed_data}};
    refuses(fixture("cmd_vnode_bootstrap"), of_both);
    refuses(fixture("cmd_catalog_bootstrap"), of_both);
    // A ring of 3, of 8,192 and of 0; a vnode past it.
    refuses(
      fixture("cmd_vnode_bootstrap"),
      {{48, 3, malformed_data},
       {48, 0, malformed_data},
       {52, 1, malformed_data}});
    auto wide = fixture("cmd_vnode_bootstrap");
    wide[48] = 0;
    wide[49] = 0x20;
    EXPECT_EQ(code_of(decode_command(buffer(wide))), malformed_data);
    wide[49] = 0x10;
    EXPECT_EQ(code_of(decode_command(buffer(wide))), success);
    // A shard past the count, or of none.
    refuses(
      fixture("cmd_catalog_bootstrap"),
      {{64, 1, malformed_data}, {68, 0, malformed_data}});
    // Vnode 0 without its tenant, and another vnode with one.
    auto bare = fixture("cmd_vnode_bootstrap");
    std::fill(bare.begin() + 56, bare.end(), '\0');
    EXPECT_EQ(code_of(decode_command(buffer(bare))), malformed_data);
    bare[48] = 2;
    bare[52] = 1;
    EXPECT_EQ(code_of(decode_command(buffer(bare))), success);
    // No identity may be nil, nor the time none.
    for (const auto& [name, at] :
         {std::pair{"cmd_vnode_bootstrap", 8U},
          std::pair{"cmd_vnode_bootstrap", 32U},
          std::pair{"cmd_catalog_bootstrap", 32U},
          std::pair{"cmd_catalog_bootstrap", 48U}}) {
        SCOPED_TRACE(at);
        auto nil = fixture(name);
        std::fill_n(nil.data() + at, 16, '\0');
        EXPECT_EQ(code_of(decode_command(buffer(nil))), malformed_data);
    }
    auto never = fixture("cmd_vnode_bootstrap");
    std::fill_n(never.begin() + 24, 8, '\0');
    EXPECT_EQ(code_of(decode_command(buffer(never))), malformed_data);
}

// Its kind is told before its length is held to it: a newer build's command is
// no damage.
TEST(MetadataCommandsTest, ACommandOfAnotherLengthIsRefused) {
    const auto wire = fixture("cmd_catalog_bootstrap");
    for (const std::size_t length : {0U, 1U, 31U, 32U, 71U})
        EXPECT_EQ(
          code_of(decode_command(buffer(wire.substr(0, length)))),
          errc::malformed_data)
          << length;
    EXPECT_EQ(
      code_of(decode_command(buffer(wire + '\0'))), errc::malformed_data);
    auto newer = wire + std::string(65'000, 'x');
    newer[0] = 3;
    EXPECT_EQ(code_of(decode_command(buffer(newer))), errc::unsupported_format);
}

TEST(MetadataCommandsTest, ACommandThatCouldNotBeReadIsNotWritten) {
    const auto refused = [](command what) {
        EXPECT_EQ(code_of(encode_command(what)), errc::invalid_argument);
    };
    auto of = vnode_command();
    of.id = {};
    refused(of);
    of = vnode_command();
    of.proposed_at = runtime::wall_time{0};
    refused(of);
    of = vnode_command();
    std::get<vnode_bootstrap>(of.body).vnode = 1;
    refused(of);
    of = catalog_command();
    std::get<catalog_bootstrap>(of.body).identity.shard_count = 0;
    refused(of);
}

TEST(MetadataCommandsTest, AStampIsTheTimeAlone) {
    auto encoded = encode_command(catalog_command()).value();
    ASSERT_TRUE(stamp_command(encoded, runtime::wall_time{7}));
    auto expected = catalog_command();
    expected.proposed_at = runtime::wall_time{7};
    EXPECT_EQ(decode_command(encoded).value(), expected);
    auto none = buffer(std::string(31, 'x'));
    EXPECT_FALSE(stamp_command(none, runtime::wall_time{7}));
}

constexpr std::size_t objects_at = 120;
TEST(MetadataObjectsTest, AGroupsStateIsItsStatedBytes) {
    const auto wire = fixture("snapshot_group_state")
                        .substr(objects_at, group_state_bytes.value());
    const group_state state{
      std::get<vnode_bootstrap>(vnode_command().body).identity,
      runtime::wall_time{1767225600000000005}};
    const model::group_id group{model::group_kind::vnode, 0};
    const auto encoded = encode_group_state(group, state);
    ASSERT_TRUE(encoded);
    EXPECT_EQ(flat(*encoded), wire);
    EXPECT_EQ(decode_group_state(group, buffer(wire)).value(), state);

    const auto refuses = [&](std::size_t at, char value) {
        SCOPED_TRACE(at);
        auto other = wire;
        ASSERT_NE(other[at], value);
        other[at] = value;
        EXPECT_EQ(
          code_of(decode_group_state(group, buffer(other))),
          errc::malformed_data);
    };
    // A broker, a shard count, no ring and no such time.
    refuses(16, 1);
    refuses(52, 1);
    refuses(48, 0);
    refuses(63, '\x80');
    EXPECT_EQ(
      code_of(decode_group_state(group, buffer(wire + '\0'))),
      errc::malformed_data);
    // Another group's.
    for (const model::group_id other :
         {model::group_id{model::group_kind::vnode, 1},
          model::group_id{model::group_kind::shard_catalog, 0}}) {
        EXPECT_EQ(
          code_of(decode_group_state(other, buffer(wire))),
          errc::malformed_data);
        EXPECT_EQ(
          code_of(encode_group_state(other, state)), errc::invalid_argument);
    }
}
TEST(MetadataObjectsTest, ACatalogsStateIsItsStatedBytes) {
    const group_state state{
      std::get<catalog_bootstrap>(catalog_command().body).identity, first_time};
    const model::group_id group{model::group_kind::shard_catalog, 0};
    const auto encoded = encode_group_state(group, state);
    ASSERT_TRUE(encoded);
    EXPECT_EQ(decode_group_state(group, *encoded).value(), state);
    const auto& identity = std::get<catalog_identity>(state.identity);
    std::string stated;
    for (const auto byte : identity.cluster.bytes())
        stated.push_back(static_cast<char>(byte));
    for (const auto byte : identity.broker.bytes())
        stated.push_back(static_cast<char>(byte));
    // No tenant and no ring.
    stated.resize(52);
    const auto number = [&stated](std::uint64_t value, unsigned bytes) {
        for (unsigned i = 0; i != bytes; ++i)
            stated.push_back(static_cast<char>(value >> (8 * i)));
    };
    number(identity.shard_count, 4);
    number(
      static_cast<std::uint64_t>(state.last_proposed_at.unix_nanoseconds()), 8);
    EXPECT_EQ(flat(*encoded), stated);
    auto tenant = flat(*encoded);
    tenant[32] = 1;
    EXPECT_EQ(
      code_of(decode_group_state(group, buffer(tenant))), errc::malformed_data);
}

// Of every bit the decoder either finds the value wrong or gives it back.
TEST(MetadataObjectsTest, EveryFlippedBitIsRefusedOrCarried) {
    const auto flips = [](const std::string& wire, auto written_again) {
        for (std::size_t bit = 0; bit != 8 * wire.size(); ++bit) {
            auto other = wire;
            other[bit / 8] ^= static_cast<char>(1U << (bit % 8));
            const auto again = written_again(buffer(other));
            if (again) EXPECT_EQ(*again, other) << "bit " << bit;
        }
    };
    using written = std::optional<std::string>;
    for (const auto& what : {vnode_command(), catalog_command()}) {
        flips(flat(encode_command(what).value()), [](const auto& encoded) {
            const auto read = decode_command(encoded);
            return read ? written{flat(encode_command(*read).value())}
                        : written{};
        });
        std::visit(
          [&](const auto& body) {
              const auto group = group_of(body);
              flips(
                flat(encode_group_state(group, {body.identity, first_time})
                       .value()),
                [&](const auto& encoded) {
                    const auto read = decode_group_state(group, encoded);
                    return read ? written{flat(
                                    encode_group_state(group, *read).value())}
                                : written{};
                });
          },
          what.body);
    }
}

TEST(MetadataApplyTest, AGroupsFirstCommandMakesItOnce) {
    for (const auto& [group, what] :
         {std::pair{
            model::group_id{model::group_kind::vnode, 0}, vnode_command()},
          std::pair{
            model::group_id{model::group_kind::shard_catalog, 0},
            catalog_command()}}) {
        group_objects objects;
        ASSERT_TRUE(apply(group, objects, what));
        ASSERT_TRUE(objects.self);
        EXPECT_EQ(objects.self->last_proposed_at, first_time);
        std::visit(
          [&](const auto& body) {
              EXPECT_EQ(objects.self->identity, group_identity{body.identity});
          },
          what.body);
        const auto made = objects;
        auto again = what;
        again.proposed_at = runtime::wall_time{
          first_time.unix_nanoseconds() + 1};
        EXPECT_EQ(
          apply(group, objects, again), std::unexpected(errc::malformed_data));
        EXPECT_EQ(objects, made);
    }
}
TEST(MetadataApplyTest, AnotherGroupsCommandIsRefused) {
    for (const model::group_id group :
         {model::group_id{model::group_kind::vnode, 1},
          model::group_id{model::group_kind::shard_catalog, 1}})
        for (const auto& what : {vnode_command(), catalog_command()}) {
            group_objects objects;
            EXPECT_EQ(
              apply(group, objects, what),
              std::unexpected(errc::malformed_data));
            EXPECT_FALSE(objects.self);
        }
    // One that is right but for its number.
    auto what = vnode_command();
    what.body = vnode_bootstrap{
      2,
      {std::get<vnode_bootstrap>(what.body).identity.cluster, 4, std::nullopt}};
    group_objects objects;
    EXPECT_EQ(
      apply({model::group_kind::vnode, 3}, objects, what),
      std::unexpected(errc::malformed_data));
    EXPECT_TRUE(apply({model::group_kind::vnode, 2}, objects, what));
}
} // namespace
} // namespace kwaque::metadata
