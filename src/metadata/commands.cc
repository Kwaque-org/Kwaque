#include "src/metadata/commands.h"

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/error.h"
#include "src/codec/format_registry.h"
#include "src/codec/integer.h"
#include "src/codec/wire.h"
#include "src/metadata/objects.h"
#include "src/model/identity.h"
#include "src/runtime/time.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>

namespace kwaque::metadata {
namespace {
constexpr std::uint16_t command_version = 1;
constexpr std::size_t proposed_at_offset = 24;
constexpr std::size_t bootstrap_body_bytes = 40;
constexpr std::size_t command_bytes_max = command_header_bytes.value()
                                          + bootstrap_body_bytes;

enum class command_field : std::uint16_t { header = 80, body };
constexpr codec::field_context context{
  static_cast<std::uint16_t>(codec::format_family::metadata_journal)};
constexpr codec::error at(errc reason, command_field field) noexcept {
    return codec::error{
      reason, context.family, static_cast<std::uint16_t>(field)};
}

group_key group_of(const vnode_bootstrap& of) noexcept {
    return {group_kind::vnode, of.vnode};
}
group_key group_of(const catalog_bootstrap& of) noexcept {
    return {group_kind::catalog, of.shard};
}
} // namespace

codec::result<bytes::fragmented_buffer> encode_command(const command& of) {
    if (of.id.is_nil() || of.proposed_at.unix_nanoseconds() < 1)
        return codec::failure(
          at(errc::invalid_argument, command_field::header));
    if (!std::visit(
          [](const auto& body) {
              return is_valid(group_of(body), body.identity);
          },
          of.body))
        return codec::failure(at(errc::invalid_argument, command_field::body));
    std::array<char, command_bytes_max> raw;
    codec::wire_writer out{raw};
    const auto head = [&](command_kind kind) {
        out.number(static_cast<std::uint16_t>(kind))
          .number(command_version)
          .number(static_cast<std::uint16_t>(key_kind::group))
          .zeros(2)
          .id(of.id)
          .number(of.proposed_at.unix_nanoseconds());
    };
    std::visit(
      [&]<typename T>(const T& body) {
          if constexpr (std::is_same_v<T, vnode_bootstrap>) {
              head(command_kind::vnode_bootstrap);
              out.id(body.identity.cluster)
                .number(body.identity.ring_size)
                .number(body.vnode)
                .id(body.identity.default_tenant.value_or(model::tenant_id{}));
          } else {
              head(command_kind::catalog_bootstrap);
              out.id(body.identity.cluster)
                .id(body.identity.broker)
                .number(body.shard)
                .number(body.identity.shard_count);
          }
      },
      of.body);
    auto encoded = bytes::fragmented_buffer::copy_of(
      std::span<const char>{raw}.first(out.size()));
    if (!encoded)
        return codec::failure(at(
          to_errc(encoded.error()).value_or(errc::resource_exhausted),
          command_field::header));
    return std::move(*encoded);
}

codec::result<command>
decode_command(const bytes::fragmented_buffer& encoded) noexcept {
    if (encoded.size() < command_header_bytes)
        return codec::failure(at(errc::malformed_data, command_field::header));
    std::array<char, command_bytes_max> raw{};
    std::size_t copied = 0;
    for (const auto fragment : encoded) {
        const auto bytes = fragment.bytes().substr(0, raw.size() - copied);
        std::copy(bytes.begin(), bytes.end(), raw.begin() + copied);
        copied += bytes.size();
    }
    codec::wire_reader head{
      std::span<const char>{raw}.first(command_header_bytes.value()),
      context,
      static_cast<std::uint16_t>(command_field::header)};
    const auto kind = static_cast<command_kind>(
      head.code(static_cast<std::uint16_t>(command_kind::catalog_bootstrap)));
    head.require(
      head.number<std::uint16_t>() == command_version,
      sizeof(std::uint16_t),
      errc::unsupported_format);
    head.require(
      head.number<std::uint16_t>()
        == static_cast<std::uint16_t>(key_kind::group),
      sizeof(std::uint16_t));
    head.zeros(2);
    command made{.id = head.id<model::command_id>()};
    made.proposed_at = runtime::wall_time{head.number<std::int64_t>()};
    head.require(
      made.proposed_at.unix_nanoseconds() >= 1, sizeof(std::int64_t));
    if (const auto sound = head.outcome(); !sound)
        return codec::failure(sound.error());
    if (encoded.size() != byte_count{command_bytes_max})
        return codec::failure(at(errc::malformed_data, command_field::body));
    codec::wire_reader in{
      std::span<const char>{raw}.subspan(command_header_bytes.value()),
      context,
      static_cast<std::uint16_t>(command_field::body)};
    const auto checked = [&](const auto& body) {
        in.require(
          is_valid(group_of(body), body.identity), bootstrap_body_bytes);
        made.body = body;
    };
    if (kind == command_kind::vnode_bootstrap) {
        vnode_bootstrap body;
        body.identity.cluster = in.id<model::cluster_id>();
        body.identity.ring_size = in.number<std::uint32_t>();
        body.vnode = in.number<std::uint32_t>();
        body.identity.default_tenant = in.maybe<model::tenant_id>();
        checked(body);
    } else {
        catalog_bootstrap body;
        body.identity.cluster = in.id<model::cluster_id>();
        body.identity.broker = in.id<model::broker_id>();
        body.shard = in.number<std::uint32_t>();
        body.identity.shard_count = in.number<std::uint32_t>();
        checked(body);
    }
    if (const auto sound = in.outcome(); !sound)
        return codec::failure(sound.error());
    return made;
}

bool stamp_command(
  bytes::fragmented_buffer& encoded, runtime::wall_time proposed) noexcept {
    std::array<char, sizeof(std::int64_t)> raw;
    codec::wire_writer{raw}.number(proposed.unix_nanoseconds());
    return encoded.overwrite(byte_count{proposed_at_offset}, raw);
}

} // namespace kwaque::metadata
