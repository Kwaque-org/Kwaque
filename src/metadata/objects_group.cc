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

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>

namespace kwaque::metadata {
namespace {
// The one field a group's state is told by.
constexpr std::uint16_t group_state_field = 72;
constexpr codec::field_context context{
  static_cast<std::uint16_t>(codec::format_family::metadata_snapshot)};
constexpr codec::error at(errc reason) noexcept {
    return codec::error{reason, context.family, group_state_field};
}
} // namespace

bool is_valid(
  const model::group_id& group, const group_identity& identity) noexcept {
    return std::visit(
      [&]<typename T>(const T& of) {
          if constexpr (std::is_same_v<T, vnode_identity>)
              return group.kind == model::group_kind::vnode
                     && !of.cluster.is_nil()
                     && of.ring_size <= model::ring_size_max
                     && std::has_single_bit(of.ring_size)
                     && group.number < of.ring_size
                     && of.default_tenant.has_value() == (group.number == 0);
          else
              return group.kind == model::group_kind::shard_catalog
                     && !of.cluster.is_nil() && !of.broker.is_nil()
                     && group.number < of.shard_count;
      },
      identity);
}

codec::result<bytes::fragmented_buffer>
encode_group_state(const model::group_id& group, const group_state& state) {
    if (
      !is_valid(group, state.identity)
      || state.last_proposed_at.unix_nanoseconds() < 1)
        return codec::failure(at(errc::invalid_argument));
    std::array<char, group_state_bytes.value()> raw;
    codec::wire_writer out{raw};
    std::visit(
      [&]<typename T>(const T& of) {
          out.id(of.cluster);
          if constexpr (std::is_same_v<T, vnode_identity>)
              out.id(model::broker_id{})
                .id(of.default_tenant.value_or(model::tenant_id{}))
                .number(of.ring_size)
                .number(std::uint32_t{0});
          else
              out.id(of.broker)
                .id(model::tenant_id{})
                .number(std::uint32_t{0})
                .number(of.shard_count);
      },
      state.identity);
    out.number(state.last_proposed_at.unix_nanoseconds());
    auto encoded = bytes::fragmented_buffer::copy_of(
      std::span<const char>{raw});
    if (!encoded)
        return codec::failure(
          at(to_errc(encoded.error()).value_or(errc::resource_exhausted)));
    return std::move(*encoded);
}

codec::result<group_state> decode_group_state(
  const model::group_id& group,
  const bytes::fragmented_buffer& encoded) noexcept {
    std::array<char, group_state_bytes.value()> raw{};
    if (encoded.size() != group_state_bytes || !encoded.copy_to(raw))
        return codec::failure(at(errc::malformed_data));
    codec::wire_reader in{raw, context, group_state_field};
    const auto cluster = in.id<model::cluster_id>();
    const auto broker = in.maybe<model::broker_id>();
    const auto tenant = in.maybe<model::tenant_id>();
    const auto ring_size = in.number<std::uint32_t>();
    const auto shard_count = in.number<std::uint32_t>();
    const runtime::wall_time proposed{in.number<std::int64_t>()};
    in.require(proposed.unix_nanoseconds() >= 1, sizeof(std::int64_t));
    const bool vnode = group.kind == model::group_kind::vnode;
    in.require(
      vnode ? !broker && shard_count == 0 : !tenant && ring_size == 0,
      group_state_bytes.value());
    const auto identity
      = vnode ? group_identity{vnode_identity{cluster, ring_size, tenant}}
              : group_identity{catalog_identity{
                  cluster, broker.value_or(model::broker_id{}), shard_count}};
    in.require(is_valid(group, identity), group_state_bytes.value());
    if (const auto sound = in.outcome(); !sound)
        return codec::failure(sound.error());
    return group_state{identity, proposed};
}

} // namespace kwaque::metadata
