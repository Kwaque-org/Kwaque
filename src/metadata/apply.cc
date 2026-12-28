#include "src/metadata/apply.h"

#include "src/base/error.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"

#include <expected>
#include <type_traits>
#include <variant>

namespace kwaque::metadata {
namespace {
// A bootstrap is its group's first command, and of this group.
std::expected<void, errc> begin(
  const group_key& group,
  group_objects& objects,
  const group_key& named,
  const group_identity& identity,
  const command& what) noexcept {
    if (objects.self || named != group || !is_valid(group, identity))
        return std::unexpected(errc::malformed_data);
    objects.self = group_state{identity, what.proposed_at};
    return {};
}
} // namespace

std::expected<void, errc> apply(
  const group_key& group,
  group_objects& objects,
  const command& what) noexcept {
    return std::visit(
      [&]<typename T>(const T& body) {
          if constexpr (std::is_same_v<T, vnode_bootstrap>)
              return begin(
                group,
                objects,
                {group_kind::vnode, body.vnode},
                body.identity,
                what);
          else
              return begin(
                group,
                objects,
                {group_kind::catalog, body.shard},
                body.identity,
                what);
      },
      what.body);
}

} // namespace kwaque::metadata
