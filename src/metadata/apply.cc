#include "src/metadata/apply.h"

#include "src/base/error.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"

#include <expected>
#include <variant>

namespace kwaque::metadata {
namespace {
// A bootstrap is its group's first command, and of this group.
std::expected<void, errc> begin(
  const model::group_id& group,
  group_objects& objects,
  const model::group_id& named,
  const group_identity& identity,
  const command& what) noexcept {
    if (objects.self || named != group || !is_valid(group, identity))
        return std::unexpected(errc::malformed_data);
    objects.self = group_state{identity, what.proposed_at};
    return {};
}
} // namespace

std::expected<void, errc> apply(
  const model::group_id& group,
  group_objects& objects,
  const command& what) noexcept {
    return std::visit(
      [&](const auto& body) {
          return begin(group, objects, group_of(body), body.identity, what);
      },
      what.body);
}

} // namespace kwaque::metadata
