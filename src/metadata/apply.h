#pragma once

#include "src/base/error.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"

#include <expected>
#include <optional>

namespace kwaque::metadata {

// What a group holds. Nothing before its first command.
struct group_objects final {
    std::optional<group_state> self;
    bool operator==(const group_objects&) const = default;
};

// Does what `what` says to the state of its group, on every replica alike and
// at a replay as when it was committed. It changes nothing if it is refused: no
// proposer makes such a command, so the log that holds it is not sound.
[[nodiscard]] std::expected<void, errc>
apply(const model::group_id&, group_objects&, const command& what) noexcept;

} // namespace kwaque::metadata
