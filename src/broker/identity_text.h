#pragma once

#include "src/model/identity.h"

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace kwaque::broker {

// An identity's canonical text: 32 lowercase hexadecimal digits in groups of
// 8, 4, 4, 4 and 12 (RFC 9562, section 4).
[[nodiscard]] std::string
identity_text(std::span<const std::uint8_t, model::cluster_id::width> octets);
// The canonical text, either case; nothing for any other text or the Nil
// identity.
[[nodiscard]] std::optional<model::cluster_id>
parse_cluster_id(std::string_view text);

} // namespace kwaque::broker
