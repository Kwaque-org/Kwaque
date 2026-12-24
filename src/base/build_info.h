#pragma once

#include <cstddef>
#include <string>
#include <string_view>

namespace kwaque::build_info {

// The most bytes each value the build information metric carries as a label
// may hold, which the admin's snapshot prices; a build whose value is longer
// does not compile. A stamped revision is 40 hexadecimal digits.
inline constexpr std::size_t maximum_version_bytes = 64;
inline constexpr std::size_t maximum_git_revision_bytes = 40;
inline constexpr std::size_t maximum_build_mode_bytes = 16;
// `true` or `false`.
inline constexpr std::size_t maximum_git_dirty_bytes = 5;
// The four together.
inline constexpr std::size_t maximum_label_bytes = maximum_version_bytes
                                                   + maximum_git_revision_bytes
                                                   + maximum_build_mode_bytes
                                                   + maximum_git_dirty_bytes;

[[nodiscard]] std::string_view version() noexcept;
// Whether workspace status replaced the defaults. Unstamped builds report the
// revision "unknown", a clean tree and timestamp 0.
[[nodiscard]] bool stamped() noexcept;
[[nodiscard]] std::string_view git_revision() noexcept;
[[nodiscard]] bool git_dirty() noexcept;
[[nodiscard]] std::string_view build_timestamp() noexcept;
[[nodiscard]] std::string_view build_mode() noexcept;
[[nodiscard]] std::string_view compiler() noexcept;
[[nodiscard]] std::string_view protobuf_version() noexcept;
[[nodiscard]] std::string_view seastar_version() noexcept;

[[nodiscard]] std::string version_line();

} // namespace kwaque::build_info
