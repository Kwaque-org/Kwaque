#pragma once

#include <string_view>

namespace kwaque::broker {

// Sends `state` to NOTIFY_SOCKET as sd_notify(3) does; '@' names an abstract
// socket. True when sent or not requested, false when sending failed.
[[nodiscard]] bool notify_service_manager(std::string_view state) noexcept;

} // namespace kwaque::broker
