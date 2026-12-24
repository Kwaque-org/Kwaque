#pragma once

#include <string_view>

namespace kwaque::broker {

// Whether a send waits for room in the service manager's queue.
enum class notify_wait : bool {
    // As sd_notify(3) does: for a state the service manager must not miss.
    until_sent,
    // Refused at once when the queue is full: for a report a later one
    // repeats, sent from a reactor that must not block.
    never,
};

// Sends `state` to NOTIFY_SOCKET as sd_notify(3) does; '@' names an abstract
// socket. True when sent or not requested, false when sending failed.
[[nodiscard]] bool
notify_service_manager(std::string_view state, notify_wait wait) noexcept;

} // namespace kwaque::broker
