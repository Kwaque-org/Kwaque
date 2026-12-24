#pragma once

#include <sys/socket.h>
#include <sys/un.h>

#include <array>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unistd.h>

namespace kwaque::broker::testing {

// A bound datagram socket standing in for the service manager, at what
// NOTIFY_SOCKET would name: a path, or an abstract name after '@'.
class notify_socket final {
public:
    explicit notify_socket(const std::string& name) {
        address_.sun_family = AF_UNIX;
        if (name.empty() || name.size() >= sizeof(address_.sun_path))
            throw std::invalid_argument("a service manager's socket name");
        std::memcpy(address_.sun_path, name.data(), name.size());
        if (name.front() == '@') address_.sun_path[0] = '\0';
        length_ = static_cast<socklen_t>(
          offsetof(sockaddr_un, sun_path) + name.size());
        descriptor_ = ::socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
        if (descriptor_ < 0 || ::bind(descriptor_, address(), length_) != 0) {
            const auto error = errno;
            if (descriptor_ >= 0) ::close(descriptor_);
            throw std::system_error(error, std::system_category(), name);
        }
    }
    ~notify_socket() { ::close(descriptor_); }
    notify_socket(const notify_socket&) = delete;
    notify_socket& operator=(const notify_socket&) = delete;

    // The next state sent and not yet read, when there is one.
    [[nodiscard]] std::optional<std::string> receive() const {
        std::array<char, 512> buffer{};
        const auto size = ::recv(
          descriptor_, buffer.data(), buffer.size(), MSG_DONTWAIT);
        if (size < 0) return std::nullopt;
        return std::string{buffer.data(), static_cast<std::size_t>(size)};
    }

    // Where a sender of the test's own sends.
    [[nodiscard]] const sockaddr* address() const noexcept {
        return reinterpret_cast<const sockaddr*>(&address_);
    }
    [[nodiscard]] socklen_t address_length() const noexcept { return length_; }

private:
    sockaddr_un address_{};
    socklen_t length_{0};
    int descriptor_{-1};
};

} // namespace kwaque::broker::testing
