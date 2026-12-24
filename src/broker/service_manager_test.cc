#include "src/broker/notify_socket_test_support.h"
#include "src/broker/service_manager.h"

#include <gtest/gtest.h>
#include <sys/un.h>

#include <cstdlib>
#include <string>
#include <string_view>
#include <unistd.h>

namespace {

using kwaque::broker::testing::notify_socket;

class ScopedNotifySocket final {
public:
    explicit ScopedNotifySocket(const char* value) {
        if (value == nullptr) {
            ::unsetenv("NOTIFY_SOCKET");
        } else {
            ::setenv("NOTIFY_SOCKET", value, 1);
        }
    }
    ScopedNotifySocket(const ScopedNotifySocket&) = delete;
    ScopedNotifySocket& operator=(const ScopedNotifySocket&) = delete;
    ~ScopedNotifySocket() { ::unsetenv("NOTIFY_SOCKET"); }
};

std::string unique_name(const char* prefix) {
    return std::string(prefix) + std::to_string(::getpid());
}

bool notify(std::string_view state) {
    return kwaque::broker::notify_service_manager(
      state, kwaque::broker::notify_wait::until_sent);
}

TEST(ServiceManagerTest, WithoutANotifySocketNothingIsSent) {
    const ScopedNotifySocket unset{nullptr};
    EXPECT_TRUE(notify("READY=1"));
    const ScopedNotifySocket empty{""};
    EXPECT_TRUE(notify("READY=1"));
}

TEST(ServiceManagerTest, SendsEachStateToAnAbstractSocket) {
    const auto name = unique_name("@kwaque-notify-test-");
    const notify_socket receiver{name};
    const ScopedNotifySocket socket{name.c_str()};

    EXPECT_TRUE(notify("READY=1"));
    EXPECT_EQ(receiver.receive(), "READY=1");
    EXPECT_TRUE(notify("STOPPING=1"));
    EXPECT_EQ(receiver.receive(), "STOPPING=1");
}

TEST(ServiceManagerTest, SendsToAPathSocket) {
    const auto name = unique_name("/tmp/kwaque-notify-test-");
    ::unlink(name.c_str());
    {
        const notify_socket receiver{name};
        const ScopedNotifySocket socket{name.c_str()};
        EXPECT_TRUE(notify("READY=1"));
        EXPECT_EQ(receiver.receive(), "READY=1");
    }
    ::unlink(name.c_str());
}

TEST(ServiceManagerTest, InvalidOrUnreachableSocketsReportFailure) {
    {
        const ScopedNotifySocket relative{"relative/socket"};
        EXPECT_FALSE(notify("READY=1"));
    }
    {
        const std::string oversized(sizeof(sockaddr_un{}.sun_path) + 1, '/');
        const ScopedNotifySocket socket{oversized.c_str()};
        EXPECT_FALSE(notify("READY=1"));
    }
    {
        const auto missing = unique_name("@kwaque-notify-missing-");
        const ScopedNotifySocket socket{missing.c_str()};
        EXPECT_FALSE(notify("READY=1"));
    }
}

} // namespace
