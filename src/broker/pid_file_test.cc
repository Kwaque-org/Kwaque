#include "src/broker/pid_file.h"

#include <gtest/gtest.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/wait.h>

#include <cerrno>
#include <chrono>
#include <climits>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <system_error>
#include <tuple>
#include <unistd.h>
#include <vector>

namespace {

class temporary_directory final {
public:
    temporary_directory() {
        path_ = std::filesystem::temp_directory_path() /
            ("kwaque-pid-test-" + std::to_string(::getpid()) + "-" +
             std::to_string(std::chrono::steady_clock::now()
                                .time_since_epoch()
                                .count()));
        std::filesystem::create_directories(path_);
    }

    ~temporary_directory() {
        std::error_code ignored;
        std::filesystem::remove_all(path_, ignored);
    }

    [[nodiscard]] const std::filesystem::path& path() const noexcept {
        return path_;
    }

private:
    std::filesystem::path path_;
};

TEST(PidFileTest, RejectsASecondOwnerAndRemovesOwnedFile) {
    temporary_directory directory;
    const auto path = directory.path() / "kwaque.pid";

    {
        kwaque::broker::pid_file owner(path);
        EXPECT_THROW(
          static_cast<void>(kwaque::broker::pid_file(path)),
          kwaque::broker::pid_file_locked);
        EXPECT_TRUE(std::filesystem::exists(path));
    }
    EXPECT_FALSE(std::filesystem::exists(path));
}
TEST(PidFileTest, ASecondProcessCannotAcquireTheOwnedInode) {
    temporary_directory directory;
    const auto path = directory.path() / "kwaque.pid";
    kwaque::broker::pid_file owner(path);
    const char* native_path = path.c_str();
    const auto child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        // Only syscall operations after fork; no allocator or test framework.
        const int descriptor = ::open(
          native_path, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
        if (descriptor < 0) ::_exit(2);
        const int locked = ::flock(descriptor, LOCK_EX | LOCK_NB);
        const int reason = errno;
        ::close(descriptor);
        ::_exit(
          locked < 0 && (reason == EWOULDBLOCK || reason == EAGAIN) ? 0 : 3);
    }
    int status = 0;
    pid_t waited;
    do {
        waited = ::waitpid(child, &status, 0);
    } while (waited < 0 && errno == EINTR);
    ASSERT_EQ(waited, child);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
}

TEST(PidFileTest, ReplacesAStalePid) {
    temporary_directory directory;
    const auto path = directory.path() / "kwaque.pid";
    {
        std::ofstream stale(path);
        stale << "999999\n";
    }

    {
        kwaque::broker::pid_file owner(path);
        std::ifstream contents(path);
        std::string pid;
        std::getline(contents, pid);
        EXPECT_EQ(pid, std::to_string(::getpid()));
        EXPECT_EQ(std::filesystem::file_size(path), pid.size() + 1);
    }
    // Found, it stays once the lock is let go, unlocked, its text naming the
    // last process that locked it.
    std::ifstream left(path);
    std::string pid;
    std::getline(left, pid);
    EXPECT_EQ(pid, std::to_string(::getpid()));
    EXPECT_NO_THROW(static_cast<void>(kwaque::broker::pid_file(path)));
}

// What each scripted call answers, and the calls in order.
int scripted_open = 0, scripted_write = 0;
int open_as_scripted(const char* path, int flags, mode_t mode) noexcept {
    if (scripted_open != 0) {
        errno = scripted_open;
        return -1;
    }
    return ::open(path, flags, mode);
}
ssize_t write_as_scripted(
  int descriptor, const void* data, std::size_t size, off_t at) noexcept {
    if (scripted_write != 0) {
        errno = scripted_write;
        return -1;
    }
    return ::pwrite(descriptor, data, size, at);
}
std::string contents_of(const std::filesystem::path& path) {
    std::ifstream input(path);
    return {std::istreambuf_iterator<char>{input}, {}};
}

// The lock is the file's and not its text's: a device with no room for the
// text gives it, and keeps what a stopped process left in the file.
TEST(PidFileTest, AFullFileSystemStillGivesTheLock) {
    using kwaque::broker::pid_file;
    using kwaque::broker::pid_file_attempt;
    for (const int full : {ENOSPC, EDQUOT}) {
        temporary_directory directory;
        const auto path = directory.path() / "kwaque.pid";
        std::ofstream{path} << "999999\n";
        scripted_open = 0;
        scripted_write = full;
        pid_file_attempt attempt{path, {open_as_scripted, write_as_scripted}};
        attempt.run();
        ASSERT_EQ(attempt.failed(), pid_file_attempt::failure::none);
        const pid_file owner{path, attempt};
        EXPECT_THROW(
          static_cast<void>(pid_file{path}), kwaque::broker::pid_file_locked);
        EXPECT_EQ(contents_of(path), "999999\n");
    }
}

// Any other failure is told with its call, and holds nothing.
TEST(PidFileTest, AFailedCallIsToldAndHoldsNothing) {
    using kwaque::broker::pid_file;
    using kwaque::broker::pid_file_attempt;
    temporary_directory directory;
    const auto path = directory.path() / "kwaque.pid";
    for (const auto& [opening, writing, call, error] : {
           std::tuple{EROFS, 0, "open", EROFS},
           std::tuple{ENOSPC, 0, "open", ENOSPC},
           std::tuple{0, EIO, "write", EIO},
         }) {
        scripted_open = opening;
        scripted_write = writing;
        {
            pid_file_attempt attempt{
              path, {open_as_scripted, write_as_scripted}};
            attempt.run();
            EXPECT_EQ(attempt.failed(), pid_file_attempt::failure::system);
            EXPECT_EQ(attempt.call(), call);
            EXPECT_EQ(attempt.error(), error);
        }
        const pid_file next{path};
    }
    const std::filesystem::path beyond{std::string(PATH_MAX, 'a')};
    pid_file_attempt attempt{beyond};
    attempt.run();
    EXPECT_EQ(attempt.error(), ENAMETOOLONG);
}

// A device's file stays where it is told to, its lock let go, so that a start
// with no room to make another can take it again.
TEST(PidFileTest, AKeptFileOutlivesItsLock) {
    temporary_directory directory;
    const auto path = directory.path() / "kwaque.pid";
    {
        kwaque::broker::pid_file owner(path);
        owner.keep();
    }
    ASSERT_TRUE(std::filesystem::exists(path));
    const kwaque::broker::pid_file next(path);
    EXPECT_EQ(contents_of(path), std::to_string(::getpid()) + "\n");
}

// The opens an attempt made, in order, and what the next ones answer first.
std::vector<int> opened_flags;
std::vector<int> refused_opens;
int open_in_turn(const char* path, int flags, mode_t mode) noexcept {
    opened_flags.push_back(flags);
    if (opened_flags.size() <= refused_opens.size()) {
        errno = refused_opens[opened_flags.size() - 1];
        return -1;
    }
    return ::open(path, flags, mode);
}

// A lock removes its file only when its attempt made it: one already there is
// opened as it is and stays, unlocked; one removed between the attempt's two
// opens is made, and goes.
TEST(PidFileTest, AnOwnerRemovesOnlyAFileItsLockMade) {
    using kwaque::broker::pid_file;
    using kwaque::broker::pid_file_attempt;
    temporary_directory directory;
    const auto path = directory.path() / "kwaque.pid";
    const kwaque::broker::pid_file_operations scripted{
      open_in_turn, write_as_scripted};
    scripted_write = 0;
    for (const bool there : {false, true}) {
        if (there) std::ofstream{path} << "999999\n";
        opened_flags.clear();
        refused_opens.clear();
        {
            pid_file_attempt attempt{path, scripted};
            attempt.run();
            ASSERT_EQ(attempt.failed(), pid_file_attempt::failure::none);
            ASSERT_EQ(opened_flags.size(), there ? 2U : 1U);
            EXPECT_NE(opened_flags.front() & O_EXCL, 0);
            if (there) EXPECT_EQ(opened_flags.back() & (O_CREAT | O_EXCL), 0);
            const pid_file owner{path, attempt};
        }
        EXPECT_EQ(std::filesystem::exists(path), there);
    }
    EXPECT_NO_THROW(static_cast<void>(pid_file{path}));
    std::filesystem::remove(path);
    opened_flags.clear();
    refused_opens = {EEXIST, ENOENT};
    {
        pid_file_attempt attempt{path, scripted};
        attempt.run();
        ASSERT_EQ(attempt.failed(), pid_file_attempt::failure::none);
        EXPECT_EQ(opened_flags.size(), 3U);
        const pid_file owner{path, attempt};
    }
    EXPECT_FALSE(std::filesystem::exists(path));
}

TEST(PidFileTest, DoesNotRemoveAFileWhoseContentsChanged) {
    temporary_directory directory;
    const auto path = directory.path() / "kwaque.pid";

    {
        kwaque::broker::pid_file owner(path);
        std::ofstream replaced(path, std::ios::trunc);
        replaced << ::getpid() << "unexpected\n";
    }

    EXPECT_TRUE(std::filesystem::exists(path));
}

TEST(PidFileTest, RejectsASymlinkWithoutTouchingItsTarget) {
    temporary_directory directory;
    const auto target = directory.path() / "target";
    const auto path = directory.path() / "kwaque.pid";
    {
        std::ofstream output(target);
        output << "keep\n";
    }
    std::filesystem::create_symlink(target, path);

    try {
        static_cast<void>(kwaque::broker::pid_file(path));
        FAIL() << "a symlinked PID file was accepted";
    } catch (const std::system_error& error) {
        EXPECT_EQ(error.code().value(), ELOOP);
    }
    EXPECT_TRUE(std::filesystem::is_symlink(path));
    std::ifstream input(target);
    std::string contents;
    std::getline(input, contents);
    EXPECT_EQ(contents, "keep");
}

TEST(PidFileTest, RejectsANonRegularFile) {
    temporary_directory directory;
    const auto path = directory.path() / "kwaque.pid";
    ASSERT_EQ(::mkfifo(path.c_str(), 0644), 0);

    EXPECT_THROW(
      static_cast<void>(kwaque::broker::pid_file(path)),
      kwaque::broker::pid_file_refused);
    EXPECT_TRUE(std::filesystem::is_fifo(path));
}

TEST(PidFileTest, RejectsAHardLinkedFileWithoutTruncatingIt) {
    temporary_directory directory;
    const auto other = directory.path() / "other";
    const auto path = directory.path() / "kwaque.pid";
    {
        std::ofstream output(other);
        output << "keep\n";
    }
    std::filesystem::create_hard_link(other, path);

    EXPECT_THROW(
      static_cast<void>(kwaque::broker::pid_file(path)),
      kwaque::broker::pid_file_refused);
    std::ifstream input(other);
    std::string contents;
    std::getline(input, contents);
    EXPECT_EQ(contents, "keep");
}

TEST(PidFileTest, DoesNotRemoveAFileRenamedOverTheOwnedPath) {
    temporary_directory directory;
    const auto path = directory.path() / "kwaque.pid";
    const auto replacement = directory.path() / "replacement";
    {
        kwaque::broker::pid_file owner(path);
        {
            std::ofstream output(replacement);
            output << ::getpid() << '\n';
        }
        // Same contents, different inode: ownership is the inode, not text.
        std::filesystem::rename(replacement, path);
    }
    EXPECT_TRUE(std::filesystem::exists(path));
}

} // namespace
