#pragma once

#include <sys/types.h>

#include <array>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <stdexcept>
#include <string_view>

namespace kwaque::broker {
struct pid_file_identity final {
    std::uint64_t device, inode;
    bool operator==(const pid_file_identity&) const = default;
};

class pid_file_locked final : public std::runtime_error {
public:
    explicit pid_file_locked(const std::filesystem::path& path);
};

// What is at the PID file's path is no regular file of its own. No restart
// changes that.
class pid_file_refused final : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct pid_file_operations final {
    int (*open)(const char* path, int flags, mode_t mode) noexcept;
    ssize_t (*pwrite)(
      int descriptor, const void* data, std::size_t size, off_t at) noexcept;
};

// The calls that take a PID file's lock and write the process's ID in it. They
// allocate nothing and throw nothing, so they may run on any thread. The lock
// is the file's, whatever it holds: a file system without room for the text
// still gives it.
class pid_file_attempt final {
public:
    enum class failure : std::uint8_t {
        none,
        // `call()` failed with `error()`.
        system,
        // Another process holds the lock.
        locked,
        // A link, or no regular file.
        not_regular,
        hard_linked,
        // The path named another file by the time the lock was held.
        replaced,
    };

    explicit pid_file_attempt(const std::filesystem::path& path) noexcept;
    // Only for tests that script the file system's calls.
    pid_file_attempt(
      const std::filesystem::path& path,
      pid_file_operations operations) noexcept;
    // Lets go of a lock no pid_file took over; its file stays.
    ~pid_file_attempt();
    pid_file_attempt(const pid_file_attempt&) = delete;
    pid_file_attempt& operator=(const pid_file_attempt&) = delete;
    pid_file_attempt(pid_file_attempt&&) = delete;
    pid_file_attempt& operator=(pid_file_attempt&&) = delete;

    void run() noexcept;

    [[nodiscard]] failure failed() const noexcept { return failed_; }
    [[nodiscard]] std::string_view call() const noexcept { return call_; }
    [[nodiscard]] int error() const noexcept { return error_; }

private:
    friend class pid_file;

    void fail(std::string_view call) noexcept;

    std::array<char, PATH_MAX> path_{};
    pid_file_operations operations_;
    int descriptor_{-1};
    pid_file_identity identity_{};
    failure failed_{failure::none};
    std::string_view call_;
    int error_{0};
    // Whether run() made the file, rather than opening one already there.
    bool made_{false};
};

// The lock of a PID file, released when this is destroyed. A file the lock's
// attempt did not make is never removed: it stays, unlocked, and its text names
// the last process that locked it. One it made is removed unless kept.
class pid_file final {
public:
    // Takes the lock here, or throws what refused it: pid_file_locked,
    // pid_file_refused, or a std::system_error.
    explicit pid_file(std::filesystem::path path);
    // Takes over the lock a successful attempt at `path` holds.
    pid_file(std::filesystem::path path, pid_file_attempt& taken);
    ~pid_file();

    pid_file(const pid_file&) = delete;
    pid_file& operator=(const pid_file&) = delete;
    pid_file(pid_file&&) = delete;
    pid_file& operator=(pid_file&&) = delete;

    [[nodiscard]] const std::filesystem::path& path() const noexcept;
    // The descriptor that acquired flock remains owned by this object.
    [[nodiscard]] pid_file_identity identity() const noexcept {
        return identity_;
    }
    // Leaves a file this lock made where it is once the lock is released, for
    // the next process to lock: making it again takes room its file system may
    // not have.
    void keep() noexcept { kept_ = true; }

private:
    void remove_if_owned() noexcept;

    std::filesystem::path path_;
    int descriptor_{-1};
    pid_file_identity identity_{};
    bool kept_{false};
};

} // namespace kwaque::broker
