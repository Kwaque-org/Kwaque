#include "src/broker/pid_file.h"

#include <sys/file.h>
#include <sys/stat.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstdlib>
#include <fcntl.h>
#include <string>
#include <string_view>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace kwaque::broker {

namespace {

int native_open(const char* path, int flags, mode_t mode) noexcept {
    return ::open(path, flags, mode);
}
ssize_t native_pwrite(
  int descriptor, const void* data, std::size_t size, off_t at) noexcept {
    return ::pwrite(descriptor, data, size, at);
}

} // namespace

pid_file_locked::pid_file_locked(const std::filesystem::path& path)
  : std::runtime_error("PID file is already locked: " + path.string()) {}

pid_file_attempt::pid_file_attempt(const std::filesystem::path& path) noexcept
  : pid_file_attempt(path, {native_open, native_pwrite}) {}

pid_file_attempt::pid_file_attempt(
  const std::filesystem::path& path, pid_file_operations operations) noexcept
  : operations_(operations) {
    const auto& name = path.native();
    if (name.size() >= path_.size()) {
        errno = ENAMETOOLONG;
        fail("open");
        return;
    }
    std::copy(name.begin(), name.end(), path_.begin());
}

pid_file_attempt::~pid_file_attempt() {
    if (descriptor_ >= 0) {
        ::close(descriptor_);
    }
}

void pid_file_attempt::fail(std::string_view call) noexcept {
    failed_ = failure::system;
    call_ = call;
    error_ = errno;
}

void pid_file_attempt::run() noexcept {
    if (failed_ != failure::none) {
        return;
    }
    // O_EXCL tells whether this call made the file; one already there is
    // opened as it is. One removed between the two opens, as by a process
    // that is ending, is made at the next turn.
    constexpr int flags = O_RDWR | O_CLOEXEC | O_NOFOLLOW;
    for (int turn = 0; turn != 2 && descriptor_ < 0; ++turn) {
        descriptor_ = operations_.open(
          path_.data(), flags | O_CREAT | O_EXCL, 0644);
        made_ = descriptor_ >= 0;
        if (descriptor_ < 0 && errno == EEXIST) {
            descriptor_ = operations_.open(path_.data(), flags, 0);
        }
        if (descriptor_ < 0 && errno != ENOENT) {
            break;
        }
    }
    if (descriptor_ < 0) {
        fail("open");
        return;
    }
    if (::flock(descriptor_, LOCK_EX | LOCK_NB) < 0) {
        if (errno == EWOULDBLOCK || errno == EAGAIN) {
            failed_ = failure::locked;
        } else {
            fail("lock");
        }
        return;
    }
    struct stat status{};
    if (::fstat(descriptor_, &status) < 0) {
        fail("inspect");
        return;
    }
    if (!S_ISREG(status.st_mode)) {
        failed_ = failure::not_regular;
        return;
    }
    // Writing would also change every other name of a hard-linked file.
    if (status.st_nlink != 1) {
        failed_ = failure::hard_linked;
        return;
    }
    identity_ = {
      static_cast<std::uint64_t>(status.st_dev),
      static_cast<std::uint64_t>(status.st_ino)};

    // Over what it holds and only then cut to it, so a file that has a block
    // needs no other.
    std::array<char, 16> text{};
    const auto [end, error] = std::to_chars(
      text.data(), text.data() + text.size() - 1, ::getpid());
    *end = '\n';
    const auto length = static_cast<std::size_t>(end + 1 - text.data());
    bool room = true;
    for (std::size_t offset = 0; room && offset < length;) {
        const ssize_t written = operations_.pwrite(
          descriptor_,
          text.data() + offset,
          length - offset,
          static_cast<off_t>(offset));
        if (written < 0 && errno == EINTR) {
            continue;
        }
        if (written == 0) {
            errno = EIO;
        }
        if (written <= 0) {
            if (errno != ENOSPC && errno != EDQUOT) {
                fail("write");
                return;
            }
            room = false;
            continue;
        }
        offset += static_cast<std::size_t>(written);
    }
    if (room && ::ftruncate(descriptor_, static_cast<off_t>(length)) < 0) {
        fail("truncate");
        return;
    }

    struct stat path_status{};
    if (::lstat(path_.data(), &path_status) < 0) {
        fail("inspect");
        return;
    }
    if (
      status.st_dev != path_status.st_dev
      || status.st_ino != path_status.st_ino) {
        failed_ = failure::replaced;
    }
}

pid_file::pid_file(std::filesystem::path path)
  : path_(std::move(path)) {
    pid_file_attempt attempt{path_};
    attempt.run();
    switch (attempt.failed()) {
    case pid_file_attempt::failure::none:
        break;
    case pid_file_attempt::failure::system:
        throw std::system_error(
          attempt.error(),
          std::generic_category(),
          std::string{attempt.call()} + " PID file " + path_.string());
    case pid_file_attempt::failure::locked:
        throw pid_file_locked(path_);
    case pid_file_attempt::failure::not_regular:
        throw pid_file_refused(
          "PID file is not a regular file: " + path_.string());
    case pid_file_attempt::failure::hard_linked:
        throw pid_file_refused(
          "PID file has other hard links: " + path_.string());
    case pid_file_attempt::failure::replaced:
        throw pid_file_refused(
          "PID file path changed during acquisition: " + path_.string());
    }
    descriptor_ = std::exchange(attempt.descriptor_, -1);
    identity_ = attempt.identity_;
    kept_ = !attempt.made_;
}

pid_file::pid_file(std::filesystem::path path, pid_file_attempt& taken)
  : path_(std::move(path))
  , descriptor_(std::exchange(taken.descriptor_, -1))
  , identity_(taken.identity_)
  , kept_(!taken.made_) {}

pid_file::~pid_file() {
    if (!kept_) {
        remove_if_owned();
    }
    if (descriptor_ >= 0) {
        ::close(descriptor_);
    }
}

const std::filesystem::path& pid_file::path() const noexcept { return path_; }

void pid_file::remove_if_owned() noexcept {
    if (descriptor_ < 0) {
        return;
    }

    struct stat descriptor_status{};
    struct stat path_status{};
    if (
      ::fstat(descriptor_, &descriptor_status) < 0
      || ::lstat(path_.c_str(), &path_status) < 0) {
        return;
    }
    if (
      descriptor_status.st_dev != identity_.device
      || descriptor_status.st_ino != identity_.inode
      || descriptor_status.st_dev != path_status.st_dev
      || descriptor_status.st_ino != path_status.st_ino) {
        return;
    }

    if (::lseek(descriptor_, 0, SEEK_SET) < 0) {
        return;
    }
    char buffer[32]{};
    const ssize_t bytes = ::read(descriptor_, buffer, sizeof(buffer) - 1);
    if (bytes <= 0) {
        return;
    }
    char* end = nullptr;
    errno = 0;
    const long recorded_pid = std::strtol(buffer, &end, 10);
    if (
      errno != 0 || end == buffer || recorded_pid != ::getpid()
      || end >= buffer + bytes || *end != '\n' || end + 1 != buffer + bytes) {
        return;
    }
    static_cast<void>(::unlink(path_.c_str()));
}

} // namespace kwaque::broker
