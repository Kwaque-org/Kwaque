#include "src/broker/damage_marker.h"

#include "src/base/fixed_text.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <climits>
#include <ctime>
#include <fcntl.h>
#include <string>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace kwaque::broker {
namespace {

using marker_text = fixed_text<damage_marker_capacity>;

int native_open(const char* path, int flags, mode_t mode) noexcept {
    return ::open(path, flags, mode);
}
ssize_t
native_write(int descriptor, const void* data, std::size_t size) noexcept {
    return ::write(descriptor, data, size);
}
int native_fsync(int descriptor) noexcept { return ::fsync(descriptor); }
int native_close(int descriptor) noexcept { return ::close(descriptor); }

template<std::size_t Capacity>
void append_padded(
  fixed_text<Capacity>& text, std::uint64_t value, std::size_t width) noexcept {
    std::array<char, 20> digits{};
    width = std::min(width, digits.size());
    for (auto index = width; index != 0; --index) {
        digits[index - 1] = static_cast<char>('0' + value % 10U);
        value /= 10U;
    }
    text.append(std::string_view{digits.data(), width});
}

// The wall time as UTC in RFC 3339, from calendar arithmetic alone: gmtime_r
// may take the time-zone lock and load the zone's file.
void append_wall_time(marker_text& text) noexcept {
    timespec now{};
    if (::clock_gettime(CLOCK_REALTIME, &now) != 0 || now.tv_sec < 0) {
        text.append("unknown");
        return;
    }
    using namespace std::chrono;
    const sys_seconds instant{seconds{now.tv_sec}};
    const auto day = floor<days>(instant);
    const year_month_day date{day};
    const hh_mm_ss time{instant - day};
    append_padded(
      text, static_cast<std::uint64_t>(static_cast<int>(date.year())), 4);
    text.append('-');
    append_padded(text, static_cast<unsigned>(date.month()), 2);
    text.append('-');
    append_padded(text, static_cast<unsigned>(date.day()), 2);
    text.append('T');
    append_padded(text, static_cast<std::uint64_t>(time.hours().count()), 2);
    text.append(':');
    append_padded(text, static_cast<std::uint64_t>(time.minutes().count()), 2);
    text.append(':');
    append_padded(text, static_cast<std::uint64_t>(time.seconds().count()), 2);
    text.append('.');
    append_padded(text, static_cast<std::uint64_t>(now.tv_nsec / 1'000'000), 3);
    text.append('Z');
}

std::string readable(std::string_view text) {
    std::string output;
    output.reserve(text.size());
    constexpr std::string_view digits = "0123456789abcdef";
    for (const char raw : text) {
        const auto character = static_cast<unsigned char>(raw);
        if (
          character == '\n' || character == '\t'
          || (character >= 0x20 && character != 0x7f)) {
            output.push_back(raw);
        } else {
            output += "\\x";
            output.push_back(digits[character >> 4U]);
            output.push_back(digits[character & 0xfU]);
        }
    }
    return output;
}

[[noreturn]] void
refuse_unreadable(const std::filesystem::path& path, int error) {
    throw store_damaged(
      "the store-damage marker " + path.native() + " cannot be read ("
      + std::error_code(error, std::system_category()).message()
      + "), so the store cannot be told undamaged; every start refuses until "
        "it is readable or removed");
}

} // namespace

struct prepared_damage_marker::storage final {
    std::array<char, PATH_MAX> marker{};
    std::size_t marker_size{0};
    marker_text text;
};

std::string_view to_string(damage_marker_step step) noexcept {
    switch (step) {
    case damage_marker_step::none:
        return "none";
    case damage_marker_step::create:
        return "create";
    case damage_marker_step::open_existing:
        return "open_existing";
    case damage_marker_step::write:
        return "write";
    case damage_marker_step::sync:
        return "sync";
    case damage_marker_step::sync_directory:
        return "sync_directory";
    }
    return "unknown";
}

void refuse_if_store_damaged(const std::filesystem::path& data_directory) {
    const auto path = data_directory / damage_marker_name;
    int descriptor = -1;
    do {
        descriptor = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOCTTY);
    } while (descriptor < 0 && errno == EINTR);
    if (descriptor < 0) {
        if (errno == ENOENT) {
            return;
        }
        refuse_unreadable(path, errno);
    }
    std::string text(damage_marker_capacity + 1, '\0');
    std::size_t size = 0;
    while (size < text.size()) {
        const auto read = ::read(
          descriptor, text.data() + size, text.size() - size);
        if (read < 0 && errno == EINTR) {
            continue;
        }
        if (read < 0) {
            const auto error = errno;
            ::close(descriptor);
            refuse_unreadable(path, error);
        }
        if (read == 0) {
            break;
        }
        size += static_cast<std::size_t>(read);
    }
    ::close(descriptor);
    const bool truncated = size > damage_marker_capacity;
    text.resize(truncated ? damage_marker_capacity : size);
    throw store_damaged(
      "the store is damaged: " + path.native()
      + " exists, and every start refuses until an operator removes it after "
        "inspecting the store and repairing, restoring or quarantining what it "
        "names. It reads:\n"
      + readable(text) + (truncated ? "\n<truncated>" : ""));
}

prepared_damage_marker::prepared_damage_marker(
  const std::filesystem::path& data_directory)
  : prepared_damage_marker(
      data_directory, {native_open, native_write, native_fsync, native_close}) {
}

prepared_damage_marker::prepared_damage_marker(
  const std::filesystem::path& data_directory,
  damage_marker_operations operations)
  : storage_(std::make_unique<storage>())
  , operations_(operations) {
    const auto marker = (data_directory / damage_marker_name).native();
    if (data_directory.empty() || marker.size() >= storage_->marker.size()) {
        throw std::invalid_argument(
          "the data directory is too long to name its damage marker in");
    }
    std::copy(marker.begin(), marker.end(), storage_->marker.begin());
    storage_->marker_size = marker.size();
    for (auto* opened : {&directory_, &kept_}) {
        *opened = open(
          data_directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (*opened < 0) {
            const auto error = errno;
            if (directory_ >= 0) {
                close_quietly(directory_);
            }
            throw std::system_error(
              error,
              std::system_category(),
              "the data directory cannot be opened for its damage marker");
        }
    }
}

prepared_damage_marker::~prepared_damage_marker() {
    close_quietly(directory_);
    if (kept_ >= 0) {
        close_quietly(kept_);
    }
}

std::string_view prepared_damage_marker::path() const noexcept {
    return {storage_->marker.data(), storage_->marker_size};
}

damage_marker_outcome prepared_damage_marker::write(
  std::string_view kind,
  std::string_view where,
  std::string_view error) noexcept {
    if (claimed_.exchange(true)) {
        return {.claimed_elsewhere = true};
    }
    // The steps and the path first, so a finding too long to fit never cuts
    // them.
    auto& text = storage_->text;
    text.append(
      "The store is damaged. Every start of this broker refuses with exit "
      "status 13\nwhile this file exists.\n\nTo recover:\n1. Inspect the store "
      "where this file says.\n2. Repair or restore what it names; the "
      "troubleshooting guide says when moving it aside helps.\n3. Remove this "
      "file: ");
    text.append(path());
    text.append("\n\nFound at: ");
    append_wall_time(text);
    text.append("\nWhat: ");
    text.append_on_one_line(kind, damage_marker_capacity);
    text.append("\nWhere: ");
    text.append_on_one_line(where, damage_marker_capacity);
    text.append("\nError: ");
    text.append_on_one_line(error, damage_marker_capacity);
    text.append('\n');

    damage_marker_outcome outcome;
    const auto failed = [&outcome](damage_marker_step step) noexcept {
        if (outcome.failed == damage_marker_step::none) {
            outcome.failed = step;
            outcome.error = errno;
        }
    };
    const auto* marker = storage_->marker.data();
    close_quietly(std::exchange(kept_, -1));
    int descriptor = open(
      marker, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOCTTY);
    if (descriptor >= 0) {
        if (!write_all(descriptor, text.view())) {
            failed(damage_marker_step::write);
        }
    } else if (errno == EEXIST) {
        // A marker already there names the first finding: keep it, and make
        // it as durable as this one would have been.
        outcome.kept = true;
        descriptor = open(marker, O_RDONLY | O_CLOEXEC | O_NOCTTY);
        if (descriptor < 0) {
            failed(damage_marker_step::open_existing);
        }
    } else {
        failed(damage_marker_step::create);
        return outcome;
    }
    if (descriptor >= 0) {
        if (!sync(descriptor)) {
            failed(damage_marker_step::sync);
        }
        close_quietly(descriptor);
    }
    outcome.durable = sync(directory_);
    if (!outcome.durable) {
        failed(damage_marker_step::sync_directory);
    }
    return outcome;
}

int prepared_damage_marker::open(const char* path, int flags) noexcept {
    int descriptor = -1;
    do {
        descriptor = operations_.open(path, flags, 0644);
    } while (descriptor < 0 && errno == EINTR);
    return descriptor;
}

bool prepared_damage_marker::sync(int descriptor) noexcept {
    int synced = 0;
    do {
        synced = operations_.fsync(descriptor);
    } while (synced < 0 && errno == EINTR);
    return synced == 0;
}

bool prepared_damage_marker::write_all(
  int descriptor, std::string_view bytes) noexcept {
    while (!bytes.empty()) {
        const auto written = operations_.write(
          descriptor, bytes.data(), bytes.size());
        if (written < 0 && errno == EINTR) {
            continue;
        }
        if (written < 0) {
            return false;
        }
        if (written == 0 || static_cast<std::size_t>(written) > bytes.size()) {
            errno = written == 0 ? ENOSPC : EIO;
            return false;
        }
        bytes.remove_prefix(static_cast<std::size_t>(written));
    }
    return true;
}

void prepared_damage_marker::close_quietly(int descriptor) noexcept {
    // Linux releases the descriptor even when close reports EINTR; retrying
    // could close one another owner reused.
    static_cast<void>(operations_.close(descriptor));
}

} // namespace kwaque::broker
