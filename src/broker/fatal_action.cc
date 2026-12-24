#include "src/broker/fatal_action.h"

#include "src/base/fixed_text.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/broker/exit_code.h"

#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>

#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstring>
#include <ctime>
#include <fcntl.h>
#include <poll.h>
#include <system_error>
#include <unistd.h>

namespace kwaque::broker {
namespace {

// Each field is bounded so a line holds them all: a path escapes to at most
// four bytes a byte, the reason likewise, and an error renders in
// max_rendered_size. A start's place and error are cut to fit.
constexpr std::size_t path_limit = 256;
constexpr std::size_t reason_limit = 64;
using words_text = fixed_text<4_KiB>;
using line_text = fixed_text<8_KiB>;
static_assert(
  4 * (path_limit + reason_limit) + runtime::operation_error::max_rendered_size
    + 512
  <= words_text::capacity);
static_assert(
  words_text::capacity + 4 * path_limit + 512 <= line_text::capacity);

constexpr std::chrono::milliseconds line_budget{1000};

// What the ending stamp holds once a thread ends the process: no time, and
// not free.
constexpr std::uint64_t over = runtime::no_file_operation_in_flight - 1;

// The clock every stamp is taken on.
std::uint64_t now_nanoseconds() noexcept {
    timespec now{};
    ::clock_gettime(CLOCK_MONOTONIC, &now);
    return static_cast<std::uint64_t>(now.tv_sec) * 1'000'000'000U
           + static_cast<std::uint64_t>(now.tv_nsec);
}

std::chrono::nanoseconds since(std::uint64_t start) noexcept {
    return std::chrono::nanoseconds{now_nanoseconds() - start};
}

// The cause and the status it ends the process with.
void append_cause(words_text& text, fatal_cause cause) noexcept {
    const auto with = [&text](std::string_view name, int status) {
        text.append("cause=");
        text.append(name);
        text.append(" status=");
        text.append_number(static_cast<std::uint64_t>(status));
    };
    switch (cause) {
    case fatal_cause::device:
        return with("device", KWAQUE_EXIT_FAILURE);
    case fatal_cause::process:
        return with("process", KWAQUE_EXIT_FAILURE);
    case fatal_cause::defect:
        return text.append("cause=defect status=SIGABRT");
    case fatal_cause::damage:
        return with("damage", KWAQUE_EXIT_STORE_DAMAGED);
    }
}

// Writes `text` to standard error while it takes it within the budget; a
// socket, as the journal's is, takes it without waiting. Every thread that
// calls this blocks SIGPIPE, so a closed reader fails the write instead of
// ending the process by a signal the service manager takes as a clean stop: a
// reactor's, as Seastar blocks it on each, and the stall judge's, which blocks
// every signal.
void write_bounded(std::string_view text) noexcept {
    const auto start = now_nanoseconds();
    while (!text.empty()) {
        const auto left = std::chrono::ceil<std::chrono::milliseconds>(
          line_budget - since(start));
        if (left.count() <= 0) {
            return;
        }
        pollfd descriptor{.fd = STDERR_FILENO, .events = POLLOUT, .revents = 0};
        const auto ready = ::poll(
          &descriptor, 1, static_cast<int>(left.count()));
        if (ready < 0 && errno == EINTR) {
            continue;
        }
        if (
          ready <= 0
          || (descriptor.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
            return;
        }
        auto written = ::send(
          STDERR_FILENO, text.data(), text.size(), MSG_DONTWAIT | MSG_NOSIGNAL);
        if (written < 0 && errno == ENOTSOCK) {
            written = ::write(STDERR_FILENO, text.data(), text.size());
        }
        if (written < 0 && (errno == EINTR || errno == EAGAIN)) {
            continue;
        }
        if (written <= 0) {
            return;
        }
        text.remove_prefix(static_cast<std::size_t>(written));
    }
}

// The same from the judge's thread, which nobody watches. Between the poll
// and the write another thread may fill a pipe or a terminal, so the write
// must not wait.
void write_without_waiting(std::string_view text) noexcept {
    const int flags = ::fcntl(STDERR_FILENO, F_GETFL);
    if (flags >= 0) {
        static_cast<void>(::fcntl(STDERR_FILENO, F_SETFL, flags | O_NONBLOCK));
    }
    write_bounded(text);
    if (flags >= 0) {
        static_cast<void>(::fcntl(STDERR_FILENO, F_SETFL, flags));
    }
}

// Where getdents64(2) puts a record's length and name: after its inode and
// offset (8 bytes each), the length (2 bytes) and the type (1 byte), the name,
// ended by a NUL within the record.
constexpr std::size_t entry_length_at = 16;
constexpr std::size_t entry_name_at = 19;

// The process's descriptors, through a listing opened while there were
// descriptors to spare. One thread uses it at a time, since a listing has one
// position.
class open_descriptors final {
public:
    open_descriptors()
      : listing_(::open("/proc/self/fd", O_RDONLY | O_DIRECTORY | O_CLOEXEC)) {
        if (listing_ < 0) {
            throw std::system_error(
              errno,
              std::system_category(),
              "the process's descriptors cannot be listed");
        }
    }
    ~open_descriptors() { ::close(listing_); }
    open_descriptors(const open_descriptors&) = delete;
    open_descriptors& operator=(const open_descriptors&) = delete;

    // Shuts every socket but the standard streams, which lead to the service
    // manager's journal, not to a peer, and carry the line. Twice: a LISTEN
    // socket may make a new one after the first pass read the descriptors.
    void shut_sockets() noexcept {
        for (int pass = 0; pass != 2; ++pass) {
            static_cast<void>(::lseek(listing_, 0, SEEK_SET));
            shut_listed();
        }
    }

private:
    void shut_listed() noexcept {
        alignas(8) std::array<char, 4_KiB> entries{};
        for (;;) {
            const auto read = ::syscall(
              SYS_getdents64, listing_, entries.data(), entries.size());
            if (read <= 0) {
                return;
            }
            const auto filled = static_cast<std::size_t>(read);
            for (std::size_t offset = 0; offset + entry_name_at < filled;) {
                std::uint16_t length = 0;
                std::memcpy(
                  &length, entries.data() + offset + entry_length_at, 2);
                if (length <= entry_name_at || offset + length > filled) {
                    break;
                }
                const auto* name = entries.data() + offset + entry_name_at;
                const std::string_view digits{
                  name, ::strnlen(name, length - entry_name_at)};
                int descriptor = -1;
                const auto [end, error] = std::from_chars(
                  digits.data(), digits.data() + digits.size(), descriptor);
                if (error == std::errc{} && descriptor > STDERR_FILENO) {
                    // Refused at once for what is no socket.
                    static_cast<void>(::shutdown(descriptor, SHUT_RDWR));
                }
                offset += length;
            }
        }
    }

    int listing_;
};

} // namespace

// What an end says, whole before it takes the stamp and never changed after.
struct fatal_action::report_words final {
    report_words() = default;
    report_words(const report_words&) = delete;
    report_words& operator=(const report_words&) = delete;

    words_text text;
    // Parts of it, for the marker.
    std::string_view where, error;
};

struct fatal_action::storage final {
    // The holder's line, and the judge's: each is one thread's alone.
    line_text line;
    line_text judged;
    open_descriptors descriptors;
    open_descriptors judged_descriptors;
    // A regular file's write waits for its device, with no bound.
    bool errors_to_file{false};
};

// One who found damage, counted until its marker is settled.
class fatal_action::found_damage final {
public:
    explicit found_damage(fatal_action& action) noexcept
      : action_(action) {
        action_.marking_.fetch_add(1);
    }
    ~found_damage() {
        if (action_.marking_.fetch_sub(1) == 1) {
            action_.marking_.notify_all();
        }
    }
    found_damage(const found_damage&) = delete;
    found_damage& operator=(const found_damage&) = delete;

private:
    fatal_action& action_;
};

fatal_action::fatal_action(
  const fatal_action_config& config, fatal_exit_hook hook)
  : storage_(std::make_unique<storage>())
  , ending_(config.ending)
  , marker_(config.data_directory)
  , hook_(hook) {
    struct stat errors{};
    storage_->errors_to_file = ::fstat(STDERR_FILENO, &errors) == 0
                               && S_ISREG(errors.st_mode);
    device_paths_.reserve(config.devices.size());
    for (const auto& device : config.devices) {
        device_paths_.push_back(device.native());
    }
}

fatal_action::~fatal_action() = default;

std::optional<fatal_report::open_file_limits> read_open_file_limits() noexcept {
    struct ::rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) return std::nullopt;
    return fatal_report::open_file_limits{
      .soft = static_cast<std::uint64_t>(limit.rlim_cur),
      .hard = static_cast<std::uint64_t>(limit.rlim_max)};
}

std::optional<std::uint64_t>
fatal_action::try_hold(const report_words& words) noexcept {
    const auto now = now_nanoseconds();
    auto free = runtime::no_file_operation_in_flight;
    if (!ending_.compare_exchange_strong(free, now)) {
        return std::nullopt;
    }
    held_.store(&words);
    return now;
}

std::uint64_t fatal_action::hold(const report_words& words) noexcept {
    for (;;) {
        if (const auto held = try_hold(words)) {
            return *held;
        }
        // The judge watches who holds it. Only a start's marker write gives it
        // back; otherwise the process ends while this waits.
        const auto seen = ending_.load();
        if (seen != runtime::no_file_operation_in_flight) {
            ending_.wait(seen);
        }
    }
}

void fatal_action::await_markers() const noexcept {
    for (auto left = marking_.load(); left != 0; left = marking_.load()) {
        marking_.wait(left);
    }
}

void fatal_action::await_exit() const noexcept {
    for (;;) {
        ending_.wait(over);
    }
}

void fatal_action::leave(int status) noexcept {
    if (hook_ != nullptr) {
        hook_(status);
    }
    ::_exit(status);
}

void fatal_action::finish(int status, std::uint64_t held) noexcept {
    storage_->descriptors.shut_sockets();
    await_markers();
    // Found held by the judge meanwhile, it is the judge's to end.
    if (!ending_.compare_exchange_strong(held, over)) {
        await_exit();
    }
    leave(status);
}

void fatal_action::describe(
  const fatal_report& report, report_words& words) const noexcept {
    auto& text = words.text;
    append_cause(text, report.cause);
    text.append(" reason=");
    text.append_escaped(report.reason, reason_limit);
    text.append(' ');
    const auto where = text.size();
    text.append("shard=");
    text.append_number(report.shard);
    if (report.device && report.cause != fatal_cause::process) {
        text.append(" device=");
        text.append_number(*report.device);
        if (*report.device < device_paths_.size()) {
            text.append(" path=");
            text.append_escaped(device_paths_[*report.device], path_limit);
        }
    }
    if (!report.segment.empty()) {
        text.append(" segment=");
        text.append(report.segment);
    }
    if (report.open_files) {
        text.append(" nofile_soft=");
        text.append_number(report.open_files->soft);
        text.append(" nofile_hard=");
        text.append_number(report.open_files->hard);
    }
    words.where = text.view().substr(where);
    text.append(' ');
    const auto error = text.size();
    if (report.error) {
        text.append(report.error->text().view());
    } else {
        text.append("error=none");
    }
    words.error = text.view().substr(error);
}

void fatal_action::end(const fatal_report& report) noexcept {
    report_words words;
    describe(report, words);
    std::optional<std::uint64_t> held;
    damage_marker_outcome marker;
    if (report.cause == fatal_cause::damage) {
        // Counted before it learns whether another holds the stamp, so that
        // one waits for this marker.
        const found_damage counted{*this};
        held = try_hold(words);
        marker = marker_.write(report.reason, words.where, words.error);
        if (!held && marker.failed != damage_marker_step::none) {
            // The end it came beside says nothing of it, and no start finds it
            // again.
            line_text line;
            line.append("kwaque damage marker not written step=");
            line.append(to_string(marker.failed));
            line.append(" errno=");
            line.append_number(static_cast<std::uint64_t>(marker.error));
            line.append(' ');
            line.append(words.text.view());
            line.append('\n');
            write_bounded(line.view());
        }
    }
    if (!held) {
        held = hold(words);
    }
    auto& line = storage_->line;
    line.append("kwaque storage failure ");
    line.append(words.text.view());
    if (report.cause == fatal_cause::damage) {
        line.append(" marker=");
        line.append_escaped(marker_.path(), path_limit);
        if (marker.kept) {
            line.append(" marker_kept=true");
        }
        if (marker.failed != damage_marker_step::none) {
            // The marker is best effort: the status stands without it.
            line.append(" marker_failed=");
            line.append(to_string(marker.failed));
            line.append(" errno=");
            line.append_number(static_cast<std::uint64_t>(marker.error));
        }
    }
    line.append('\n');
    write_bounded(line.view());
    if (report.cause == fatal_cause::defect) {
        // The line names the failure; the invariant path, whose own line is
        // bounded, keeps a crash report and a core. The report is written and
        // synced in the data directory, the stamp still held.
        await_markers();
        fixed_text<512> context;
        context.append("reason=");
        context.append_escaped(report.reason, reason_limit);
        context.append(" shard=");
        context.append_number(report.shard);
        invariant_failed(
          invariant_id{"KQ-STORAGE-DEFECT"},
          "a storage failure no operation expects",
          context.view());
    }
    finish(
      report.cause == fatal_cause::damage ? KWAQUE_EXIT_STORE_DAMAGED
                                          : KWAQUE_EXIT_FAILURE,
      *held);
}

damage_marker_outcome fatal_action::mark_damage(
  std::string_view what,
  std::string_view where,
  std::string_view error) noexcept {
    report_words words;
    append_cause(words.text, fatal_cause::damage);
    words.text.append(" reason=");
    words.text.append_escaped(what, reason_limit);
    words.text.append(' ');
    words.text.append_on_one_line(where, where.size());
    words.text.append(" error=");
    words.text.append_on_one_line(error, error.size());

    std::optional<std::uint64_t> held;
    damage_marker_outcome written;
    {
        const found_damage counted{*this};
        held = try_hold(words);
        written = marker_.write(what, where, error);
    }
    if (held) {
        // Given back once no marker is under way: another's, begun while this
        // held the stamp, is watched through it.
        await_markers();
        held_.store(nullptr);
        if (!ending_.compare_exchange_strong(
              *held, runtime::no_file_operation_in_flight)) {
            await_exit();
        }
        ending_.notify_all();
    }
    return written;
}

void fatal_action::stalled(
  void* action, const runtime::stalled_operation& operation) noexcept {
    auto& self = *static_cast<fatal_action*>(action);
    auto& prepared = *self.storage_;
    // Whoever ends the process, its exit may wait for this device: the process
    // must look dead to its peers.
    prepared.judged_descriptors.shut_sockets();
    auto seen = operation.ending.value_or(runtime::no_file_operation_in_flight);
    if (!self.ending_.compare_exchange_strong(seen, over)) {
        return;
    }
    auto& line = prepared.judged;
    line.append("kwaque storage failure cause=stall status=");
    line.append_number(KWAQUE_EXIT_FAILURE);
    if (operation.ending) {
        line.append(" reason=the process's end held in a write");
    } else {
        line.append(
          " reason=a write-side file operation in flight too long shard=");
        line.append_number(operation.shard);
        line.append(" device=");
        line.append_number(operation.device);
        if (operation.device < self.device_paths_.size()) {
            line.append(" path=");
            line.append_escaped(
              self.device_paths_[operation.device], path_limit);
        }
    }
    line.append(" age_ms=");
    line.append_number(operation.age_nanoseconds / 1'000'000U);
    if (const auto* held = self.held_.load(); operation.ending && held) {
        // Its own line may not have been written, nor its marker.
        line.append(" ending=[");
        line.append(held->text.view());
        line.append(']');
    }
    line.append('\n');
    if (!prepared.errors_to_file) {
        write_without_waiting(line.view());
    }
    // Damage found since is marked by its finder, if the device takes it soon:
    // nobody watches this thread.
    const auto started = now_nanoseconds();
    while (!operation.ending && self.marking_.load() != 0
           && since(started) < line_budget) {
        constexpr timespec pause{.tv_sec = 0, .tv_nsec = 1'000'000};
        static_cast<void>(::nanosleep(&pause, nullptr));
    }
    self.leave(KWAQUE_EXIT_FAILURE);
}

} // namespace kwaque::broker
