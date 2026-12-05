#pragma once

#include <seastar/core/memory.hh>
#include <seastar/util/alloc_failure_injector.hh>

#include <algorithm>
#include <cstdint>
#include <new>
#include <vector>

// Fails the allocations of one window of a test a point at a time. A
// coroutine's frame, a continuation, a shared future's waiter, an item sent to
// another shard and a task's queue place are allocated where a failure ends the
// process: they are neither failed nor counted here.
namespace kwaque::runtime::testing {

inline constexpr bool allocation_failures_available =
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
  true;
#else
  false;
#endif
inline constexpr bool live_objects_counted =
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
  false;
#else
  true;
#endif

// What this shard's allocator holds live. Zero where it does not count.
[[nodiscard]] inline std::uint64_t live_objects() noexcept {
    return seastar::memory::stats().live_objects();
}

// One round's window: its chosen allocation fails and nothing else, as the
// injector fails one and disarms. Nothing fails before open() or after close().
class allocation_window final {
public:
    // A window that fails nothing counts its allocation points.
    static constexpr std::uint64_t never = UINT64_MAX;

    explicit allocation_window(std::uint64_t at) noexcept
      : at_(at) {}
    allocation_window(const allocation_window&) = delete;
    allocation_window& operator=(const allocation_window&) = delete;
    ~allocation_window() { close(); }

    void open() noexcept {
        auto& injector = seastar::memory::local_failure_injector();
        begin_ = injector.alloc_count();
        open_ = true;
        if (at_ != never) injector.fail_after(at_);
    }
    void close() noexcept {
        if (!open_) return;
        auto& injector = seastar::memory::local_failure_injector();
        injector.cancel();
        open_ = false;
        points_ += injector.alloc_count() - begin_;
    }
    [[nodiscard]] std::uint64_t at() const noexcept { return at_; }
    [[nodiscard]] std::uint64_t failures() const noexcept { return failures_; }
    [[nodiscard]] std::uint64_t points() const noexcept { return points_; }

    // The injector's action while a round runs.
    void fail() {
        ++failures_;
        throw std::bad_alloc();
    }

private:
    std::uint64_t at_;
    std::uint64_t begin_{0}, points_{0}, failures_{0};
    bool open_{false};
};

struct allocation_sweep final {
    // Allocation points of the window in the round that failed none.
    std::uint64_t points{0};
    std::uint64_t rounds{0};
    std::uint64_t failed{0};
    // Rounds that left more objects live than they found, twice running.
    std::uint64_t leaks{0};
};

// Runs round(window) once with nothing failing, counting the window's
// allocation points, then once for each point with that point failing (about
// `sample` of them when not zero). A round that leaves more objects live than
// it found is run again: a leak grows again. Called on a Seastar thread.
template<typename Round>
allocation_sweep sweep_allocation_failures(std::uint64_t sample, Round round) {
    auto& injector = seastar::memory::local_failure_injector();
    allocation_sweep swept;
    // What a round left live beyond what it found.
    const auto run = [&](std::uint64_t at) {
        const auto before = live_objects();
        allocation_window window{at};
        injector.run_with_callback(
          [&window] { window.fail(); }, [&] { round(window); });
        window.close();
        ++swept.rounds;
        swept.failed += window.failures() != 0 ? 1 : 0;
        if (at == allocation_window::never) swept.points = window.points();
        const auto after = live_objects();
        return after > before ? after - before : 0;
    };
    // The first round also makes what the process makes once.
    static_cast<void>(run(allocation_window::never));
    static_cast<void>(run(allocation_window::never));
    std::vector<std::uint64_t> chosen;
    const auto count = sample == 0 ? swept.points
                                   : std::min(sample, swept.points);
    chosen.reserve(count);
    for (std::uint64_t i = 0; i != count; ++i)
        chosen.push_back(i * swept.points / count);
    for (const auto at : chosen)
        if (run(at) != 0 && run(at) != 0) ++swept.leaks;
    return swept;
}

} // namespace kwaque::runtime::testing
