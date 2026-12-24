#ifndef KWAQUE_SRC_RUNTIME_PRODUCTION_STALL_JUDGE_H_
#define KWAQUE_SRC_RUNTIME_PRODUCTION_STALL_JUDGE_H_

#include "src/runtime/error.h"
#include "src/runtime/stall_watch.h"

#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>

namespace kwaque::runtime::production {

// The one thread that is no shard's, which judges whether a write-side file
// operation is held by its device: a shard cannot judge its own, as it may be
// asleep inside that submission. Each period it reads every stamp
// (stall_reading), which publishes each device's longest watched time for
// every shard's placement, and tells `stalled` what that reading found held
// past the threshold, until it finds nothing; it takes no lock a shard holds.
// `stalled` may not return. Start it before the first file is opened and stop
// it after the last is closed.
class stall_judge final {
public:
    using stalled_fn
      = void (*)(void* context, const stalled_operation&) noexcept;

    stall_judge(
      stall_stamps& stamps,
      stall_judge_config config,
      stalled_fn stalled,
      void* context) noexcept;
    stall_judge(const stall_judge&) = delete;
    stall_judge& operator=(const stall_judge&) = delete;
    ~stall_judge();

    // Refused for a threshold or a period that is not positive, and when
    // already started; resource_exhausted when the credit table (a slot for
    // each shard's devices) or the thread cannot be made. The thread takes no
    // signal: those stay the shards'.
    [[nodiscard]] result<void> start();
    // Joins the thread.
    void stop() noexcept;

private:
    void run() noexcept;

    stall_stamps& stamps_;
    stall_judge_config config_;
    stalled_fn stalled_;
    void* context_;
    std::mutex mutex_;
    std::condition_variable wake_;
    std::unique_ptr<stall_reading> reading_;
    std::thread thread_;
    bool stopping_{false};
};

} // namespace kwaque::runtime::production

#endif // KWAQUE_SRC_RUNTIME_PRODUCTION_STALL_JUDGE_H_
