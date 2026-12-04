#pragma once

#include "src/base/error.h"
#include "src/runtime/error.h"
#include "src/runtime/shard_affinity.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_types.h"

#include <seastar/core/shared_ptr.hh>

#include <array>
#include <cstddef>
#include <new>
#include <optional>
#include <utility>

namespace kwaque::storage {

// One shard's word that a device failed under it. A failure that fails the
// device (fails_device()) may have lost every write the device had not made
// durable, of every file on it; a stack that reports a failed write-back
// only once proves nothing by a later flush that succeeds, and a device that
// failed an I/O is trusted for no later proof. So every owner of this shard
// whose files are on the device shares one latch: the WAL writer, the
// segment writers and the file publishers, the spare pools, the control
// record's and the checkpoint's owners, the decision log and the segment
// table's removals. Each keeps here, through latched(), such a failure of
// every write-side operation it makes there (a write, a synchronized write,
// a flush, an exclusive creation, an allocation, a truncation, a rename, an
// unlink, a directory's making and its sync) in the step that met it, and
// checks here, through latch_proof() or take_device_failure(), before every
// proof it gives from the device: a receipt, a seal, a publication, the
// control record's update, a decision's record, a checkpoint's bundle and a
// removal's answer. A proof whose check came before the failure was kept may
// still have been given. A read's failure is not kept here: it sets the
// device aside through the device table. Nothing clears the latch in this
// process, and it is this shard's alone: another shard on the device learns
// of the failure from its own owners or from whoever composes the process.
class device_latch final {
public:
    device_latch() noexcept = default;
    device_latch(const device_latch&) = delete;
    device_latch& operator=(const device_latch&) = delete;

    // Keeps `why` when it fails its device and nothing was kept before.
    void observe(const runtime::operation_error& why) noexcept {
        if (!failure_ && fails_device(why)) failure_.emplace(why);
    }
    // The device's first failure, once one was met.
    [[nodiscard]] const std::optional<runtime::operation_error>&
    failure() const noexcept {
        return failure_;
    }

private:
    std::optional<runtime::operation_error> failure_;
};
using device_latch_ptr = seastar::lw_shared_ptr<device_latch>;

// The outcome of a write-side step on the device whose latch is `latch`: a
// failure that fails the device is kept there, in the step that met it (see
// device_latch). An owner with no latch keeps nothing: the store's bootstrap
// and a start's own steps before its append owner exists, for which no
// latch is made yet.
template<typename T>
[[nodiscard]] runtime::result<T>
latched(const device_latch_ptr& latch, runtime::result<T> outcome) noexcept {
    if (!outcome && latch) latch->observe(outcome.error());
    return outcome;
}

// Whether a proof may be given from a device whose latch is `latch`, none
// for an owner that shares no latch: the device's first failure, once one
// was kept, which the proof then answers with. Nothing here allocates.
[[nodiscard]] inline runtime::result<void>
latch_proof(const device_latch_ptr& latch) noexcept {
    if (latch)
        if (const auto& kept = latch->failure()) return runtime::failure(*kept);
    return {};
}

// One shard's latches, one for each device its owners write on: the WAL
// writer's, which this registry adopts, and each other made the first time
// one is asked for (the segment table asks for every data device's when it
// is made). The registry holds each latch it made or adopted for as long as
// it lives, which is the append owner's life, and every owner given one
// holds it too: a latch lives until the registry and the last of those
// owners are gone.
class device_latches final : public runtime::shard_affine {
public:
    // The latch of `device`. A native allocation that fails, or a device
    // past the most a store has, is refused (resource_exhausted).
    [[nodiscard]] runtime::result<device_latch_ptr> of(device_store_id device) {
        assert_current();
        for (std::size_t i = 0; i != count_; ++i)
            if (devices_[i].device == device) return devices_[i].latch;
        if (count_ == devices_.size())
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        try {
            devices_[count_] = {
              device, seastar::make_lw_shared<device_latch>()};
        } catch (const std::bad_alloc&) {
            return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        }
        return devices_[count_++].latch;
    }

    // Takes `latch` as the latch of `device`, which has none here yet, when
    // there is room: the first one a shard's owner makes for itself.
    void adopt(device_store_id device, device_latch_ptr latch) noexcept {
        assert_current();
        for (std::size_t i = 0; i != count_; ++i)
            if (devices_[i].device == device) return;
        if (count_ == devices_.size()) return;
        devices_[count_++] = {device, std::move(latch)};
    }

private:
    struct kept final {
        device_store_id device;
        device_latch_ptr latch;
    };
    std::array<kept, maximum_local_devices> devices_{};
    std::size_t count_{0};
};

} // namespace kwaque::storage
