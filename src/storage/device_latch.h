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

// One shard's record that a device failed under it. A failure that fails the
// device may have lost every unsynced write on it, and a later flush proves
// nothing, so every owner of this shard with files on the device shares one
// latch: each keeps a device failure of any write-side step here (latched())
// and checks here before every proof it gives (latch_proof()). A read's
// failure sets the device aside through the device table instead. Never
// cleared in this process; this shard's alone.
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

// Keeps a device-failing outcome of a write-side step in `latch`; an owner
// with no latch yet (bootstrap, a start's first steps) keeps nothing.
template<typename T>
[[nodiscard]] runtime::result<T>
latched(const device_latch_ptr& latch, runtime::result<T> outcome) noexcept {
    if (!outcome && latch) latch->observe(outcome.error());
    return outcome;
}

// Whether a proof may be given: the device's first kept failure refuses it.
// Allocates nothing.
[[nodiscard]] inline runtime::result<void>
latch_proof(const device_latch_ptr& latch) noexcept {
    if (latch)
        if (const auto& kept = latch->failure()) return runtime::failure(*kept);
    return {};
}

// One shard's latch per device, made when first asked for. A latch lives
// until the registry and every owner given it are gone.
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

    // The latch of `device` when one was made: none means no owner of this
    // shard has files there. Allocates nothing.
    [[nodiscard]] device_latch_ptr find(device_store_id device) const noexcept {
        assert_current();
        for (std::size_t i = 0; i != count_; ++i)
            if (devices_[i].device == device) return devices_[i].latch;
        return {};
    }

    // Adopts the latch a shard's owner made for itself, when there is room.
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
