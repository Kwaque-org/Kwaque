#pragma once

#include "src/base/units.h"
#include "src/codec/error.h"
#include "src/codec/wire.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/served_time.h"

#include <span>

namespace kwaque::metadata {

// An identity that a client appends under, of which only the newest epoch may.
// It is never made again once it is gone.
struct producer final {
    model::producer_id id;
    model::tenant_id tenant;
    model::producer_epoch epoch;
    // The one that whoever raised the epoch had: if it comes with that again,
    // it never got its answer. Not valid if it named none.
    model::producer_epoch last_epoch;
    // When the state last heard that it is in use.
    model::served_time active_at;

    [[nodiscard]] const model::producer_id& key() const noexcept { return id; }
    bool operator==(const producer&) const = default;
};
[[nodiscard]] bool is_valid(const producer&) noexcept;

// Its encoding in a snapshot.
inline constexpr byte_count producer_bytes{56};
[[nodiscard]] constexpr byte_count encoded_bytes(const producer&) noexcept {
    return producer_bytes;
}
[[nodiscard]] constexpr byte_count allocated_bytes(const producer&) noexcept {
    return {};
}
void write(codec::wire_writer&, const producer&) noexcept;
[[nodiscard]] codec::result<producer>
  read_producer(std::span<const char, producer_bytes.value()>) noexcept;

} // namespace kwaque::metadata
