#pragma once

#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/served_time.h"

namespace kwaque::model {

// What the metadata keeps of a producer, by its identity.
struct producer_record final {
    tenant_id tenant;
    producer_epoch epoch;
    // The one before, by which a producer whose answer was lost asks again;
    // none is not valid.
    producer_epoch last_epoch;
    // When a command last found it in use.
    served_time active_at;

    bool operator==(const producer_record&) const noexcept = default;
};

[[nodiscard]] inline bool is_valid(const producer_record& record) noexcept {
    return !record.tenant.is_nil() && record.epoch.is_valid()
           && record.last_epoch < record.epoch && record.active_at.is_valid();
}

} // namespace kwaque::model
