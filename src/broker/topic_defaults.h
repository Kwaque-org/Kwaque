#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/limits.h"
#include "src/config/bootstrap_config.h"
#include "src/model/topic_policy.h"
#include "src/storage/local_engine_fitting.h"
#include "src/storage/local_metadata.h"
#include "src/storage/segment_writer_state.h"

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kwaque::broker {

// What an empty segment of a topic takes on a shard of this engine's
// configuration, which the topic's policy is held to.
class empty_segment_room final {
public:
    explicit empty_segment_room(const storage::local_engine_config&);

    // The largest assigned batch at the smallest size that is drawn for
    // `segment_bytes` and at the widest alignment of a data device, which
    // leaves the least, so that the answer holds on each; none when such a
    // segment could not be sealed.
    [[nodiscard]] byte_count operator()(byte_count segment_bytes) const;

private:
    storage::segment_admission_limits limits_;
    codec::limits policy_;
    bytes::allocation_charge_fn charge_;
    byte_count finalization_bytes_;
    storage::storage_alignment metadata_alignment_;
};

namespace detail {

// The policy of a topic whose creator names nothing: what the file says of the
// defaults over the standard ones. Throws configuration_error when they make no
// policy, naming a key that a person wrote and the numbers it may be.
[[nodiscard]] model::topic_policy topic_defaults(
  const config::bootstrap_config&, const storage::local_engine_config&);

} // namespace detail

// A field of a policy in the words of its key: its name, and its value in the
// key's unit, `null` for one that is unlimited.
[[nodiscard]] std::pair<std::string_view, std::string>
stated(model::policy_field, const model::topic_policy_values&);
// That policy as the startup policy record renders it, by the keys' names.
[[nodiscard]] std::vector<std::pair<std::string, std::string>>
default_policy_values(const model::topic_policy&);

} // namespace kwaque::broker
