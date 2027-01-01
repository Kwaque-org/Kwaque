#pragma once

#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/topic_name.h"

#include <bit>
#include <cstdint>

namespace kwaque::model {

// What a key is of. It is hashed before the key, so that one spelling as two
// kinds of key is not one place, and a command says it of the key it is routed
// by. Where every object lives follows from the values: they never change.
enum class hash_domain : std::uint8_t {
    name = 1,
    topic = 2,
    range = 3,
    producer = 4,
    // These name their group, and nothing hashes them.
    catalog = 5,
    group = 6
};

// XXH3-64 of the domain's octet and the key: a name's is its tenant's octets
// and its bytes, every other's its octets.
[[nodiscard]] std::uint64_t key_hash(const name_key&) noexcept;
[[nodiscard]] std::uint64_t key_hash(const topic_id&) noexcept;
[[nodiscard]] std::uint64_t key_hash(const range_id&) noexcept;
[[nodiscard]] std::uint64_t key_hash(const producer_id&) noexcept;

// The vnode of a key in a ring of a power of two of them: the top bits of its
// hash, so that a ring of twice the size splits each vnode in two.
[[nodiscard]] constexpr std::uint32_t
vnode_of(std::uint32_t ring_size, std::uint64_t hash) noexcept {
    const auto bits = static_cast<unsigned>(std::countr_zero(ring_size));
    return bits == 0 ? 0U : static_cast<std::uint32_t>(hash >> (64U - bits));
}

// Whether two keys are in one vnode of every ring there can be.
[[nodiscard]] constexpr bool
always_together(std::uint64_t one, std::uint64_t other) noexcept {
    return vnode_of(ring_size_max, one) == vnode_of(ring_size_max, other);
}

} // namespace kwaque::model
