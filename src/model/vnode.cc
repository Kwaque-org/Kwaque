#include "src/model/vnode.h"

#include "src/codec/xxh3.h"
#include "src/model/identity.h"
#include "src/model/topic_name.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>

namespace kwaque::model {
namespace {
template<typename Id>
std::uint64_t hash_of(hash_domain domain, const Id& id) noexcept {
    return codec::xxh3_64_tagged(
      static_cast<std::uint8_t>(domain), id.bytes().data(), Id::width);
}
} // namespace

std::uint64_t key_hash(const name_key& key) noexcept {
    std::array<char, tenant_id::width + topic_name_bytes_max> octets;
    const auto name = std::ranges::copy(key.tenant.bytes(), octets.begin()).out;
    const auto end = std::ranges::copy(key.name, name).out;
    return codec::xxh3_64_tagged(
      static_cast<std::uint8_t>(hash_domain::name),
      octets.data(),
      static_cast<std::size_t>(end - octets.begin()));
}
std::uint64_t key_hash(const topic_id& id) noexcept {
    return hash_of(hash_domain::topic, id);
}
std::uint64_t key_hash(const range_id& id) noexcept {
    return hash_of(hash_domain::range, id);
}
std::uint64_t key_hash(const producer_id& id) noexcept {
    return hash_of(hash_domain::producer, id);
}

} // namespace kwaque::model
