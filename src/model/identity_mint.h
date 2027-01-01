#pragma once

#include "src/base/invariant.h"
#include "src/model/identity.h"
#include "src/model/vnode.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <span>
#include <type_traits>

namespace kwaque::model {

// Fresh octets for one identity. The runtime backend supplies the source:
// the kernel's random source in production, a keyed stream in simulation.
template<typename Source>
concept object_id_entropy = requires(
  Source& source, std::span<std::uint8_t, topic_id::width> octets) {
    { source.fill(octets) } noexcept -> std::same_as<void>;
};

namespace detail {

template<typename Id>
struct is_object_id : std::false_type {};

template<typename Tag>
struct is_object_id<object_id<Tag>> : std::true_type {};

// The octets of an identity that is drawn, of version 4.
template<typename Id, object_id_entropy Entropy>
[[nodiscard]] std::array<std::uint8_t, Id::width>
draw_object_id(Entropy& entropy) noexcept {
    std::array<std::uint8_t, Id::width> octets;
    entropy.fill(octets);
    octets[8] = static_cast<std::uint8_t>((octets[8] & 0xbfU) | 0x80U);
    octets[6] = static_cast<std::uint8_t>((octets[6] & 0x4fU) | 0x40U);
    return octets;
}
template<typename Id>
[[nodiscard]] Id
drawn_object_id(const std::array<std::uint8_t, Id::width>& octets) noexcept {
    const auto minted = Id::make(octets);
    KWAQUE_INVARIANT(
      invariant_id{"KQ-MODEL-OBJECT-ID-MINT"},
      minted.has_value(),
      "a version-4 identity was refused");
    return *minted;
}

} // namespace detail

// A new version-4 UUID (RFC 9562 section 5.4) of the requested kind, such as
// topic_id: 122 drawn bits with octet 6 set to 0100xxxx and octet 8 to
// 10xxxxxx. Those fixed bits hold both a one and a zero, so the value is never
// Nil or Max and needs no retry.
template<typename Id, object_id_entropy Entropy>
requires detail::is_object_id<Id>::value
[[nodiscard]] Id mint_object_id(Entropy& entropy) noexcept {
    return detail::drawn_object_id<Id>(detail::draw_object_id<Id>(entropy));
}

// The hashes that one turn of the reactor takes of a search for an identity.
inline constexpr std::size_t mint_hashes_a_turn = 1024;

// One that lies in the vnode of a key with the hash `near`, in every ring there
// can be, so that one command can make both: drawn as any other, and its last
// octets counted up until its own hash agrees in the bits that place it, some
// 4,096 times, which leaves 110 bits of chance. `entropy` is asked once, before
// this returns.
template<typename Id, object_id_entropy Entropy>
requires requires(const Id& id) { key_hash(id); }
[[nodiscard]] seastar::future<Id>
mint_object_id_near(Entropy& entropy, std::uint64_t near) {
    auto octets = detail::draw_object_id<Id>(entropy);
    for (std::size_t hashes = 1;; ++hashes) {
        const auto id = detail::drawn_object_id<Id>(octets);
        if (always_together(key_hash(id), near)) co_return id;
        for (auto last = octets.rbegin(); last != octets.rbegin() + 4; ++last)
            if (++*last != 0) break;
        if (hashes % mint_hashes_a_turn == 0)
            co_await seastar::coroutine::maybe_yield();
    }
}

} // namespace kwaque::model
