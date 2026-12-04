#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/util/optimized_optional.hh>

#include <cstddef>
#include <exception>
#include <optional>
#include <type_traits>
#include <utility>

namespace kwaque::runtime {

// The most a subscription keeps inside itself: a callback larger than this,
// or one that may throw when moved, is stored on the heap.
inline constexpr std::size_t inline_subscription_bytes = 32;

// Whether `source` keeps a subscription of `Callback` inside the
// subscription, with no allocation: the callback takes the abort's reason,
// so it is stored as it is, and it fits the subscription's own buffer. A
// callback that takes nothing is wrapped in another, larger function, which
// is always allocated.
template<typename Callback>
inline constexpr bool inline_abort_callback
  = std::is_invocable_v<Callback&, std::exception_ptr>
    && std::is_nothrow_invocable_r_v<
      void,
      Callback&,
      const std::optional<std::exception_ptr>&>
    && sizeof(Callback) <= inline_subscription_bytes
    && alignof(Callback) <= alignof(void*)
    && std::is_nothrow_move_constructible_v<Callback>;

// Subscribes `callback` to `source`'s abort, which calls it at most once with
// the abort's reason: nothing for a plain abort. Every subscription is made
// here, so that none allocates.
template<typename Callback>
[[nodiscard]] seastar::optimized_optional<seastar::abort_source::subscription>
subscribe(seastar::abort_source& source, Callback&& callback) {
    static_assert(
      inline_abort_callback<std::remove_cvref_t<Callback>>,
      "an abort callback takes the abort's reason, holds at most 32 bytes "
      "and moves without throwing");
    return source.subscribe(std::forward<Callback>(callback));
}

} // namespace kwaque::runtime
