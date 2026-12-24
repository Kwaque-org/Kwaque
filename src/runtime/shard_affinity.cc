#include "src/runtime/shard_affinity.h"

#include "src/base/fixed_text.h"

namespace kwaque::runtime {

namespace {

constexpr invariant_id wrong_shard_invariant{"KQ-WRONG-SHARD-ACCESS"};

fixed_text<64>
shard_context(seastar::shard_id expected, seastar::shard_id current) noexcept {
    fixed_text<64> text;
    text.append("expected=");
    text.append_number(expected);
    text.append(" current=");
    text.append_number(current);
    return text;
}

} // namespace

owner_shard::owner_shard() noexcept
  : shard_(current_shard()) {}

void owner_shard::fail_wrong_shard(
  seastar::shard_id expected,
  seastar::shard_id current,
  std::source_location location) {
    const auto context = shard_context(expected, current);
    invariant_failed(
      wrong_shard_invariant,
      "current_shard() == owner_shard",
      context.view(),
      location);
}

void detail::fail_wrong_reactor(
  seastar::shard_id expected,
  seastar::shard_id current,
  std::source_location location) {
    const auto context = shard_context(expected, current);
    invariant_failed(
      wrong_shard_invariant,
      "this_shard_id() == reactor",
      context.view(),
      location);
}

} // namespace kwaque::runtime
