#include "src/metadata/group_machine.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/snapshot_pages.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/error.h"
#include "src/runtime/time.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <algorithm>
#include <cstdint>
#include <expected>
#include <memory>
#include <new>
#include <optional>
#include <utility>

namespace kwaque::metadata {
namespace {
static_assert(ring_size_max == raft::vnode_groups_max);

group_key key_of(raft::group_id group) noexcept {
    return {
      group.kind == raft::group_kind::vnode ? group_kind::vnode
                                            : group_kind::catalog,
      group.number};
}

// A page of its own and the snapshot's root.
constexpr byte_count snapshot_bytes{8_KiB};

std::unexpected<runtime::operation_error> other(errc reason) noexcept {
    return runtime::failure(
      runtime::operation_error{reason, runtime::operation_kind::journal});
}

// A group's own state fits one page. One that had no command has none.
class group_walk final : public raft::snapshot_source {
public:
    group_walk(
      group_key group, const std::optional<group_state>& state) noexcept
      : group_(group)
      , state_(state) {}

    [[nodiscard]] std::optional<raft::snapshot_objects> next() override {
        if (!state_) return std::nullopt;
        auto encoded = encode_group_state(group_, *state_);
        if (!encoded) {
            KWAQUE_INVARIANT(
              invariant_id{"KQ-METADATA-GROUP-STATE"},
              encoded.error().code() == errc::resource_exhausted,
              "a group's state cannot be written");
            throw std::bad_alloc{};
        }
        state_.reset();
        return raft::snapshot_objects{
          raft::snapshot_class::group_state,
          1,
          static_cast<std::uint32_t>(group_state_bytes.value()),
          0,
          std::move(*encoded)};
    }

private:
    group_key group_;
    std::optional<group_state> state_;
};
} // namespace

void group_machine::stamp(const raft::log_command& of) noexcept {
    const auto held = groups_.find(of.group);
    const auto after = [&](runtime::wall_time last) {
        return last.checked_add(runtime::monotonic_duration{1}).value_or(last);
    };
    auto at = std::max(now_(), runtime::wall_time{1});
    if (held != groups_.end()) {
        auto& group = held->second;
        if (group.objects.self)
            at = std::max(at, after(group.objects.self->last_proposed_at));
        at = std::max(at, after(group.stamped));
        group.stamped = at;
    }
    KWAQUE_INVARIANT(
      invariant_id{"KQ-METADATA-STAMP"},
      stamp_command(of.data, at),
      "a command was proposed in more than one piece");
}

group_machine::result_type
group_machine::apply(const raft::log_command& of) noexcept {
    const auto refuse = [&](errc reason) -> result_type {
        if (!refused_)
            refused_ = refused_command{of.group, of.at.index, reason};
        return std::unexpected(reason);
    };
    const auto what = decode_command(of.data);
    if (!what) return refuse(what.error().code());
    if (
      auto done = metadata::apply(
        key_of(of.group), groups_[of.group].objects, *what);
      !done)
        return refuse(done.error());
    return {};
}

std::unique_ptr<raft::snapshot_source>
group_machine::walk(raft::group_id group) {
    const auto* state = find(group);
    return std::make_unique<group_walk>(
      key_of(group), state ? std::optional{*state} : std::nullopt);
}

byte_count group_machine::state_bytes(raft::group_id) const noexcept {
    return snapshot_bytes;
}

seastar::future<runtime::result<void>>
group_machine::restore(raft::group_id group, raft::snapshot_pages& pages) {
    std::optional<group_state> read;
    for (;;) {
        const auto page = co_await pages.next();
        if (!page) co_return runtime::failure(page.error());
        if (!*page) break;
        // Any other class is of what this build has no objects for.
        if ((*page)->head.objects != raft::snapshot_class::group_state)
            co_return other(errc::unsupported_format);
        const auto state = decode_group_state(key_of(group), (*page)->objects);
        if (!state) co_return other(state.error().code());
        read = *state;
    }
    groups_[group].objects.self = read;
    co_return runtime::result<void>{};
}

const group_state* group_machine::find(raft::group_id group) const noexcept {
    const auto held = groups_.find(group);
    return held == groups_.end() || !held->second.objects.self
             ? nullptr
             : &*held->second.objects.self;
}

} // namespace kwaque::metadata
