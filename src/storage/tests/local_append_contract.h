#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/codec/digest.h"
#include "src/codec/xxh3.h"
#include "src/runtime/alarm.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/testing/contracts/hand_alarm.h"
#include "src/runtime/waiting.h"
#include "src/storage/completed_retry.h"
#include "src/storage/local_append.h"
#include "src/storage/placement_statistics.h"
#include "src/storage/retry_summary.h"
#include "src/storage/tests/footer_test_support.h"
#include "src/storage/tests/local_append_test_access.h"
#include "src/storage/tests/local_store_walks.h"
#include "src/storage/tests/seeded_stream.h"
#include "src/storage/tests/segment_writer_contract.h"
#include "src/storage/tests/wal_writer_contract.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/preempt.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/later.hh>

#include <algorithm>
#include <array>
#include <bit>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::storage::testing::local_append_contract {
using store_contract::require;
using store_contract::take;
namespace installation = installation_contract;
namespace segment = segment_writer_contract;

// The detail of the file failure a storage failure was told with: unknown
// for one that carries none, or none at all.
inline runtime::file_failure_detail
told_detail(const local_storage_failure& told) noexcept {
    const auto& why = told.failure.error();
    if (!why) return runtime::file_failure_detail::unknown;
    return runtime::file_detail(*why).value_or(
      runtime::file_failure_detail::unknown);
}

// An independent assigned child of `stream` bound to generation; its semantic
// digest is recomputed as the footer fixtures do.
inline std::string child_wire(
  std::uint64_t logical,
  std::uint64_t generation = 1,
  std::uint64_t stream = 1) {
    auto child = assigned_wire();
    put(child, 32 + 96, generation, 8);
    put(child, 32 + 24, stream, 8);
    put(child, 32 + 32, logical - 99U, 8);
    codec::xxh3_128_hasher hash;
    hash.update(
      codec::semantic_batch_domain.data(), codec::semantic_batch_domain.size());
    hash.update(child.data() + 32, 104);
    hash.update(child.data() + 32 + 136, 12);
    const auto original = hex("06000000010000");
    hash.update(original.data(), original.size());
    const auto digest = std::move(hash).final();
    for (std::size_t i = 0; i < digest.size(); ++i)
        child[32 + 104 + i] = std::bit_cast<char>(digest[i]);
    put(child, 32 + 168, logical, 8);
    put(child, 32 + 176, logical + 1U, 8);
    repair(child);
    return child;
}

// child_wire with one record of `value` bytes: a portion of a chosen size.
inline std::string valued_wire(
  std::uint64_t logical, std::size_t value, std::uint64_t generation = 1) {
    auto child = child_wire(logical, generation);
    replace_records(child, valued_record(value));
    return child;
}

// child_wire with a record of each of `values` bytes, at most 128 of them.
inline std::string records_wire(
  std::uint64_t logical,
  std::span<const std::size_t> values,
  std::uint64_t generation = 1) {
    const auto count = static_cast<std::uint32_t>(values.size());
    auto child = child_wire(logical, generation);
    put(child, 32 + 144, count, 4);
    put(child, 32 + 148, count, 4);
    put(child, 32 + 176, logical + count, 8);
    std::string records;
    for (std::uint32_t i = 0; i != count; ++i) {
        auto record = valued_record(values[i]);
        // Its offset delta, the third byte of its body, after a length prefix
        // whose last byte is the first with no continuation bit.
        const auto body = 1
                          + static_cast<std::size_t>(
                            std::ranges::find_if(
                              record,
                              [](char byte) {
                                  return (static_cast<unsigned char>(byte)
                                          & 0x80U)
                                         == 0;
                              })
                            - record.begin());
        record[body + 2] = static_cast<char>(i);
        records += record;
    }
    replace_records(child, records);
    return child;
}
inline std::string records_wire(
  std::uint64_t logical,
  std::uint32_t count,
  std::size_t value,
  std::uint64_t generation = 1) {
    return records_wire(
      logical, std::vector<std::size_t>(count, value), generation);
}

inline segment_context context(std::uint64_t generation) {
    const auto base = installation::segment();
    return segment_context::make(
             base.cluster(),
             base.topic(),
             base.range(),
             base.segment(),
             model::segment_generation::make(generation).value())
      .value();
}

inline model::range_routing_epoch routing() {
    return model::range_routing_epoch::make(1).value();
}

// The broker time every request carries, and the logical origin of every
// segment the fixture creates.
inline constexpr runtime::wall_time request_time{1};
inline model::range_logical_end segment_origin() {
    return model::range_logical_end{100};
}

// A child of several KiB takes larger fragments, so its WAL copy stays
// within the WAL's child metadata.
// Refused where the budget has no room for it beside those in flight.
template<typename Budget>
seastar::future<runtime::result<local_append_request>> offer(
  std::string wire,
  Budget& resources,
  codec::cooperative_work& work,
  std::size_t width = 67) {
    auto raw = co_await installation::buffer_async(std::move(wire), width);
    auto batch = co_await validate_encoded_assigned_batch(
      std::move(raw), batch_expected(), budget(), work);
    require(batch.has_value(), "independent request child rejected");
    auto backing = resources.try_reserve_buffer(batch->bytes());
    if (!backing) co_return runtime::failure(backing.error());
    co_return local_append_request{
      std::move(*batch),
      std::move(*backing),
      batch_expected(),
      routing(),
      request_time,
      {}};
}

template<typename Budget>
seastar::future<local_append_request> request(
  std::string wire,
  Budget& resources,
  codec::cooperative_work& work,
  std::size_t width = 67) {
    co_return take(co_await offer(std::move(wire), resources, work, width));
}

// A request validated under looser limits than `policy`, so its preparation
// decodes it again.
template<typename Budget>
seastar::future<local_append_request> looser_request(
  std::string wire, Budget& resources, const codec::limits& policy) {
    seastar::abort_source never;
    codec::cooperative_work looser{codec::limits::defaults(), never};
    auto raw = co_await installation::buffer_async(std::move(wire), 67);
    auto batch = co_await validate_encoded_assigned_batch(
      std::move(raw), batch_expected(), budget(), looser);
    require(
      batch.has_value() && batch->needs_decode(policy),
      "a batch validated under looser limits needs no decode");
    auto backing = take(resources.try_reserve_buffer(batch->bytes()));
    co_return local_append_request{
      std::move(*batch),
      std::move(backing),
      batch_expected(),
      routing(),
      request_time,
      {}};
}
// The value an error names for `key`, if any.
inline std::optional<std::uint64_t> named(
  const runtime::operation_error& error, runtime::operation_context_key key) {
    for (std::size_t i = 0; i != error.context_size(); ++i)
        if (const auto field = error.context_at(i); field && field->key == key)
            return field->value;
    return std::nullopt;
}
// Yields until `reached`, a bounded number of times.
template<typename Condition>
seastar::future<> yield_until(Condition reached, const char* never) {
    for (std::uint32_t i = 0; i != 10'000 && !reached(); ++i)
        co_await seastar::yield();
    require(reached(), never);
}

// Limits narrower than the defaults in one member.
inline codec::limits narrow_limits() {
    auto config = codec::limits::defaults().config();
    config.max_record_headers = item_count{
      config.max_record_headers.value() / 2};
    return codec::limits::make(config).value();
}

// The threshold the placement contracts place by: a small request's portion
// takes less than it, and one large request's more.
inline constexpr byte_count middle_placement{32_KiB};
inline constexpr std::size_t large_value = 40'000;
// Fragments for a large request's child.
inline constexpr std::size_t large_width = 4096;

// A child larger than a metadata fixture may be, in fragments of `width`.
inline seastar::future<bytes::fragmented_buffer>
large_child(std::string wire, std::size_t width = large_width) {
    const auto count = (wire.size() + width - 1U) / width;
    bytes::fragmented_buffer_builder builder{
      {.initial_fragment_bytes = byte_count{width},
       .max_fragment_bytes = byte_count{width},
       .max_total_bytes = byte_count{wire.size()},
       .max_retained_bytes = byte_count{count * width},
       .max_fragments = count}};
    builder.reserve_fragments(item_count{count}).value();
    for (std::string_view value{wire}; !value.empty();) {
        const auto size = std::min(value.size(), width);
        builder.append(std::span{value.data(), size}).value();
        value.remove_prefix(size);
        co_await seastar::coroutine::maybe_yield();
    }
    co_return builder.finish().value();
}
template<typename Budget>
seastar::future<local_append_request> large_request(
  std::string wire, Budget& resources, codec::cooperative_work& work) {
    auto batch = co_await validate_encoded_assigned_batch(
      co_await large_child(std::move(wire)), batch_expected(), budget(), work);
    require(batch.has_value(), "independent request child rejected");
    auto backing = take(resources.try_reserve_buffer(batch->bytes()));
    co_return local_append_request{
      std::move(*batch),
      std::move(backing),
      batch_expected(),
      routing(),
      request_time,
      {}};
}

// Where a contract written for any placement puts its portions, and how long a
// WAL-placed one is held.
struct placement_profile final {
    byte_count placement{std::numeric_limits<std::uint64_t>::max()};
    byte_count hold{};
};
// Every portion in its segment; by size; every one in the WAL. Those that
// reach the WAL written at once, then held.
inline constexpr std::array placement_profiles{
  placement_profile{byte_count{0}, byte_count{}},
  placement_profile{middle_placement, byte_count{}},
  placement_profile{middle_placement, byte_count{64_KiB}},
  placement_profile{
    byte_count{std::numeric_limits<std::uint64_t>::max()}, byte_count{}},
  placement_profile{
    byte_count{std::numeric_limits<std::uint64_t>::max()}, byte_count{64_KiB}},
};

// What a close of the fixture's owners may fail with when a test means it.
enum class tolerated_close : std::uint8_t { none, device_io, any };
[[nodiscard]] inline bool tolerates(
  tolerated_close tolerated, const runtime::operation_error& why) noexcept {
    switch (tolerated) {
    case tolerated_close::none:
        return false;
    case tolerated_close::device_io:
        return runtime::file_detail(why)
               == runtime::file_failure_detail::device_io;
    case tolerated_close::any:
        return true;
    }
    return false;
}

struct options final {
    std::uint32_t outstanding{2};
    std::uint32_t segments{1};
    byte_count wal_capacity{1_MiB};
    // Segments a test fences on purpose: their close may report that failure.
    std::uint32_t fenced{0};
    // Records each storage failure the owner reports.
    std::vector<local_storage_failure>* failures{nullptr};
    // What the test does on purpose that every owner's close may report.
    tolerated_close tolerate_close{tolerated_close::none};
    // Bound to the group commit's shutdown, so a test can stop the WAL first.
    seastar::abort_source* wal_shutdown{nullptr};
    // Every segment's alignment, independent of the WAL's 8 KiB.
    std::uint64_t segment_alignment{8192};
    // By default the most a shard can hold.
    std::uint32_t retained_files{maximum_retained_wal_files};
    // Records each rotation the retained limit refused.
    std::vector<local_retention_pressure>* pressure{nullptr};
    // Funds the control owner and its allocator, apart from the appends.
    workload_budget* control_budget{nullptr};
    // Receives the handle credits the segments hold once all are created.
    std::uint64_t* segment_handles{nullptr};
    // The WAL-mechanics contracts place every portion there; the placement
    // contracts choose.
    byte_count placement{std::numeric_limits<std::uint64_t>::max()};
    // How long a run of WAL-placed groups is held in its segment.
    byte_count hold{};
    // Syncs the owner runs at once.
    std::uint32_t syncs{16};
    std::uint8_t retry_depth{default_retry_depth};
    // The policy the owner, its segments and the body's work run under.
    std::optional<codec::limits> policy;
    // The owner's request bound, and its admission family's bytes: none by
    // default.
    std::uint32_t requests{64};
    byte_count admission{};
    // Every segment's lifetime: the descriptor's by default.
    std::optional<runtime::monotonic_duration> lifetime;
    // None is the device that holds the WAL and the control record; any other
    // is a data device initialized with it.
    std::array<const local_device_spec*, 2> on{};
    // Replaces the contracts' WAL profile; capacity and retained limit still
    // apply.
    std::optional<wal_writer_config> wal;
    // How long a space-refused rotation waits before it is tried again.
    std::optional<runtime::monotonic_duration> space_retry;
    // The segments the owner attaches at once.
    std::uint32_t slots{64};
    // Whether the segments write zeros ahead, as the broker's do. Not where a
    // case counts a segment's flushes or faults one by its position, each of
    // which must be a barrier's.
    bool zeros_ahead{true};
};

// The durable local path: one WAL writer with its group commit, one or two
// segment writers and the local append owner, all closed in reverse order.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Func>
seastar::future<> with_local_append(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  options chosen,
  Func body) {
    using writer_type = wal_writer<Backend, Owner>;
    using control_type = typename writer_type::control_type;
    using allocator_type = typename writer_type::allocator_type;
    using segment_type = segment_writer<Backend, Owner, Clock>;
    using append_type = local_append<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    // The body appends under the chosen policy; everything is set up under
    // the defaults.
    std::optional<codec::cooperative_work> narrowed;
    if (chosen.policy) narrowed.emplace(*chosen.policy, abort);
    auto& appending = narrowed ? *narrowed : work;
    std::unique_ptr<control_type> control;
    std::unique_ptr<allocator_type> ids;
    std::unique_ptr<writer_type> writer;
    std::unique_ptr<wal_group_commit> commit;
    std::array<std::unique_ptr<segment_type>, 2> segments;
    std::unique_ptr<append_type> append;
    runtime::first_failure failed;
    try {
        if (chosen.on[0] || chosen.on[1]) {
            // One set of devices, initialized together.
            std::vector<local_device_spec> devices{spec};
            for (const auto* device : chosen.on)
                if (
                  device
                  && std::ranges::none_of(
                    devices, [device](const local_device_spec& listed) {
                        return listed.root == device->root;
                    }))
                    devices.push_back(*device);
            auto initialized = co_await drive.lifecycle(initialize_local_stores(
              files,
              owner,
              devices,
              {local_store_intent::create_or_resume},
              budget,
              store_contract::limits(),
              work,
              storage::testing::local_walks_here{}));
            take(initialized.failure.outcome());
        } else {
            co_await installation::bootstrap(
              files, owner, spec, budget, work, drive);
        }
        auto& controlling = chosen.control_budget ? *chosen.control_budget
                                                  : budget;
        control = take(
          co_await drive.lifecycle(
            control_type::open(
              files,
              owner,
              spec,
              0,
              false,
              controlling,
              store_contract::limits(),
              work)));
        ids = take(allocator_type::make(*control, controlling, 4));
        auto wal = chosen.wal ? *chosen.wal
                              : wal_writer_contract::configuration();
        wal.capacity_bytes = chosen.wal_capacity;
        wal.retained_files = chosen.retained_files;
        // Each owner reserves exactly what its static charge says, as a
        // shard's plan counts it.
        const auto made = [&budget](
                            std::uint64_t before,
                            runtime::result<byte_count> charge,
                            const char* owner) {
            require(
              budget.snapshot().bytes - before == take(charge).value(), owner);
        };
        auto before = budget.snapshot().bytes;
        const auto zeros = take(zero_chunk::make(budget));
        made(
          before,
          zero_chunk::charge(budget),
          "a shard's zeros reserved other than their charge");
        wal.zeros = zeros;
        before = budget.snapshot().bytes;
        writer = take(
          writer_type::make(
            *control, *ids, budget, wal, wal_start_intent::known_unactivated));
        made(
          before,
          writer_type::charge(budget, wal),
          "a WAL owner reserved other than its charge");
        take(co_await drive.lifecycle(writer->bootstrap(work)));
        wal_group_commit_config cohort;
        cohort.outstanding_groups = chosen.outstanding;
        cohort.maximum_wait = runtime::monotonic_duration{0};
        before = budget.snapshot().bytes;
        commit = take(wal_group_commit::make(*writer, budget, cohort));
        made(
          before,
          wal_group_commit::charge(budget, cohort),
          "a group commit reserved other than its charge");
        if (chosen.wal_shutdown)
            take(commit->bind_shutdown(*chosen.wal_shutdown));
        take(commit->template start<Clock>(timer));
        // As a shard does before it starts: the budget must be able to hold
        // every configured segment open at once.
        take(validate_segment_handles(
          budget, segment::configuration(), {.segments = chosen.segments}));
        local_failure_sink sink;
        if (chosen.failures) {
            chosen.failures->reserve(4);
            sink = [failures = chosen.failures,
                    &append](const local_storage_failure& failure) noexcept {
                // A reentrant read sees the failure already latched.
                if (append->storage_failure()) failures->push_back(failure);
            };
        }
        local_retention_sink refused;
        if (chosen.pressure) {
            chosen.pressure->reserve(8);
            refused = [reports = chosen.pressure](
                        const local_retention_pressure& report) noexcept {
                reports->push_back(report);
            };
        }
        local_append_config placed;
        // The bounds these contracts were written for.
        placed.maximum_segments = chosen.slots;
        placed.maximum_requests = chosen.requests;
        placed.admission_bytes = chosen.admission;
        placed.writers.working_bytes = byte_count{1_MiB};
        placed.segment_placement_bytes = chosen.placement;
        placed.held_run_bytes = chosen.hold;
        placed.concurrent_syncs = chosen.syncs;
        if (chosen.policy) placed.policy = *chosen.policy;
        if (chosen.space_retry)
            placed.space_retry_nanoseconds = static_cast<std::uint64_t>(
              chosen.space_retry->nanoseconds());
        before = budget.snapshot().bytes;
        append = take(
          append_type::make(
            budget,
            *commit,
            *writer,
            placed,
            seastar::make_lw_shared<device_latch>(),
            std::move(sink),
            std::move(refused)));
        made(
          before,
          append_type::charge(budget, placed),
          "an append owner reserved other than its charge");
        append->retry_pressure(runtime::deadlines_handle{timer.deadlines()});
        const auto handles_before = budget.snapshot().handles;
        for (std::uint32_t i = 0; i != chosen.segments; ++i) {
            auto config = chosen.zeros_ahead ? segment::configuration()
                                             : segment::whole_bound();
            config.retry_object = local_object_sequence::make(45 + i).value();
            config.admission.working_bytes = byte_count{1_MiB};
            if (chosen.policy) config.policy = *chosen.policy;
            auto description = segment::descriptor();
            description.segment = context(i + 1);
            description.alignment = alignment(chosen.segment_alignment);
            description.retry_depth = chosen.retry_depth;
            if (chosen.lifetime)
                description.maximum_lifetime = *chosen.lifetime;
            const auto& on = chosen.on[i] ? *chosen.on[i] : spec;
            // Made with its device's latch.
            config.device_latch = take(
              append->device_latch_of(on.owner.device()));
            config.zeros = zeros;
            segments[i] = take(
              segment_type::make_new(
                files,
                owner,
                on,
                0,
                description,
                segment_origin(),
                budget,
                config));
            take(co_await drive.lifecycle(segments[i]->create_new(work)));
        }
        if (chosen.segment_handles)
            *chosen.segment_handles = budget.snapshot().handles
                                      - handles_before;
        std::array<std::optional<local_append_target>, 2> targets;
        for (std::uint32_t i = 0; i != chosen.segments; ++i)
            targets[i] = take(append->attach(*segments[i]));
        // A body may also take the control owner the WAL writer updates,
        // and the allocator beside it.
        if constexpr (
          std::invocable<
            Func&,
            append_type&,
            writer_type&,
            decltype(segments)&,
            decltype(targets)&,
            codec::cooperative_work&,
            control_type&,
            allocator_type&>)
            co_await body(
              *append, *writer, segments, targets, appending, *control, *ids);
        else if constexpr (
          std::invocable<
            Func&,
            append_type&,
            writer_type&,
            decltype(segments)&,
            decltype(targets)&,
            codec::cooperative_work&,
            control_type&>)
            co_await body(
              *append, *writer, segments, targets, appending, *control);
        else
            co_await body(*append, *writer, segments, targets, appending);
    } catch (...) {
        failed.observe(std::current_exception());
    }
    // A tolerated close may report what the test did on purpose, nothing else.
    const auto close =
      [&](auto operation, tolerated_close tolerated) -> seastar::future<> {
        try {
            auto closed = co_await drive.lifecycle(std::move(operation));
            if (!closed && !tolerates(tolerated, closed.error()))
                failed.observe(closed);
        } catch (...) {
            failed.observe(std::current_exception());
        }
    };
    const auto tolerated = chosen.tolerate_close;
    if (append) co_await close(append->close(), tolerated);
    append.reset();
    for (std::uint32_t i = 0; i != segments.size(); ++i) {
        auto& owned = segments[i];
        if (!owned) continue;
        co_await close(
          owned->close(),
          (chosen.fenced & (1U << i)) != 0 ? tolerated_close::any : tolerated);
        owned.reset();
    }
    if (commit) co_await close(commit->close(), tolerated);
    commit.reset();
    if (writer) co_await close(writer->close(), tolerated);
    writer.reset();
    if (ids) co_await close(ids->close(), tolerated);
    ids.reset();
    if (control) co_await close(control->close(), tolerated);
    control.reset();
    take(failed.outcome());
}

// What a shard checks before it starts: the budget is accepted for every
// segment count it can hold beside a reserve, and refused for one more.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> segment_handle_budget(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    std::uint64_t held = 0;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.segments = 2, .segment_handles = &held},
      [](auto&, auto&, auto&, auto&, auto&) -> seastar::future<> {
          co_return;
      });
    const auto config = segment::configuration();
    const auto each = segment_writer_handles(config);
    // One more than a segment with no zero-written window.
    require(
      held == 2 * std::uint64_t{each}
        && each == segment_writer_handles(segment::whole_bound()) + 1,
      "created segments do not hold the handle credits their "
      "configuration is counted for");
    const auto limit = budget.limits().handles;
    const auto creating = segment_creation_handles;
    require(
      limit >= creating + 2 * each, "the handle budget holds no two segments");
    const auto most = (limit - creating) / each;
    const auto spare = (limit - creating) % each;
    const auto refused = [&](segment_handle_demand demand) {
        const auto checked = validate_segment_handles(budget, config, demand);
        if (
          checked || checked.error().code() != errc::resource_exhausted
          || checked.error().context_size() != 2)
            return false;
        const auto has = *checked.error().context_at(0);
        const auto wants = *checked.error().context_at(1);
        return has.key == runtime::operation_context_key::limit
               && has.value == limit
               && wants.key == runtime::operation_context_key::expected
               && wants.value
                    == std::uint64_t{demand.segments} * each
                         + std::uint64_t{std::min(
                             demand.creating, demand.segments)}
                             * creating
                         + std::uint64_t{demand.seals} * segment_seal_handles
                         + demand.reserved;
    };
    require(
      validate_segment_handles(budget, config, {.reserved = limit})
        && validate_segment_handles(
          budget, config, {.segments = most, .reserved = spare}),
      "a segment count the handle budget holds was refused");
    const auto all = std::numeric_limits<std::uint32_t>::max();
    require(
      refused({.segments = most + 1}) && refused({.reserved = limit + 1})
        && refused({.segments = most, .reserved = spare + 1})
        && refused({.segments = most, .creating = 2, .reserved = spare})
        && refused({.segments = most, .reserved = spare, .seals = 1})
        && refused({.segments = all, .creating = all, .reserved = all}),
      "a segment count the handle budget cannot hold was accepted");
}

template<typename Driver>
seastar::future<local_append_outcome>
settle(local_append_stages stages, Driver drive) {
    auto accepted = co_await drive.lifecycle(std::move(stages.accepted));
    require(accepted.accepted(), "valid request was not accepted");
    co_return co_await drive.lifecycle(std::move(stages.result));
}
inline const local_append_receipt&
durable(const local_append_outcome& outcome) {
    require(
      outcome.status == local_append_status::durable && outcome.receipt
        && !outcome.failure.failed(),
      "accepted request did not become locally durable");
    return *outcome.receipt;
}

// Whether `next` lies exactly where its segment's records ended after
// `previous`; a hole is where a refused or given-up request kept.
inline bool follows(
  const local_append_receipt& previous, const local_append_receipt& next) {
    return next.boundary == previous.boundary
             ? next.block.records.bytes().begin()
                 == previous.block.records.bytes().end()
             : next.block.records.bytes().begin()
                 == previous.boundary.end().bytes;
}

// The completed fact of a durable request, as a seal of its segment keeps it.
inline completed_retry completed_fact(const local_append_receipt& receipt) {
    const auto original = receipt.batch.context.submitted();
    return completed_retry::make(
             original.id(),
             receipt.batch.fingerprint,
             original.binding(),
             receipt.batch.context.logical_span(),
             original.binding().generation())
      .value();
}

// The request of `stages` was accepted.
template<typename Stages, typename Driver>
seastar::future<> require_accepted(Stages& stages, Driver drive) {
    require(
      (co_await drive.lifecycle(std::move(stages.accepted))).accepted(),
      "a request holding units was refused");
}
// The accepted request of `stages` became durable.
template<typename Driver>
seastar::future<local_append_receipt>
durable_result(local_append_stages& stages, Driver drive) {
    co_return durable(co_await drive.lifecycle(std::move(stages.result)));
}
// Refused with `code` before acceptance, and nothing written.
template<typename Driver>
seastar::future<bool>
refused_with(local_append_stages stages, Driver drive, errc code) {
    auto decision = co_await drive.lifecycle(std::move(stages.accepted));
    auto outcome = co_await drive.lifecycle(std::move(stages.result));
    co_return !decision.accepted() && decision.failure.error()
      && decision.failure.error()->code() == code
      && outcome.status == local_append_status::not_written && !outcome.receipt;
}

// A case's caller of one append owner: it builds, charges and submits each
// child, and checks the stages it gets back.
template<typename Append, typename Driver>
struct caller final {
    Append& append;
    workload_budget& budget;
    codec::cooperative_work& work;
    Driver drive;
    // Each request draws on an account of its own; the caller outlives every
    // request it submits.
    seastar::abort_source never{};
    std::deque<codec::cooperative_work> accounts{};

    seastar::future<local_append_request>
    request(std::string wire, std::size_t width = 67) {
        return local_append_contract::request(
          std::move(wire), budget, work, width);
    }
    seastar::future<local_append_stages> submit(
      local_append_target target, std::string wire, std::size_t width = 67) {
        auto built = co_await request(std::move(wire), width);
        auto& account = accounts.emplace_back(work.policy(), never);
        co_return append.append(target, std::move(built), account);
    }
    // Either kind of stages: with or without a caller's interest.
    template<typename Stages>
    seastar::future<> accepted(Stages& stages, const char* rejected) {
        require(
          (co_await drive.lifecycle(std::move(stages.accepted))).accepted(),
          rejected);
    }
    seastar::future<local_append_stages> accept(
      local_append_target target,
      std::string wire,
      const char* rejected,
      std::size_t width = 67) {
        auto stages = co_await submit(target, std::move(wire), width);
        co_await accepted(stages, rejected);
        co_return stages;
    }
    // Submitted, accepted and settled.
    seastar::future<local_append_outcome> settle(
      local_append_target target, std::string wire, std::size_t width = 67) {
        co_return co_await local_append_contract::settle(
          co_await submit(target, std::move(wire), width), drive);
    }
    // An accepted request's receipt; it must be durable.
    seastar::future<local_append_receipt> durable(local_append_stages& stages) {
        return durable_result(stages, drive);
    }
    seastar::future<> refused(local_append_stages stages, errc code) {
        require(
          co_await refused_with(std::move(stages), drive, code),
          "a request that should have been refused was accepted or written");
    }
};

// The open WAL obligations, and the snapshot that counted them.
template<typename Append>
auto obligations(Append& append) {
    std::vector<local_obligation> open;
    auto snapshot = take(append.obligations(
      [&open](const local_obligation& one) { open.push_back(one); }));
    return std::pair{std::move(open), snapshot};
}
// Each attachment's newest durable footer.
template<typename Append>
std::vector<local_durable_boundary> newest_footers(Append& append) {
    std::vector<local_durable_boundary> newest;
    append.durable_boundaries(
      [&newest](const local_durable_boundary& one) { newest.push_back(one); });
    return newest;
}
// Nothing charged since charged was taken.
inline bool uncharged(
  const workload_budget& budget, const workload_budget_snapshot& charged) {
    const auto now = budget.snapshot();
    return now.bytes == charged.bytes && now.tasks == charged.tasks;
}

// The reported prefix of the fixture's attachment ending at a group's cut.
inline std::optional<local_reported_boundary> reported_at(
  const local_device_spec& spec, const segment_captured_boundary& cut) {
    const auto covered = cut.covered();
    return local_reported_boundary{
      spec.owner.device(),
      cut.history(),
      storage::coverage{
        covered.logical(),
        covered.physical(),
        model::file_byte_span::make(cut.history().data_start, cut.end().bytes)
          .value()},
      cut.footer()};
}

// Where a member's final block lies in the segment with this generation.
inline segment_write_context written_at(
  std::uint64_t generation,
  const segment_block_layout& block,
  std::uint64_t segment_alignment) {
    return segment_write_context::make(
             context(generation),
             alignment(segment_alignment),
             block.records.physical().begin(),
             block.records.bytes().begin())
      .value();
}

// The expected PREPARE, built independently at a WAL position and naming the
// member's final block; by default its stamps certify nothing.
inline std::string prepare_at(
  const std::string& child,
  model::wal_incarnation_id incarnation,
  std::uint64_t wal_position,
  std::uint64_t generation,
  const segment_block_layout& block,
  std::uint64_t segment_alignment = 8192,
  std::optional<wal_prepare_stamps> stamps = std::nullopt) {
    const wal_prepare_expectation expected{
      wal_write_context::make(
        incarnation, alignment(8192), runtime::file_position{wal_position})
        .value(),
      runtime::file_position{8192},
      written_at(generation, block, segment_alignment),
      runtime::file_position{segment_alignment},
      routing(),
      batch_expected()};
    return wal_wire(child, expected, 32, stamps);
}
// What the writer stamped on the PREPARE that `stored` begins with.
inline wal_prepare_stamps stamps_of(std::string_view stored) {
    return {
      get(stored, 32 + 126, 2) != 0,
      runtime::wall_time{static_cast<std::int64_t>(get(stored, 32 + 128, 8))},
      runtime::file_position{get(stored, 32 + 144, 8)},
      runtime::file_position{get(stored, 32 + 152, 8)}};
}
// The block made of `child` where its receipt placed it, stamped as its receipt
// says.
inline std::string block_at(
  const std::string& child,
  std::uint64_t generation,
  const segment_block_layout& block,
  std::uint64_t segment_alignment = 8192,
  std::optional<segment_block_stamps> stamps = std::nullopt) {
    return block_wire(
      child,
      {written_at(generation, block, segment_alignment),
       runtime::file_position{segment_alignment},
       batch_expected()},
      32,
      stamps);
}

inline runtime::file_path
wal_path(const local_device_spec& spec, model::wal_incarnation_id incarnation) {
    return take(take(local_paths::make(spec.root)).wal(0, incarnation));
}
template<typename Backend, typename Driver>
seastar::future<std::string> read_wal(
  Backend& files,
  const local_device_spec& spec,
  model::wal_incarnation_id incarnation,
  Driver drive) {
    co_return co_await store_contract::read_all_bytes(
      files, wal_path(spec, incarnation), drive);
}

// Runs the environment until a virtual time, observing state in between.
template<typename Driver, typename Timer>
seastar::future<>
probe(Driver drive, Timer& timer, runtime::monotonic_time until) {
    seastar::abort_source never;
    take(co_await drive.lifecycle(timer.sleep_until(until, never)));
}

// A case's deadline, disarmed when the case leaves its scope.
struct case_deadline final {
    case_deadline() = default;
    case_deadline(const case_deadline&) = delete;
    case_deadline& operator=(const case_deadline&) = delete;
    ~case_deadline() { deadline.finish(); }
    runtime::operation_deadline deadline;
};
template<runtime::monotonic_clock Clock>
class hand_deadlines final {
public:
    // The alarm rings only when the case rings it, so a deadline ends a wait at
    // a point the case chose.
    using wheel = runtime::basic_deadlines<runtime::testing::hand_alarm, Clock>;
    [[nodiscard]] wheel& deadlines() noexcept { return deadlines_; }
    // Runs the environment to each time the wheel asks for, until `deadline`
    // expires.
    template<typename Driver, typename Timer>
    seastar::future<>
    expire(Driver drive, Timer& timer, runtime::operation_deadline& deadline) {
        for (unsigned rung = 0; !deadline.source().abort_requested(); ++rung) {
            const auto at = deadlines_.alarm().armed();
            require(at.has_value() && rung != 64, "a deadline never came due");
            co_await probe(drive, timer, *at);
            deadlines_.alarm().ring();
        }
    }

private:
    wheel deadlines_{wheel::default_touches_per_task};
};

// Asks every attachment for a sync, then waits until every barrier owed has
// settled.
template<
  runtime::monotonic_clock Clock,
  typename Append,
  typename Driver,
  typename Timer>
seastar::future<> covered(Append& append, Driver drive, Timer& timer) {
    constexpr runtime::monotonic_duration poll{10'000'000};
    for (std::uint32_t polls = 0;; ++polls) {
        require(polls != 10'000, "the owner's groups never settled");
        local_append_test_access::sync_all(append);
        bool open = append.groups() != 0;
        if (!open)
            static_cast<void>(
              take(append.obligations([&open](const local_obligation& one) {
                  open = open || one.pending != 0;
              })));
        if (!open) co_return;
        co_await probe(drive, timer, Clock::now().checked_add(poll).value());
    }
}
// Waits until background work releases settled requests' charges, so a charge
// comparison starts from an idle owner.
template<
  runtime::monotonic_clock Clock,
  typename Append,
  typename Segment,
  typename Driver,
  typename Timer>
seastar::future<>
retired(Append& append, Segment& segment, Driver drive, Timer& timer) {
    co_await covered<Clock>(append, drive, timer);
    take(co_await drive.lifecycle(segment.digest_caught_up()));
}
// The data file of the fixture segment with this generation.
inline runtime::file_path
segment_path(const local_device_spec& spec, std::uint64_t generation) {
    return take(take(local_paths::make(spec.root))
                  .segment_file(
                    0,
                    {installation::segment().segment(),
                     model::segment_generation::make(generation).value()},
                    local_segment_file::data));
}
template<typename Backend, typename Driver>
seastar::future<std::string> read_segment(
  Backend& files,
  const local_device_spec& spec,
  std::uint64_t generation,
  Driver drive) {
    co_return co_await store_contract::read_all_bytes(
      files, segment_path(spec, generation), drive);
}

// One request becomes locally durable, published at its group's cut by
// whichever barrier came first. The segment's alignment differs from the WAL's
// to show each is used where it belongs.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> durable_append(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::uint64_t segment_alignment = 8192) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.segment_alignment = segment_alignment},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto empty = segments[0]->progress()->reserved;
          const auto wal_start = writer.progress()->reserved;
          const auto wire = child_wire(100);
          auto outcome = co_await client.settle(*targets[0], wire);
          const auto& receipt = durable(outcome);
          const auto& block = receipt.block.records;
          const auto& cut = receipt.boundary;
          // Whichever barrier came first published it.
          require(
            receipt.placement == local_append_placement::wal
              && (receipt.wal || receipt.segment)
              && (!receipt.wal
                  || receipt.wal->boundary().cursor().position()
                       > wal_start.position())
              && (!receipt.segment
                  || receipt.segment->boundary().end() == cut.end())
              && take(append.reported(*targets[0])) == reported_at(spec, cut),
            "the receipt or the reported prefix does not cover the request");
          co_await covered<Clock>(append, drive, timer);
          require(
            block.bytes().begin() == empty.bytes
              && block.physical().begin() == empty.physical && cut.footer()
              && cut.footer()->begin() == block.bytes().end()
              && cut.end().blocks == 1 && cut.end().footers == 1
              && segments[0]->progress()->durable == cut.end(),
            "request was not written at the frozen block with its footer");
          require(
            writer.progress()->durable.position() > wal_start.position(),
            "the WAL barrier does not cover the request's PREPARE");
          require(
            receipt.batch.context.logical_span().begin()
              == model::range_logical_end{100},
            "result lost the original logical span");
          const auto incarnation = writer.prepared_head()->incarnation;
          const auto stored = co_await read_wal(
            files, spec, incarnation, drive);
          const auto expected = prepare_at(
            wire,
            incarnation,
            wal_start.position().value(),
            1,
            receipt.block,
            segment_alignment);
          require(
            stored.substr(wal_start.position().value(), expected.size())
              == expected,
            "PREPARE differs from the independent envelope at its final "
            "target");
          const auto data = co_await read_segment(files, spec, 1, drive);
          const auto placed = block_at(
            wire, 1, receipt.block, segment_alignment);
          require(
            data.substr(block.bytes().begin().value(), placed.size()) == placed,
            "segment block differs from the independent envelope");
      });
}

// A group forms when the WAL can take it: requests accepted while the only
// outstanding group is in flight form the next group together.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> occupancy_batching(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  bool deterministic) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto first = co_await client.accept(
            *targets[0], child_wire(100), "first request rejected");
          // Formation may yield before it takes the forming set: the next
          // requests must find the first group formed.
          co_await yield_until(
            [&append] { return append.forming() == 0; },
            "the first request's group never formed");
          std::vector<local_append_stages> later;
          for (std::uint64_t logical : {101U, 102U})
              later.push_back(
                co_await client.submit(*targets[0], child_wire(logical)));
          for (auto& stages : later)
              co_await client.accepted(stages, "later request rejected");
          const auto head = co_await client.durable(first);
          std::vector<local_append_outcome> tail;
          for (auto& stages : later)
              tail.push_back(
                co_await drive.lifecycle(std::move(stages.result)));
          const auto& second = durable(tail[0]);
          const auto& third = durable(tail[1]);
          co_await covered<Clock>(append, drive, timer);
          require(
            second.block.records.bytes().begin() == head.boundary.end().bytes
              && third.block.records.bytes().begin()
                   >= second.block.records.bytes().end()
              && segments[0]->progress()->durable.blocks == 3,
            "grouped requests lost order or position");
          if (deterministic)
              require(
                second.boundary == third.boundary
                  && third.block.records.bytes().begin()
                       == second.block.records.bytes().end()
                  && segments[0]->progress()->durable.footers == 2,
                "requests waiting on the in-flight group did not share a "
                "footer");
      });
}

// Members of one group across two segments keep each segment's acceptance order
// in the WAL; each segment freezes its own contiguous blocks and footer.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> multi_segment_group(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  bool deterministic) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .segments = 2},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto other = segments[1]->progress()->reserved;
          auto blocker = co_await client.accept(
            *targets[0], child_wire(100), "blocking request rejected");
          const std::array wires{
            child_wire(101), child_wire(100, 2), child_wire(102)};
          const std::array<std::uint32_t, 3> owners{0, 1, 0};
          // A segment's requests join in call order whatever their validation
          // costs.
          std::vector<local_append_stages> grouped;
          for (std::size_t i = 0; i != wires.size(); ++i)
              grouped.push_back(
                co_await client.submit(*targets[owners[i]], wires[i]));
          for (auto& stages : grouped)
              co_await client.accepted(stages, "grouped request rejected");
          const auto first = co_await client.durable(blocker);
          std::vector<local_append_outcome> results;
          for (auto& stages : grouped)
              results.push_back(
                co_await drive.lifecycle(std::move(stages.result)));
          const auto& a1 = durable(results[0]);
          const auto& b1 = durable(results[1]);
          const auto& a2 = durable(results[2]);
          co_await covered<Clock>(append, drive, timer);
          require(
            a1.block.records.bytes().begin() == first.boundary.end().bytes
              && a2.block.records.bytes().begin()
                   >= a1.block.records.bytes().end()
              && b1.block.records.bytes().begin() == other.bytes
              && b1.boundary.end().footers == 1
              && segments[1]->progress()->durable == b1.boundary.end(),
            "a segment's members lost their order or their place");
          if (deterministic)
              require(
                a1.boundary == a2.boundary
                  && a2.block.records.bytes().begin()
                       == a1.block.records.bytes().end(),
                "a segment's members did not freeze contiguously under one "
                "footer");
          // After the blocker's PREPARE: A1, B1 and A2 back to back within a
          // group, A1 before A2.
          const auto incarnation = writer.prepared_head()->incarnation;
          const auto stored = co_await read_wal(
            files, spec, incarnation, drive);
          const auto blocked = prepare_at(
            child_wire(100), incarnation, 8192, 1, first.block);
          auto at = 8192 + blocked.size();
          const std::array<const local_append_receipt*, 3> ordered{
            &a1, &b1, &a2};
          const std::array<std::uint64_t, 3> generations{1, 2, 1};
          const std::array data{
            co_await read_segment(files, spec, 1, drive),
            co_await read_segment(files, spec, 2, drive)};
          std::array<bool, 3> found{};
          for (std::size_t place = 0; place != 3; ++place) {
              const auto stamps = stamps_of(
                std::string_view{stored}.substr(at));
              std::optional<std::size_t> member;
              std::size_t size = 0;
              for (std::size_t i = 0; i != 3 && !member; ++i) {
                  if (found[i]) continue;
                  const auto expected = prepare_at(
                    wires[i],
                    incarnation,
                    at,
                    generations[i],
                    ordered[i]->block,
                    8192,
                    stamps);
                  if (stored.substr(at, expected.size()) != expected) continue;
                  member = i;
                  size = expected.size();
              }
              require(
                member.has_value(),
                "a WAL member lost its final target or is not the next "
                "PREPARE after the blocker");
              const auto i = *member;
              // The block made for it carries the same target stamp.
              const auto block_stamp = get(
                data[generations[i] - 1],
                ordered[i]->block.records.bytes().begin().value() + 32 + 128,
                8);
              require(
                (i != 2 || found[0])
                  && stamps.target_certified_end.value() == block_stamp
                  && stamps.wal_certified_end.value() <= at
                  && (place != 2 || stamps.ends_write)
                  && (!deterministic || stamps.ends_write == (place == 2)),
                "a segment's WAL members are out of call order or misstate "
                "their stamps");
              found[i] = true;
              at += size;
          }
      });
}

// A segment writer is attached only when made with its device's latch here
// (local_append::device_latch_of()); any other is refused (wrong_context) and
// left as it was.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> attach_takes_its_devices_latch(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    using segment_type = segment_writer<Backend, Owner, Clock>;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {},
      [&](auto& append, auto&, auto&, auto&, auto& work) -> seastar::future<> {
          const auto device = spec.owner.device();
          const auto made = [&](
                              std::uint64_t generation, device_latch_ptr latch)
            -> seastar::future<std::unique_ptr<segment_type>> {
              auto config = segment::configuration();
              config.retry_object
                = local_object_sequence::make(60 + generation).value();
              config.admission.working_bytes = byte_count{1_MiB};
              config.device_latch = std::move(latch);
              auto description = segment::descriptor();
              description.segment = context(generation);
              auto writer = take(
                segment_type::make_new(
                  files,
                  owner,
                  spec,
                  0,
                  description,
                  segment_origin(),
                  budget,
                  store_contract::zeros_lent(config, budget)));
              take(co_await drive.lifecycle(writer->create_new(work)));
              co_return writer;
          };
          const auto own = take(append.device_latch_of(device));
          const auto other = seastar::make_lw_shared<device_latch>();
          std::array<std::unique_ptr<segment_type>, 3> writers;
          runtime::first_failure failed;
          try {
              writers[0] = co_await made(2, {});
              writers[1] = co_await made(3, other);
              writers[2] = co_await made(4, own);
              // Each refused is left detached, and one attached is let go.
              const auto none = append.attach(*writers[0]);
              if (none) take(append.detach(*none));
              const auto foreign = append.attach(*writers[1]);
              if (foreign) take(append.detach(*foreign));
              require(
                !none && none.error().code() == errc::wrong_context && !foreign
                  && foreign.error().code() == errc::wrong_context
                  && !writers[0]->config().device_latch
                  && writers[1]->config().device_latch == other,
                "a segment writer made without its device's latch here was "
                "attached, or given another latch");
              const auto target = take(append.attach(*writers[2]));
              caller client{append, budget, work, drive};
              const auto outcome = co_await client.settle(
                target, child_wire(100, 4));
              static_cast<void>(durable(outcome));
              co_await covered<Clock>(append, drive, timer);
              take(append.detach(target));
          } catch (...) {
              failed.observe(std::current_exception());
          }
          for (auto& writer : writers)
              if (writer)
                  failed.observe(co_await drive.lifecycle(writer->close()));
          take(failed.outcome());
      });
}

// Rejections before acceptance leave no PREPARE, segment byte or charge.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> rejections_have_no_effect(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto segment_before = segments[0]->progress()->reserved;
          const auto wal_before = writer.progress()->reserved;
          const auto charged = budget.snapshot();
          {
              auto wrong = co_await client.request(child_wire(100));
              wrong.physical_begin = model::segment_relative_end{7};
              co_await client.refused(
                append.append(*targets[0], std::move(wrong), work),
                errc::wrong_context);
          }
          co_await client.refused(
            co_await client.submit(*targets[0], child_wire(105)),
            errc::wrong_context);
          {
              seastar::abort_source stop;
              stop.request_abort();
              codec::cooperative_work cancelled{
                codec::limits::defaults(), stop};
              auto input = co_await client.request(child_wire(100));
              co_await client.refused(
                append.append(*targets[0], std::move(input), cancelled),
                errc::aborted);
          }
          {
              auto config = codec::limits::defaults().config();
              config.max_buffer_fragments = item_count{4};
              seastar::abort_source stop;
              codec::cooperative_work narrow{
                codec::limits::make(config).value(), stop};
              auto input = co_await client.request(child_wire(100));
              co_await client.refused(
                append.append(*targets[0], std::move(input), narrow),
                errc::invalid_argument);
          }
          require(
            segments[0]->progress()->reserved == segment_before
              && writer.progress()->reserved == wal_before
              && uncharged(budget, charged) && !segments[0]->failure().failed()
              && append.forming() == 0,
            "a rejected request left positions, bytes or charges behind");
          auto outcome = co_await client.settle(*targets[0], child_wire(100));
          require(
            durable(outcome).block.records.bytes().begin()
              == segment_before.bytes,
            "rejections moved the next request's position");
          // An idle attachment detaches; its handle then names nothing.
          co_await covered<Clock>(append, drive, timer);
          const auto stale = *targets[0];
          take(append.detach(stale));
          targets[0] = take(append.attach(*segments[0]));
          require(!(*targets[0] == stale), "reattachment reused a handle");
          co_await client.refused(
            co_await client.submit(stale, child_wire(101)),
            errc::wrong_context);
      });
}

// WAL-side pressure after acceptance is found before any segment position
// freezes: the request completes not_written and the next is written with no
// hole.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> pressure_before_freeze(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto first = co_await client.accept(
            *targets[0], child_wire(100), "first request rejected");
          const auto head = co_await client.durable(first);
          co_await retired<Clock>(append, *segments[0], drive, timer);
          auto formation = co_await local_append_test_access::hold_formation(
            append);
          auto waiting = co_await client.accept(
            *targets[0], child_wire(101), "forming request rejected");
          // Fill the budget below the WAL admission's execution allowance.
          std::vector<workload_reservation> squeeze;
          auto amount = budget.limits().bytes.value();
          while (amount >= 65536 && squeeze.size() != 16) {
              auto held = budget.try_reserve(byte_count{amount});
              if (held)
                  squeeze.push_back(std::move(*held));
              else
                  amount /= 2;
          }
          require(
            !budget.try_reserve(writer.child_limits().execution_bytes),
            "fixture could not create WAL-side pressure");
          formation.return_all();
          auto pressured = co_await drive.lifecycle(std::move(waiting.result));
          require(
            pressured.status == local_append_status::not_written
              && pressured.failure.error()
              && pressured.failure.error()->code() == errc::queue_full
              && !segments[0]->failure().failed()
              && segments[0]->progress()->reserved == head.boundary.end(),
            "WAL pressure after acceptance froze or fenced the segment");
          squeeze.clear();
          auto next = co_await client.settle(*targets[0], child_wire(101));
          require(
            durable(next).block.records.bytes().begin()
              == head.boundary.end().bytes,
            "pressure left a hole or fenced later appends");
      });
}

// A decode allowance is reserved only for a batch that decodes: one validated
// under looser limits is refused at preparation when the room is short.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> decode_allowance_only_for_decodes(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .policy = narrow_limits()},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          // The segment group's decode allowance, as the fixture sets it,
          // and the room left: less than it and the WAL child's.
          constexpr byte_count segment_decode{1_MiB};
          constexpr byte_count room{1536_KiB};
          require(
            writer.child_limits().working_bytes > room,
            "the fixture's WAL child decode allowance fits the room");
          auto fitting = co_await client.request(child_wire(100));
          auto loose = co_await looser_request(
            child_wire(101), budget, work.policy());
          const auto used = budget.snapshot().bytes;
          const auto overhead = take(budget.reservation_charge(byte_count{}));
          std::optional<workload_reservation> squeeze{take(budget.try_reserve(
            byte_count{
              budget.limits().bytes.value() - used - room.value()
              - overhead.value()}))};
          require(
            !budget.try_reserve(writer.child_limits().working_bytes)
              && !budget.try_reserve(room),
            "fixture left room for a decode allowance");
          auto formation = co_await local_append_test_access::hold_formation(
            append);
          const auto before = budget.snapshot().bytes;
          auto stages = append.append(*targets[0], std::move(fitting), work);
          co_await client.accepted(
            stages, "a request that needs no decode took a decode allowance");
          require(
            budget.snapshot().bytes - before < segment_decode.value(),
            "the segment group's preparation took a decode allowance");
          formation.return_all();
          const auto first = co_await client.durable(stages);
          co_await retired<Clock>(append, *segments[0], drive, timer);
          co_await client.refused(
            append.append(*targets[0], std::move(loose), work),
            errc::queue_full);
          squeeze.reset();
          auto decoded = co_await looser_request(
            child_wire(101), budget, work.policy());
          auto next = co_await settle(
            append.append(*targets[0], std::move(decoded), work), drive);
          require(
            durable(next).block.records.bytes().begin()
              == first.boundary.end().bytes,
            "a batch that decodes was not appended after the first");
      });
}

// A group that fits only a fresh WAL file rotates before positions freeze.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> rotation_before_freeze(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.wal_capacity = byte_count{24_KiB}},
      [&](
        auto& append,
        auto& writer,
        auto& segments,
        auto& targets,
        auto& work,
        auto& control) -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto initial = writer.progress()->reserved.incarnation();
          std::optional<local_append_receipt> last;
          for (std::uint64_t logical = 100; logical != 104; ++logical) {
              auto outcome = co_await client.settle(
                *targets[0], child_wire(logical));
              const auto& receipt = durable(outcome);
              if (last)
                  require(
                    receipt.block.records.bytes().begin()
                      == last->boundary.end().bytes,
                    "rotation left a segment hole");
              last = receipt;
          }
          co_await covered<Clock>(append, drive, timer);
          require(
            writer.statistics().rotations != 0
              && !segments[0]->failure().failed()
              && segments[0]->progress()->durable.blocks == 4,
            "a full WAL file did not rotate before freezing");
          // The file left behind holds no open obligation.
          const auto current = writer.progress()->reserved.incarnation();
          require(
            !(current == initial) && append.reclaimable(initial)
              && !append.reclaimable(current),
            "WAL reclamation ignored the file's state");
          // With every group durable, nothing still names the rotated file's
          // end.
          const auto snapshot = obligations(append).second;
          require(
            snapshot.obligations == 0
              && snapshot.discharged == writer.progress()->reserved
              && snapshot.wal_durable == writer.progress()->durable
              && snapshot.wal_durable.incarnation() == current,
            "the discharged prefix stayed in a rotated WAL file");
          // The segment's newest durable footer is the last group's.
          const auto newest = newest_footers(append);
          const auto& cut = last->boundary;
          require(
            newest.size() == 1 && newest[0].device == spec.owner.device()
              && newest[0].history == cut.history()
              && newest[0].covered == cut.covered()
              && newest[0].footer == *cut.footer()
              && newest[0].footer.end()
                   == segments[0]->progress()->durable.bytes,
            "the newest durable footer was not the last group's");

          // A rotation refused for pressure is retried, never latched; the
          // request that needs the next WAL file is refused with no effect.
          seastar::promise<runtime::result<void>> proceed;
          std::array<
            std::optional<seastar::future<local_publication_outcome>>,
            1 + maximum_control_waiters>
            edits;
          edits[0].emplace(control.update(
            [](local_shard_control&) -> runtime::result<void> { return {}; },
            [&proceed](const auto&, const auto&, auto&) {
                return proceed.get_future();
            },
            work));
          for (std::size_t i = 1; i != edits.size(); ++i)
              edits[i].emplace(control.update(
                [](local_shard_control&) -> runtime::result<void> {
                    return {};
                },
                work));
          runtime::first_failure failed;
          std::uint64_t logical = 104;
          try {
              require(
                control.waiting() == maximum_control_waiters,
                "control edits did not wait their turn");
              std::optional<local_append_outcome> refused;
              for (; logical != 112 && !refused; ++logical) {
                  auto outcome = co_await client.settle(
                    *targets[0], child_wire(logical));
                  if (outcome.status == local_append_status::durable)
                      last = *outcome.receipt;
                  else
                      refused.emplace(std::move(outcome));
              }
              require(
                refused && refused->status == local_append_status::not_written
                  && refused->failure.error()
                  && refused->failure.error()->code() == errc::queue_full
                  && !append.failure().failed() && !writer.failure().failed()
                  && !append.storage_failure(),
                "a rotation refused for pressure failed the append owner");
          } catch (...) {
              failed.observe(std::current_exception());
          }
          proceed.set_value(runtime::result<void>{});
          for (auto& edit : edits) {
              try {
                  auto done = co_await drive.lifecycle(std::move(*edit));
                  failed.observe(done.failure.outcome());
              } catch (...) {
                  failed.observe(std::current_exception());
              }
              edit.reset();
          }
          take(failed.outcome());
          // With the control free again the same rotation resumes in a new WAL
          // file.
          const auto rotations = writer.statistics().rotations;
          auto resumed = co_await client.settle(
            *targets[0], child_wire(logical - 1));
          const auto& receipt = durable(resumed);
          require(
            receipt.block.records.bytes().begin() == last->boundary.end().bytes
              && writer.statistics().rotations == rotations + 1
              && !append.failure().failed(),
            "a rotation refused for pressure did not resume");
      });
}

// Close stops acceptance and makes every accepted request durable in its
// segment.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> close_drains_accepted(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  placement_profile profile = {}) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .placement = profile.placement, .hold = profile.hold},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          std::vector<local_append_stages> pending;
          pending.push_back(
            co_await client.submit(*targets[0], child_wire(100)));
          pending.push_back(
            co_await client.submit(
              *targets[0], valued_wire(101, large_value), large_width));
          for (auto& stages : pending)
              co_await client.accepted(stages, "request rejected before close");
          auto closing = append.close();
          auto late = co_await client.submit(*targets[0], child_wire(102));
          const auto refused = co_await drive.lifecycle(
            std::move(late.accepted));
          take(co_await drive.lifecycle(std::move(closing)));
          for (auto& stages : pending)
              static_cast<void>(co_await client.durable(stages));
          static_cast<void>(co_await drive.lifecycle(std::move(late.result)));
          require(
            !refused.accepted() && refused.failure.error()
              && refused.failure.error()->code() == errc::closed
              && segments[0]->progress()->durable.blocks == 2
              && append.statistics().held_runs == 0,
            "close accepted new work or did not drain accepted requests");
      });
}

// One attachment's admission closes while its requests are in flight: the wait
// ends once what was accepted is durable in its segment, and later requests are
// rejected as closed.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> quiesce_drains_one_attachment(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  placement_profile profile = {}) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .placement = profile.placement,
       .hold = profile.hold},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          std::vector<local_append_stages> pending;
          pending.push_back(
            co_await client.submit(*targets[0], child_wire(100)));
          pending.push_back(
            co_await client.submit(
              *targets[0], valued_wire(101, large_value), large_width));
          for (auto& stages : pending)
              co_await client.accepted(
                stages, "request rejected before its attachment was quiesced");
          auto quiet = append.quiesce(*targets[0]);
          auto joined = append.quiesce(*targets[0]);
          auto late = co_await client.submit(*targets[0], child_wire(102));
          const auto refused = co_await drive.lifecycle(
            std::move(late.accepted));
          const auto meanwhile = co_await client.settle(
            *targets[1], child_wire(100, 2));
          take(co_await drive.lifecycle(std::move(quiet)));
          // Idle, so both accepted requests are behind their barriers.
          const auto drained = segments[0]->progress()->durable.blocks;
          take(co_await drive.lifecycle(std::move(joined)));
          const auto detached = take(append.detach(*targets[0]));
          const auto stale = co_await drive.lifecycle(
            append.quiesce(*targets[0]));
          for (auto& stages : pending)
              static_cast<void>(co_await client.durable(stages));
          static_cast<void>(co_await drive.lifecycle(std::move(late.result)));
          const auto afterwards = co_await client.settle(
            *targets[1], child_wire(101, 2));
          static_cast<void>(durable(meanwhile));
          static_cast<void>(durable(afterwards));
          require(
            drained == 2 && detached.boundary && detached.retry.facts() == 2,
            "the wait ended before what was accepted was durable, or the "
            "attachment did not detach whole");
          require(
            !refused.accepted() && refused.failure.error()
              && refused.failure.error()->code() == errc::closed && !stale
              && stale.error().code() == errc::wrong_context,
            "a quiesced attachment took a request, or a stale one was "
            "waited for");
      });
}

// Groups submitted while a segment's barrier runs are covered together by its
// next barrier, each keeping its own footer.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> barrier_coalescing(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 3, .placement = byte_count{0}},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          // Each request forms its own group before the next arrives.
          std::vector<local_append_stages> staged;
          for (std::uint64_t logical : {100U, 101U, 102U})
              staged.push_back(
                co_await client.accept(
                  *targets[0], child_wire(logical), "request rejected"));
          std::vector<local_append_outcome> outcomes;
          for (auto& stages : staged)
              outcomes.push_back(
                co_await drive.lifecycle(std::move(stages.result)));
          const auto& first = durable(outcomes[0]);
          const auto& second = durable(outcomes[1]);
          const auto& third = durable(outcomes[2]);
          require(
            first.segment && second.segment && third.segment && !first.wal
              && !second.wal && !third.wal
              && second.block.records.bytes().begin()
                   == first.boundary.end().bytes
              && third.block.records.bytes().begin()
                   > second.block.records.bytes().end()
              && first.segment->boundary() == first.boundary
              && second.segment->boundary() == third.segment->boundary()
              && third.segment->boundary() == third.boundary
              && !(second.boundary == third.boundary)
              && third.boundary.end().blocks == 3
              && third.boundary.end().footers == 3
              && segments[0]->progress()->durable == third.boundary.end(),
            "groups submitted during a barrier were not covered by one "
            "barrier");
      });
}

// One WAL group across two segments whose second segment's barrier flush fails:
// the first segment's members stay durable, the failed one's is durable by its
// WAL barrier alone and its obligation stays pinned. One device's failure ends
// no receipt on another.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> independent_segment_outcomes(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  const local_device_spec& data) {
    std::vector<local_storage_failure> failures;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .fenced = 2,
       .failures = &failures,
       .on = {nullptr, &data},
       .zeros_ahead = false},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto blocker = co_await client.accept(
            *targets[0], child_wire(100), "blocking request rejected");
          // A1 and B1 form one group behind the blocker.
          auto a1 = co_await client.submit(*targets[0], child_wire(101));
          auto b1 = co_await client.submit(*targets[1], child_wire(100, 2));
          for (auto* stages : {&a1, &b1})
              co_await client.accepted(*stages, "grouped request rejected");
          const auto head = co_await client.durable(blocker);
          const auto kept = co_await drive.lifecycle(std::move(a1.result));
          const auto logged = co_await drive.lifecycle(std::move(b1.result));
          const auto& a = durable(kept);
          require(
            a.block.records.bytes().begin() == head.boundary.end().bytes
              && (a.wal || a.segment) && !segments[0]->failure().failed(),
            "a failed segment revoked another segment's durable member");
          co_await covered<Clock>(append, drive, timer);
          const auto& b = durable(logged);
          require(
            b.wal && !b.segment && segments[1]->failure().failed(),
            "a member whose WAL barrier passed was not durable by it alone");
          // The failure is sticky for that segment only.
          const auto later = co_await client.settle(
            *targets[0], child_wire(102));
          require(
            durable(later).block.records.bytes().begin()
              == a.boundary.end().bytes,
            "the healthy segment did not continue after the failure");
          auto refused = co_await client.submit(
            *targets[1], child_wire(101, 2));
          const auto decision = co_await drive.lifecycle(
            std::move(refused.accepted));
          const auto outcome = co_await drive.lifecycle(
            std::move(refused.result));
          require(
            !decision.accepted()
              && outcome.status == local_append_status::not_written,
            "the fenced segment accepted a later request");
          // The failed segment's reported prefix ends at what it published.
          const auto* published = take(append.completed_retries(*targets[1]));
          require(
            published->facts() == 1
              && published->find(completed_fact(b).id()) == completed_fact(b)
              && take(append.reported(*targets[1]))
                   == reported_at(data, b.boundary),
            "a failed segment's facts do not end at its reported prefix");
          const auto& failed = append.storage_failure();
          require(
            failures.size() == 1 && failed
              && failures[0].path == local_storage_path::segment
              && failures[0].segment == context(2)
              && told_detail(failures[0])
                   == runtime::file_failure_detail::device_io
              && failed->failure.error()
              && failed->failure.error()->code() == errc::io_failure,
            "the segment failure was not reported once and classified");
          // Only the failed segment group keeps the WAL file obligated.
          co_await covered<Clock>(append, drive, timer);
          const auto [open, obligated] = obligations(append);
          const auto file = writer.progress()->reserved.incarnation();
          const auto blocked = prepare_at(
            child_wire(100), file, 8192, 1, head.block);
          require(
            open.size() == 1 && obligated.obligations == 1
              && open[0].segment == context(2) && open[0].wal == file
              && open[0].pending == 0 && open[0].pinned == 1
              && obligated.discharged.incarnation() == file
              && obligated.discharged.position().value()
                   == (8192 + blocked.size() + 8191) / 8192 * 8192
              && !append.reclaimable(file),
            "the failed segment group's obligation was not pinned");
      });
}

// Ending the caller's interest only detaches it: before acceptance an ended
// source refuses with no effect; after it the append continues.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> interest_ends_without_cancelling(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  bool deterministic) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          hand_deadlines<Clock> wheel;
          const auto empty = segments[0]->progress()->reserved;
          const auto charged = budget.snapshot();
          const auto rejected = [&](
                                  local_append_interest_stages stages,
                                  errc code) -> seastar::future<> {
              auto accepted = co_await drive.lifecycle(
                std::move(stages.accepted));
              auto outcome = co_await drive.lifecycle(std::move(stages.result));
              require(
                !accepted.accepted() && accepted.failure.error()
                  && accepted.failure.error()->code() == code && outcome
                  && outcome->status == local_append_status::not_written,
                "an ended interest was accepted");
          };
          {
              seastar::abort_source gone;
              gone.request_abort();
              co_await rejected(
                append.append(
                  *targets[0],
                  co_await client.request(child_wire(100)),
                  work,
                  gone),
                errc::aborted);
          }
          {
              case_deadline passed;
              passed.deadline.arm(wheel.deadlines(), Clock::now());
              co_await wheel.expire(drive, timer, passed.deadline);
              co_await rejected(
                append.append(
                  *targets[0],
                  co_await client.request(child_wire(100)),
                  work,
                  passed.deadline.source()),
                errc::timed_out);
          }
          require(
            segments[0]->progress()->reserved == empty
              && uncharged(budget, charged),
            "a rejected interest left positions or charges behind");
          seastar::abort_source waiting;
          auto watched = append.append(
            *targets[0],
            co_await client.request(child_wire(100)),
            work,
            waiting);
          co_await client.accepted(watched, "watched request rejected");
          waiting.request_abort();
          const auto ended = co_await drive.lifecycle(
            std::move(watched.result));
          if (deterministic || !ended)
              require(
                !ended && ended.error().code() == errc::aborted,
                "an aborted interest did not end with aborted");
          else
              static_cast<void>(durable(*ended));
          // Accepted, then its result dropped.
          static_cast<void>(co_await client.accept(
            *targets[0], child_wire(101), "dropped request rejected"));
          const auto next = co_await client.settle(
            *targets[0], child_wire(102));
          const auto& receipt = durable(next);
          co_await covered<Clock>(append, drive, timer);
          require(
            receipt.batch.context.logical_span().begin()
                == model::range_logical_end{102}
              && receipt.block.records.bytes().begin() > empty.bytes
              && segments[0]->progress()->durable.blocks == 3
              && !segments[0]->failure().failed(),
            "an ended interest cancelled its append");
      });
}

// A deadline expired after acceptance ends the caller's interest with
// timed_out; the append still becomes durable.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> deadline_detaches_waiter(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          hand_deadlines<Clock> wheel;
          case_deadline armed;
          {
              const auto held
                = co_await local_append_test_access::hold_formation(append);
              armed.deadline.arm(
                wheel.deadlines(),
                Clock::now()
                  .checked_add(runtime::monotonic_duration{1'000'000})
                  .value());
              auto timed = append.append(
                *targets[0],
                co_await client.request(child_wire(100)),
                work,
                armed.deadline.source());
              co_await client.accepted(timed, "timed request rejected");
              co_await wheel.expire(drive, timer, armed.deadline);
              const auto ended = co_await drive.lifecycle(
                std::move(timed.result));
              require(
                !ended && ended.error().code() == errc::timed_out,
                "the deadline did not end the caller's interest");
          }
          const auto next = co_await client.settle(
            *targets[0], child_wire(101));
          co_await covered<Clock>(append, drive, timer);
          require(
            durable(next).batch.context.logical_span().begin()
                == model::range_logical_end{101}
              && segments[0]->progress()->durable.blocks == 2,
            "a timed-out waiter cancelled its append");
      });
}

// The caller's source ends every wait before the request joins: a request
// waiting for its segment's order, its freeze or room in its forming set is
// refused at once with no effect.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> abort_ends_freeze_and_room_waits(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .wal_capacity = byte_count{64_KiB}},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          hand_deadlines<Clock> wheel;
          const auto waiting = [&] {
              return local_append_test_access::frozen_waiters(
                       append, *targets[0])
                     == 1;
          };
          const auto refused = [&](
                                 local_append_interest_stages& stages,
                                 errc code) -> seastar::future<> {
              co_await yield_until(
                [&] { return stages.accepted.available(); },
                "an ended wait was not refused at once");
              auto decision = co_await std::move(stages.accepted);
              auto outcome = co_await drive.lifecycle(std::move(stages.result));
              require(
                !decision.accepted() && decision.failure.error()
                  && decision.failure.error()->code() == code && outcome
                  && outcome->status == local_append_status::not_written
                  && !outcome->receipt,
                "an ended wait was not refused with its source's end");
          };
          const auto empty = segments[0]->progress()->reserved;
          // While it waits for its segment's order.
          {
              const auto charged = budget.snapshot();
              const auto order = co_await local_append_test_access::hold_order(
                append, *targets[0]);
              case_deadline armed;
              armed.deadline.arm(
                wheel.deadlines(),
                Clock::now()
                  .checked_add(runtime::monotonic_duration{1'000'000})
                  .value());
              auto stages = append.append(
                *targets[0],
                co_await client.request(child_wire(100)),
                work,
                armed.deadline.source());
              co_await yield_until(
                [&] {
                    return local_append_test_access::order_waiters(
                             append, *targets[0])
                           == 1;
                },
                "a request did not wait for its segment's order");
              co_await wheel.expire(drive, timer, armed.deadline);
              co_await refused(stages, errc::timed_out);
              require(
                uncharged(budget, charged)
                  && local_append_test_access::order_waiters(
                       append, *targets[0])
                       == 0,
                "a request refused in its order left a charge or a waiter");
          }
          // While the segment freezes: a deadline, then a plain abort.
          {
              auto frozen = local_append_test_access::hold_freeze(
                append, *targets[0]);
              {
                  const auto charged = budget.snapshot();
                  case_deadline armed;
                  armed.deadline.arm(
                    wheel.deadlines(),
                    Clock::now()
                      .checked_add(runtime::monotonic_duration{1'000'000})
                      .value());
                  auto stages = append.append(
                    *targets[0],
                    co_await client.request(child_wire(100)),
                    work,
                    armed.deadline.source());
                  co_await yield_until(
                    waiting, "a request did not wait for its segment's freeze");
                  co_await wheel.expire(drive, timer, armed.deadline);
                  co_await refused(stages, errc::timed_out);
                  require(
                    uncharged(budget, charged)
                      && local_append_test_access::frozen_waiters(
                           append, *targets[0])
                           == 0,
                    "a request refused in a freeze left a charge or a "
                    "waiter");
              }
              {
                  seastar::abort_source stopped;
                  auto stages = append.append(
                    *targets[0],
                    co_await client.request(child_wire(100)),
                    work,
                    stopped);
                  co_await yield_until(
                    waiting, "a request did not wait for its segment's freeze");
                  stopped.request_abort();
                  co_await refused(stages, errc::aborted);
              }
          }
          require(
            segments[0]->progress()->reserved == empty,
            "a request refused in a freeze moved its segment's end");
          // While its forming set has no room.
          std::vector<local_append_stages> offered;
          {
              const auto held
                = co_await local_append_test_access::hold_formation(append);
              for (std::uint64_t logical = 100; logical != 107; ++logical) {
                  offered.push_back(
                    co_await client.submit(
                      *targets[0], valued_wire(logical, 7'000), large_width));
                  co_await client.accepted(
                    offered.back(), "a request of the first group was refused");
              }
              const auto charged = budget.snapshot();
              case_deadline armed;
              armed.deadline.arm(
                wheel.deadlines(),
                Clock::now()
                  .checked_add(runtime::monotonic_duration{1'000'000})
                  .value());
              auto stages = append.append(
                *targets[0],
                co_await client.request(valued_wire(107, 7'000), large_width),
                work,
                armed.deadline.source());
              co_await yield_until(
                waiting, "a request did not wait for room in its group");
              co_await wheel.expire(drive, timer, armed.deadline);
              co_await refused(stages, errc::timed_out);
              require(
                uncharged(budget, charged)
                  && segments[0]->progress()->reserved == empty,
                "a request refused for room left a charge or moved its end");
          }
          offered.push_back(
            co_await client.submit(
              *targets[0], valued_wire(107, 7'000), large_width));
          co_await client.accepted(
            offered.back(), "the request after a refused one was refused");
          std::vector<local_append_receipt> receipts;
          for (auto& stages : offered)
              receipts.push_back(co_await client.durable(stages));
          for (std::size_t i = 0; i != receipts.size(); ++i)
              require(
                receipts[i].batch.context.logical_span().begin()
                    == model::range_logical_end{100 + i}
                  && (i == 0 || follows(receipts[i - 1], receipts[i])),
                "a refused request took a place");
          require(
            !(receipts[7].boundary == receipts[6].boundary),
            "the request after a refused one joined the full group");
      });
}

// Nothing is armed per append under a caller's source: once warm an observed
// acceptance allocates what an unobserved one does.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> observed_wait_allocates_nothing(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .segments = 2},
      [&](auto& append, auto&, auto&, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          hand_deadlines<Clock> wheel;
          constexpr std::size_t rounds = 9;
          std::array<case_deadline, rounds> deadlines;
          std::vector<local_append_request> plain_requests, observed_requests;
          for (std::uint64_t logical = 100; logical != 100 + rounds;
               ++logical) {
              plain_requests.push_back(
                co_await client.request(child_wire(logical, 1)));
              observed_requests.push_back(
                co_await client.request(child_wire(logical, 2)));
          }
          std::vector<local_append_stages> plain;
          std::vector<local_append_interest_stages> observed;
          plain.reserve(rounds);
          observed.reserve(rounds);
          std::array<std::uint64_t, rounds> plain_counts{}, observed_counts{};
          const auto sleeps = [&] {
              if constexpr (requires { timer.statistics(); })
                  return timer.statistics().accepted;
              else
                  return timer.pending_waits();
          };
          // Only Seastar's allocator counts allocations.
          constexpr bool counted =
#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
            true;
#else
            false;
#endif
          const auto mallocs = [] {
#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
              return seastar::memory::stats().mallocs();
#else
              return std::uint64_t{0};
#endif
          };
          {
              const auto held
                = co_await local_append_test_access::hold_formation(append);
              const auto slept = sleeps();
              for (std::size_t round = 0; round != rounds; ++round) {
                  deadlines[round].deadline.arm(
                    wheel.deadlines(),
                    Clock::now()
                      .checked_add(
                        runtime::monotonic_duration{
                          round + 1 == rounds
                            ? std::uint64_t{1'000'000}
                            : std::uint64_t{3'600'000'000'000}})
                      .value());
                  auto before = mallocs();
                  plain.push_back(append.append(
                    *targets[0], std::move(plain_requests[round]), work));
                  const auto unobserved = co_await std::move(
                    plain.back().accepted);
                  plain_counts[round] = mallocs() - before;
                  before = mallocs();
                  observed.push_back(append.append(
                    *targets[1],
                    std::move(observed_requests[round]),
                    work,
                    deadlines[round].deadline.source()));
                  const auto watched = co_await std::move(
                    observed.back().accepted);
                  observed_counts[round] = mallocs() - before;
                  require(
                    unobserved.accepted() && watched.accepted(),
                    "an append under a held formation was refused");
              }
              require(
                sleeps() == slept,
                "an observed append started a timer-service sleep");
              // The first round warms the path; the fewest of each kind is what
              // an acceptance itself allocates.
              const auto fewest = [](const auto& counts) {
                  return *std::min_element(counts.begin() + 1, counts.end());
              };
              require(
                !counted || fewest(observed_counts) == fewest(plain_counts),
                "an observed append's wait allocated");
              // The last deadline expires while the formation is held.
              auto& last = deadlines[rounds - 1].deadline;
              for (unsigned rung = 0; !last.source().abort_requested();
                   ++rung) {
                  const auto due = wheel.deadlines().alarm().armed();
                  require(
                    due.has_value() && rung != 64, "no deadline came due");
                  co_await probe(drive, timer, *due);
                  // The expiry ends the wait within the ring.
                  const auto before = mallocs();
                  wheel.deadlines().alarm().ring();
                  const auto rung_allocations = mallocs() - before;
                  if (!last.source().abort_requested()) continue;
                  const auto ended = co_await std::move(observed.back().result);
                  require(
                    (!counted || rung_allocations == 0) && !ended
                      && ended.error().code() == errc::timed_out,
                    "the end of an observed append's wait allocated");
              }
          }
          for (auto& stages : plain)
              static_cast<void>(co_await client.durable(stages));
          for (std::size_t round = 0; round + 1 != rounds; ++round) {
              auto outcome = co_await drive.lifecycle(
                std::move(observed[round].result));
              require(outcome.has_value(), "an observed append failed");
              static_cast<void>(durable(*outcome));
          }
      });
}

// Completed facts are derived, never supplied: each durable batch becomes its
// stream's newest fact, and a stream keeps its last R.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> completed_retry_facts(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const std::uint32_t depth = segments[0]->retry_depth();
          const auto count = depth + 2;
          std::vector<completed_retry> published;
          published.reserve(count);
          std::optional<local_append_receipt> newest;
          for (std::uint32_t i = 0; i != count; ++i) {
              const auto outcome = co_await client.settle(
                *targets[0], child_wire(100 + i));
              newest = durable(outcome);
              published.push_back(completed_fact(*newest));
              const auto* derived = take(append.completed_retries(*targets[0]));
              const auto& fact = published.back();
              require(
                derived->prefixes() == 1
                  && derived->facts() == std::min(i + 1, depth)
                  && derived->find(fact.id()) == fact
                  && derived->last(retry_prefix::of(fact.id())) == fact,
                "a published batch is not its stream's newest fact");
          }
          const auto* derived = take(append.completed_retries(*targets[0]));
          for (std::uint32_t i = 0; i != count; ++i)
              require(
                derived->find(published[i].id()).has_value()
                  == (i >= count - depth),
                "a stream did not keep exactly its last R facts");
          require(
            segments[0]->progress()->reserved.retry_entries == depth,
            "a stream's batches reserved seal entries past its depth");
          co_await covered<Clock>(append, drive, timer);
          auto detached = take(append.detach(*targets[0]));
          // The attachment's newest durable footer leaves with it.
          const auto& last = newest->boundary;
          require(
            detached.boundary
              && detached.boundary->device == spec.owner.device()
              && detached.boundary->history == last.history()
              && detached.boundary->covered == last.covered()
              && detached.boundary->footer == *last.footer(),
            "detach lost the attachment's newest durable footer");
          auto summary = take(
            co_await drive.lifecycle(
              retry_summary_builder::seal(std::move(detached.retry), work)));
          const auto slice = take(
            co_await drive.lifecycle(summary.read(0, depth, work)));
          require(
            summary.completed() == depth
              && std::equal(
                slice.begin(),
                slice.end(),
                published.end() - static_cast<std::ptrdiff_t>(depth),
                published.end()),
            "the summary did not hold the stream's last R facts in order");
          const auto sealed = co_await drive.lifecycle(
            segments[0]->seal(std::move(summary), depth, work));
          require(
            !sealed.failure.failed() && sealed.retry,
            "the segment did not seal with its derived facts");
      });
}

// A segment holds ⌊65,536 / R⌋ streams; the next new stream is refused before
// anything is written or charged, and its segment is told to roll.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> stream_limit_rolls(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr std::uint8_t depth = 32;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .wal_capacity = byte_count{16_MiB},
       .retry_depth = depth},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          std::uint32_t refusals = 0;
          segment_roll_reasons reasons;
          take(
            segments[0]->observe_roll(
              segment_roll_observer{
                [](runtime::monotonic_time) noexcept {},
                [&](segment_roll_reasons why) noexcept {
                    ++refusals;
                    reasons = why;
                }}));
          caller client{append, budget, work, drive};
          const auto limit = retry_summary_builder::prefix_limit(depth);
          // Each request a stream of its own, in bursts the WAL takes as few
          // groups.
          constexpr std::uint32_t burst = 16;
          std::vector<local_append_stages> staged;
          staged.reserve(burst);
          for (std::uint32_t i = 0; i != limit; ++i) {
              staged.push_back(
                co_await client.submit(
                  *targets[0], child_wire(100 + i, 1, i + 1)));
              if (staged.size() != burst && i + 1 != limit) continue;
              for (auto& stages : staged)
                  static_cast<void>(
                    durable(co_await settle(std::move(stages), drive)));
              staged.clear();
          }
          co_await covered<Clock>(append, drive, timer);
          const auto segment_before = segments[0]->progress()->reserved;
          const auto wal_before = writer.progress()->reserved;
          const auto charged = budget.snapshot();
          const auto* derived = take(append.completed_retries(*targets[0]));
          require(
            derived->prefixes() == limit && derived->facts() == limit
              && segment_before.retry_entries == limit && refusals == 0,
            "a segment did not take as many streams as its depth allows");
          auto beyond = co_await client.submit(
            *targets[0], child_wire(100 + limit, 1, limit + 1));
          const auto decision = co_await drive.lifecycle(
            std::move(beyond.accepted));
          const auto outcome = co_await drive.lifecycle(
            std::move(beyond.result));
          require(
            !decision.accepted() && !decision.failure.failed()
              && decision.capacity == segment_capacity_decision::roll_required
              && outcome.status == local_append_status::not_written
              && !outcome.receipt && refusals == 1
              && reasons
                   == segment_roll_reasons{segment_roll_reason::retry_state},
            "a stream past the segment's limit was not refused for its "
            "retry state");
          require(
            segments[0]->progress()->reserved == segment_before
              && writer.progress()->reserved == wal_before
              && uncharged(budget, charged)
              && take(append.completed_retries(*targets[0]))->prefixes()
                   == limit,
            "a refused stream left positions, charges or a prefix behind");
          // Its logical position is still free for a held stream.
          const auto kept = co_await client.settle(
            *targets[0], child_wire(100 + limit, 1, 1));
          const auto* after = take(append.completed_retries(*targets[0]));
          require(
            after->facts() == limit + 1
              && after->find(completed_fact(durable(kept)).id())
                   == completed_fact(durable(kept)),
            "a stream the segment holds stopped appending at the limit");
      });
}

// Each WAL file's open obligations toward each segment: open while a group's
// segment barrier is pending, gone once every group is segment-durable.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> obligations_track_segments(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  bool ordered) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .segments = 2},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto start = writer.progress()->reserved;
          const auto file = start.incarnation();
          auto blocker = co_await client.accept(
            *targets[0], child_wire(100), "blocking request rejected");
          auto a1 = co_await client.submit(*targets[0], child_wire(101));
          auto b1 = co_await client.submit(*targets[1], child_wire(100, 2));
          for (auto* stages : {&a1, &b1})
              co_await client.accepted(*stages, "grouped request rejected");
          if (ordered) {
              // Only the blocker's group reached the WAL so far.
              const auto [early, during] = obligations(append);
              require(
                early.size() == 1 && early[0].wal == file
                  && early[0].segment == context(1) && early[0].pending == 1
                  && early[0].pinned == 0 && during.discharged == start,
                "an in-flight group's obligation was not open");
              // No barrier has covered a group yet: nothing to pin.
              require(
                newest_footers(append).empty(),
                "a footer was reported before its barrier");
          }
          require(
            !append.reclaimable(file), "the WAL's head file was called free");
          for (auto* stages : {&blocker, &a1, &b1})
              static_cast<void>(co_await client.durable(*stages));
          // Published by a WAL barrier, a group stays open until its segment's.
          co_await covered<Clock>(append, drive, timer);
          const auto [late, after] = obligations(append);
          require(
            late.empty() && after.obligations == 0
              && after.discharged == writer.progress()->reserved
              && after.wal_durable == writer.progress()->durable,
            "segment-durable groups left obligations open");
          // Each attachment reports its own newest durable footer.
          const auto newest = newest_footers(append);
          require(newest.size() == 2, "an attachment's footer is missing");
          for (std::uint32_t i = 0; i != 2; ++i)
              require(
                newest[i].history.segment == context(i + 1)
                  && newest[i].device == spec.owner.device()
                  && newest[i].footer.end()
                       == segments[i]->progress()->durable.bytes,
                "a reported footer is not its segment's durable end");
      });
}

// The environment's stop notification closes admission without failing
// accepted work, which drains through close.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> shutdown_stops_admission(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          seastar::abort_source environment;
          take(append.bind_shutdown(environment));
          auto accepted = co_await client.accept(
            *targets[0], child_wire(100), "request rejected before shutdown");
          environment.request_abort();
          auto late = co_await client.submit(*targets[0], child_wire(101));
          const auto refused = co_await drive.lifecycle(
            std::move(late.accepted));
          const auto unwritten = co_await drive.lifecycle(
            std::move(late.result));
          static_cast<void>(co_await client.durable(accepted));
          co_await covered<Clock>(append, drive, timer);
          seastar::abort_source again;
          require(
            !refused.accepted() && refused.failure.error()
              && refused.failure.error()->code() == errc::closed
              && unwritten.status == local_append_status::not_written
              && segments[0]->progress()->durable.blocks == 1
              && !append.bind_shutdown(again),
            "shutdown accepted new work or failed accepted work");
      });
}

inline constexpr runtime::monotonic_duration half_second{500'000'000};

// Runs operation with native preemption suppressed, so the call's synchronous
// path (acceptance, then formation up to the group's task) completes inside it.
template<typename Func>
auto uninterrupted(Func operation) {
    seastar::internal::preemption_monitor quiet{};
    const auto* previous = seastar::internal::get_need_preempt_var();
    auto restore = seastar::defer([previous] noexcept {
        seastar::internal::set_need_preempt_var(previous);
    });
    seastar::internal::set_need_preempt_var(&quiet);
    return operation();
}

// Each placement waits for one barrier: a WAL-placed request for its WAL
// barrier, a segment-placed one for its segment's, writing nothing to the WAL.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> barrier_order(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  bool segment_placed) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .placement = segment_placed
                      ? byte_count{0}
                      : byte_count{std::numeric_limits<std::uint64_t>::max()},
       .zeros_ahead = false},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto start = writer.progress()->reserved;
          auto stages = co_await client.accept(
            *targets[0], child_wire(100), "request rejected");
          co_await probe(
            drive, timer, Clock::now().checked_add(half_second).value());
          const auto [open, snapshot] = obligations(append);
          const auto wal = *writer.progress();
          require(
            stages.result.available(),
            "the barrier the placement waits for did not publish the request");
          const auto outcome = co_await drive.lifecycle(
            std::move(stages.result));
          const auto& receipt = durable(outcome);
          if (segment_placed)
              require(
                receipt.placement == local_append_placement::segment
                  && receipt.segment && !receipt.wal
                  && segments[0]->progress()->durable.blocks == 1
                  && wal.reserved == start && wal.durable == start
                  && open.empty() && snapshot.discharged == start,
                "a segment-placed request waited for the WAL or wrote to it");
          else
              require(
                receipt.placement == local_append_placement::wal && receipt.wal
                  && !receipt.segment
                  && segments[0]->progress()->durable.blocks == 0
                  && wal.durable == wal.reserved && !(wal.durable == start)
                  && open.size() == 1 && open[0].pending == 1
                  && snapshot.discharged == start,
                "a WAL-placed request was not published by its WAL barrier, "
                "or its obligation closed with no barrier of its segment");
          co_await covered<Clock>(append, drive, timer);
          require(
            segments[0]->progress()->durable.blocks == 1
              && obligations(append).first.empty(),
            "a sync did not cover the published request");
      });
}

// A slow segment does not hold back another segment's request.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> reordered_completions(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .placement = byte_count{0},
       .zeros_ahead = false},
      [&](auto& append, auto&, auto&, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto a1 = co_await client.submit(*targets[0], child_wire(100));
          auto b1 = co_await client.submit(*targets[1], child_wire(100, 2));
          for (auto* stages : {&a1, &b1})
              co_await client.accepted(*stages, "request rejected");
          co_await probe(
            drive, timer, Clock::now().checked_add(half_second).value());
          require(
            b1.result.available() && !a1.result.available(),
            "a slow segment held back another segment's result");
          static_cast<void>(co_await client.durable(b1));
          static_cast<void>(co_await client.durable(a1));
      });
}

// The WAL flush fails after the request's PREPARE took effect. With the segment
// on its own device the segment barrier rescues the request; on the WAL's
// device one device is one failure domain, so the request is uncertain and its
// obligation kept.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> wal_failure_after_segment(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  byte_count hold = {},
  const local_device_spec* data = nullptr) {
    std::vector<local_storage_failure> failures;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .failures = &failures,
       .tolerate_close = tolerated_close::device_io,
       .hold = hold,
       .on = {data, data}},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto stages = co_await client.accept(
            *targets[0], child_wire(100), "request rejected");
          const auto outcome = co_await drive.lifecycle(
            std::move(stages.result));
          co_await covered<Clock>(append, drive, timer);
          const auto open = obligations(append).first;
          require(
            !failures.empty() && failures[0].path == local_storage_path::wal
              && told_detail(failures[0])
                   == runtime::file_failure_detail::device_io,
            "the WAL failure was not reported first and classified");
          if (data) {
              const auto& receipt = durable(outcome);
              require(
                receipt.segment && !receipt.wal
                  && segments[0]->progress()->durable.blocks == 1
                  && open.empty(),
                "the segment barrier did not rescue a request whose WAL "
                "flush failed, or kept its obligation");
              require(
                failures.size() == 1, "the WAL failure was not reported once");
          } else {
              require(
                outcome.status == local_append_status::uncertain
                  && segments[0]->failure().failed() && !open.empty(),
                "a segment on the device whose WAL flush failed stood in for "
                "the WAL, or let go of the request's obligation");
              require(
                failures.size() == 2
                  && failures[1].path == local_storage_path::segment
                  && failures[1].segment == context(1)
                  && failures[1].device == spec.owner.device()
                  && told_detail(failures[1])
                       == runtime::file_failure_detail::device_io,
                "a segment failed with its device's WAL was not reported "
                "once, with the WAL's cause");
          }
          const auto later = co_await drive.lifecycle(
            (co_await client.submit(*targets[0], child_wire(101))).result);
          require(
            later.status == local_append_status::not_written
              && append.failure().failed(),
            "a failed WAL accepted later work or left the owner unlatched");
      });
}

// A WAL window extension fails for the device after a segment write on the same
// device was issued: that segment's later barrier gives no receipt, since one
// device is one failure domain.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> segment_receipt_after_wal_failure(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Found found) {
    std::vector<local_storage_failure> failures;
    auto wal = wal_writer_contract::configuration();
    wal.preallocation_bytes = byte_count{128_KiB};
    wal.preallocation_extension_bytes = byte_count{64_KiB};
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .failures = &failures,
       .tolerate_close = tolerated_close::device_io,
       .placement = middle_placement,
       .wal = wal},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto head = writer.prepared_head();
          require(head.has_value(), "the WAL has no head");
          static_cast<void>(found(segment_path(spec, 2)));
          auto later = co_await client.submit(
            *targets[1], valued_wire(100, large_value, 2), large_width);
          co_await client.accepted(
            later, "the second segment's request was rejected");
          for (std::uint64_t logical = 100;; ++logical) {
              const auto placed = co_await client.settle(
                *targets[0], valued_wire(logical, 16'000), large_width);
              require(
                placed.status == local_append_status::durable && placed.receipt
                  && placed.receipt->placement == local_append_placement::wal,
                "a request below the threshold was not placed in the WAL");
              // The extension runs to its end before the next request.
              co_await probe(
                drive, timer, Clock::now().checked_add(half_second).value());
              if (
                writer.failure().failed()
                || writer.statistics().extensions != 0)
                  break;
              require(logical != 116, "the WAL never extended its window");
          }
          if (!found(wal_path(spec, head->incarnation))) co_return;
          require(
            writer.failure().failed() && !append.failure().failed()
              && !later.result.available(),
            "the WAL's extension did not fail while no group waited on it "
            "and the second segment's request was in flight");
          const auto told = failures.size();
          const auto settled = co_await drive.lifecycle(
            std::move(later.result));
          require(
            settled.status != local_append_status::durable && !settled.receipt,
            "a segment on the device whose WAL failed gave a receipt after "
            "the failure");
          require(
            segments[1]->failure().failed() && failures.size() == told + 1
              && failures.back().path == local_storage_path::segment
              && failures.back().segment == context(2)
              && failures.back().device == spec.owner.device()
              && told_detail(failures.back())
                   == runtime::file_failure_detail::device_io,
            "a segment whose receipt was withheld was not told failed with "
            "the device's cause");
      });
}

// A seal's directory sync fails for the device: a later barrier of another
// segment on that device gives no receipt.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> segment_receipt_after_publication_failure(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Found found) {
    std::vector<local_storage_failure> failures;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .fenced = 1,
       .failures = &failures,
       .tolerate_close = tolerated_close::device_io,
       .placement = middle_placement},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto first = co_await client.accept(
            *targets[0],
            valued_wire(100, large_value),
            "the first segment's request was rejected",
            large_width);
          static_cast<void>(co_await client.durable(first));
          co_await covered<Clock>(append, drive, timer);
          auto detached = take(append.detach(*targets[0]));
          auto summary = take(
            co_await drive.lifecycle(
              retry_summary_builder::seal(std::move(detached.retry), work)));
          const auto completed = summary.completed();
          const auto directory = take(
            take(local_paths::make(spec.root))
              .segment(
                0,
                {installation::segment().segment(),
                 model::segment_generation::make(1).value()}));
          const bool failing = found(directory);
          const auto sealed = co_await drive.lifecycle(
            segments[0]->seal(std::move(summary), completed, work));
          if (!failing) {
              require(
                !sealed.failure.failed() && sealed.retry,
                "the first segment did not seal");
              co_return;
          }
          const auto& why = sealed.failure.error();
          require(
            why
              && runtime::file_detail(*why)
                   == runtime::file_failure_detail::device_io,
            "a seal whose publication's sync failed for its device did not "
            "fail with its cause");
          const auto told = failures.size();
          const auto later = co_await client.settle(
            *targets[1], valued_wire(100, large_value, 2), large_width);
          require(
            later.status != local_append_status::durable && !later.receipt,
            "a segment barrier gave a receipt on the device whose "
            "publication's sync failed");
          require(
            segments[1]->failure().failed() && failures.size() == told + 1
              && failures.back().path == local_storage_path::segment
              && failures.back().segment == context(2)
              && told_detail(failures.back())
                   == runtime::file_failure_detail::device_io,
            "a segment whose receipt was withheld was not told failed with "
            "the device's cause");
      });
}

// Where a seal first meets its device's latch: before its retry bundle, or
// before its sealed publication's rename.
enum class latched_seal_step : std::uint8_t { bundle, publication };
// A segment seals while its device's latch holds a failure: the seal fails with
// the latch's failure and leaves the segment as published before. `step`
// chooses whether the latch is met before the retry bundle or before the sealed
// publication's rename.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> seal_withheld_on_latched_device(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  latched_seal_step step,
  Found found) {
    std::vector<local_storage_failure> failures;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 1,
       .fenced = 1,
       .failures = &failures,
       .tolerate_close = tolerated_close::device_io},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto& segment = *segments[0];
          const auto logged = co_await client.settle(
            *targets[0], child_wire(100));
          require(
            logged.status == local_append_status::durable && logged.receipt
              && logged.receipt->wal,
            "a request placed in the WAL was not durable by it");
          co_await covered<Clock>(append, drive, timer);
          const auto durable = segment.progress()->durable.bytes;
          const auto generation = segment.publication_generation();
          auto detached = take(append.detach(*targets[0]));
          auto summary = take(
            co_await drive.lifecycle(
              retry_summary_builder::seal(std::move(detached.retry), work)));
          const auto completed = summary.completed();
          const bool latching = found(segment_path(spec, 1));
          const auto failure = runtime::make_file_error(
            errc::io_failure, runtime::file_failure_detail::device_io);
          const auto latch = take(append.device_latch_of(spec.owner.device()));
          if (latching && step != latched_seal_step::publication)
              latch->observe(failure);
          auto sealing = segment.seal(std::move(summary), completed, work);
          if (latching && step == latched_seal_step::publication) {
              // Inside the sealed publication's delayed write.
              co_await probe(
                drive,
                timer,
                Clock::now()
                  .checked_add(runtime::monotonic_duration{15'000'000'000})
                  .value());
              require(
                !sealing.available(),
                "the seal did not wait in its sealed publication's write");
              latch->observe(failure);
          }
          const auto sealed = co_await drive.lifecycle(std::move(sealing));
          if (!latching) {
              require(
                !sealed.failure.failed() && sealed.retry,
                "the segment did not seal");
              co_return;
          }
          const auto& why = sealed.failure.error();
          require(
            why
              && runtime::file_detail(*why)
                   == runtime::file_failure_detail::device_io
              && !sealed.retry && !sealed.extent && segment.failure().failed()
              && segment.publication_generation() == generation,
            "a seal on a device whose latch holds a failure gave a sealed "
            "outcome or publication");
          const auto bundle = take(
            take(local_paths::make(spec.root))
              .object(
                0,
                {installation::segment().segment(),
                 model::segment_generation::make(1).value()},
                local_object_sequence::make(45).value()));
          const bool bundled = take(
            co_await drive.lifecycle(files.exists(bundle)));
          require(
            segment.progress()->durable.bytes == durable,
            "a seal on a latched device moved what is durable");
          switch (step) {
          case latched_seal_step::bundle:
              require(
                !bundled, "a seal on a latched device published its bundle");
              break;
          case latched_seal_step::publication:
              require(
                bundled,
                "a seal whose latch was set after its bundle did not publish "
                "the bundle");
              break;
          }
      });
}

// After a segment barrier fails on the WAL's device, a WAL barrier there proves
// nothing; a request placed in the WAL for a segment on another device is
// durable by that segment's barrier.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> wal_receipt_after_segment_failure(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  const local_device_spec& data,
  Found found) {
    std::vector<local_storage_failure> failures;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .failures = &failures,
       .tolerate_close = tolerated_close::device_io,
       .placement = middle_placement,
       .on = {nullptr, &data},
       .zeros_ahead = false},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          if (!found(segment_path(spec, 1))) co_return;
          const auto lost = co_await client.settle(
            *targets[0], valued_wire(100, large_value), large_width);
          require(
            lost.status != local_append_status::durable
              && segments[0]->failure().failed(),
            "a segment whose barrier flush failed for its device was "
            "acknowledged");
          const auto later = co_await client.settle(
            *targets[1], child_wire(100, 2));
          require(
            !later.receipt || !later.receipt->wal,
            "the WAL gave a receipt on the device whose segment flush "
            "failed");
          require(
            later.status == local_append_status::durable && later.receipt
              && later.receipt->segment,
            "a request placed in the WAL for a segment on a device of its "
            "own was not made durable by that segment's barrier once the "
            "WAL's device failed");
          const auto& why = writer.failure().error();
          require(
            why
              && runtime::file_detail(*why)
                   == runtime::file_failure_detail::device_io,
            "the WAL on the device whose segment flush failed did not fail "
            "with the device's cause");
      });
}

// A segment barrier failure on a data device ends nothing on the WAL's device.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> device_failure_kept_to_its_device(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  const local_device_spec& data,
  Found found) {
    std::vector<local_storage_failure> failures;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .failures = &failures,
       .tolerate_close = tolerated_close::device_io,
       .placement = middle_placement,
       .on = {nullptr, &data},
       .zeros_ahead = false},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          if (!found(segment_path(data, 2))) co_return;
          const auto lost = co_await client.settle(
            *targets[1], valued_wire(100, large_value, 2), large_width);
          require(
            lost.status != local_append_status::durable
              && segments[1]->failure().failed(),
            "a segment whose barrier flush failed for its device was "
            "acknowledged");
          const auto logged = co_await client.settle(
            *targets[0], child_wire(100));
          require(
            logged.status == local_append_status::durable && logged.receipt
              && logged.receipt->wal && !writer.failure().failed(),
            "a device failure on a data device withheld the WAL's receipt "
            "on another device");
          const auto placed = co_await client.settle(
            *targets[0], valued_wire(101, large_value), large_width);
          require(
            placed.status == local_append_status::durable && placed.receipt
              && placed.receipt->placement == local_append_placement::segment
              && placed.receipt->segment && !segments[0]->failure().failed(),
            "a device failure on a data device withheld a segment's receipt "
            "on another device");
      });
}

// A segment's barrier flush fails, then the WAL's: each failure is reported,
// the first stays the owner's, and each request keeps one durable place.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> every_failure_reported(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  const local_device_spec& data,
  const local_device_spec& second) {
    std::vector<local_storage_failure> failures;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .failures = &failures,
       .tolerate_close = tolerated_close::device_io,
       .on = {&data, &second},
       .zeros_ahead = false},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto logged = co_await client.accept(
            *targets[1], child_wire(100, 2), "request rejected");
          const auto first = co_await drive.lifecycle(std::move(logged.result));
          co_await covered<Clock>(append, drive, timer);
          require(
            durable(first).wal && !durable(first).segment
              && segments[1]->failure().failed() && failures.size() == 1
              && failures[0].path == local_storage_path::segment
              && failures[0].segment == context(2),
            "the segment failure was not reported");
          // Its sync failed after publication: only the WAL holds what was
          // reported.
          require(
            failures[0].reported
              && *failures[0].reported
                   == reported_at(second, durable(first).boundary)
              && newest_footers(append).size() == 0,
            "a failed sync's report did not carry the reported prefix past "
            "the durable footer");
          auto later = co_await client.accept(
            *targets[0],
            child_wire(100),
            "a healthy segment refused a request");
          const auto second = co_await drive.lifecycle(std::move(later.result));
          co_await covered<Clock>(append, drive, timer);
          require(
            durable(second).segment && !durable(second).wal
              && failures.size() == 2
              && failures[1].path == local_storage_path::wal
              && told_detail(failures[1])
                   == runtime::file_failure_detail::device_io
              && append.storage_failure()
              && append.storage_failure()->path == local_storage_path::segment,
            "a WAL failure after a segment failure was not reported");
      });
}

// Which file's flush the history lets complete before the device crashes.
enum class survival_history : std::uint8_t {
    both,
    wal_only,
    footer_only,
    neither,
    // The WAL flush takes effect but its completion is lost.
    lost_wal_completion,
};
// In the WAL, written at once or held in its segment's run, or in its segment
// alone.
enum class survival_placement : std::uint8_t { wal, held, segment };

// One request and a crash: its first barrier to complete publishes it durable,
// and with none complete it is not published; surviving bytes never make it
// successful. A second crash changes nothing durable.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> crash_history(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  survival_history history,
  survival_placement placed = survival_placement::wal) {
    const bool logged = placed != survival_placement::segment;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .fenced = 1,
       .tolerate_close = tolerated_close::any,
       .placement = logged
                      ? byte_count{std::numeric_limits<std::uint64_t>::max()}
                      : byte_count{0},
       .hold = placed == survival_placement::held ? byte_count{64_KiB}
                                                  : byte_count{},
       .zeros_ahead = false},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          const auto wal_start = writer.progress()->reserved;
          const auto data_start
            = segments[0]->progress()->reserved.bytes.value();
          const auto incarnation = writer.prepared_head()->incarnation;
          const bool wal_flushed
            = logged
              && (history == survival_history::both || history == survival_history::wal_only || history == survival_history::lost_wal_completion);
          const bool segment_flushed
            = history == survival_history::both
              || history == survival_history::footer_only
              || history == survival_history::lost_wal_completion;
          const bool published = wal_flushed || segment_flushed;
          caller client{append, budget, work, drive};
          auto stages = co_await client.accept(
            *targets[0], child_wire(100), "request rejected");
          auto draining = append.quiesce(*targets[0]);
          std::optional<local_append_outcome> outcome;
          if (history == survival_history::both) {
              outcome.emplace(
                co_await drive.lifecycle(std::move(stages.result)));
              co_await covered<Clock>(append, drive, timer);
          } else {
              co_await probe(
                drive, timer, Clock::now().checked_add(half_second).value());
              require(
                stages.result.available() == published,
                "a request was published with no barrier complete, or not "
                "by the first to complete");
              if (published)
                  outcome.emplace(
                    co_await drive.lifecycle(std::move(stages.result)));
          }
          require(
            logged || writer.progress()->reserved == wal_start,
            "a request placed in its segment reached the WAL");
          // What the request wrote; the crash keeps only what was flushed.
          const auto wal_written = co_await read_wal(
            files, spec, incarnation, drive);
          const auto data_written = co_await read_segment(
            files, spec, 1, drive);
          take(co_await drive.lifecycle(files.crash()));
          if (!outcome)
              outcome.emplace(
                co_await drive.lifecycle(std::move(stages.result)));
          // The device is read as a start would find it.
          files.power_on();
          const auto wal_image = co_await read_wal(
            files, spec, incarnation, drive);
          const auto data_image = co_await read_segment(files, spec, 1, drive);
          const auto survived = [](
                                  const std::string& image,
                                  const std::string& written,
                                  std::uint64_t begin,
                                  std::uint64_t end) {
              return begin < end && end <= written.size() && image.size() >= end
                     && image.compare(
                          begin, end - begin, written, begin, end - begin)
                          == 0;
          };
          const auto at = wal_start.position().value();
          const bool prepare = logged
                               && survived(
                                 wal_image, wal_written, at, at + 8192);
          const bool block = survived(
            data_image, data_written, data_start, data_written.size());
          require(
            prepare == wal_flushed && block == segment_flushed,
            "the crash image does not follow the flushes that took effect");
          require(
            (outcome->status == local_append_status::durable) == published
              && (!published || prepare || block),
            "surviving bytes made a request successful, or a durable "
            "request lost them");
          require(
            !outcome->receipt
              || (outcome->receipt->placement == local_append_placement::wal)
                   == logged,
            "a request was published with another placement than its own");
          require(
            take(append.completed_retries(*targets[0]))->facts()
              == (published ? 1U : 0U),
            "a request that was not published durable left a fact");
          take(co_await drive.lifecycle(files.crash()));
          files.power_on();
          require(
            co_await read_wal(files, spec, incarnation, drive) == wal_image
              && co_await read_segment(files, spec, 1, drive) == data_image,
            "a second crash changed the durable image");
          // The crash may fail the barrier the quiesce waited for.
          static_cast<void>(co_await drive.lifecycle(std::move(draining)));
      });
}

// Many concurrent requests across two segments: every one becomes durable, and
// each segment's blocks, cuts and receipts follow call order.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> concurrent_pipeline(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  placement_profile profile = {}) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.segments = 2, .placement = profile.placement, .hold = profile.hold},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          constexpr std::uint32_t requests = 24;
          constexpr std::uint32_t window = 12;
          std::vector<local_append_stages> staged;
          staged.reserve(requests);
          std::vector<local_append_outcome> outcomes;
          outcomes.reserve(requests);
          caller client{append, budget, work, drive};
          for (std::uint32_t i = 0; i != requests; ++i) {
              if (i >= window)
                  outcomes.push_back(
                    co_await settle(std::move(staged[i - window]), drive));
              const auto logical = std::uint64_t{100} + i / 2;
              staged.push_back(
                co_await client.submit(
                  *targets[i % 2],
                  i % 5 == 4 ? valued_wire(logical, large_value, 1 + i % 2)
                             : child_wire(logical, 1 + i % 2),
                  large_width));
          }
          for (std::uint32_t i = requests - window; i != requests; ++i)
              outcomes.push_back(co_await settle(std::move(staged[i]), drive));
          for (std::uint32_t i = 0; i != requests; ++i) {
              const auto& receipt = durable(outcomes[i]);
              require(
                receipt.batch.context.logical_span().begin().value()
                  == 100 + i / 2,
                "a request lost its logical position");
              if (i < 2) continue;
              const auto& previous = *outcomes[i - 2].receipt;
              require(
                receipt.block.records.bytes().begin()
                    >= previous.block.records.bytes().end()
                  && receipt.boundary.end().bytes
                       >= previous.boundary.end().bytes
                  && (!receipt.wal || !previous.wal
                      || receipt.wal->boundary().cursor().position()
                           >= previous.wal->boundary().cursor().position()),
                "concurrent requests lost call order");
          }
          co_await covered<Clock>(append, drive, timer);
          require(
            segments[0]->progress()->durable.blocks == requests / 2
              && segments[1]->progress()->durable.blocks == requests / 2,
            "concurrent requests were not all written");
      });
}

// Close waits for accepted requests behind a slow WAL flush, and every one
// becomes durable.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> close_during_slow_flush(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          std::vector<local_append_stages> pending;
          for (std::uint64_t logical = 100; logical != 104; ++logical)
              pending.push_back(
                co_await client.submit(*targets[0], child_wire(logical)));
          for (auto& stages : pending)
              co_await client.accepted(stages, "request rejected before close");
          take(co_await drive.lifecycle(append.close()));
          for (auto& stages : pending)
              static_cast<void>(co_await client.durable(stages));
          require(
            segments[0]->progress()->durable.blocks == 4,
            "close did not wait for requests blocked on a slow flush");
      });
}

#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION) && !defined(SEASTAR_DEBUG)
// One allocation failure at the at-th allocation of a request's synchronous
// path: a rejected request has no effect, an accepted one settles. Returns
// whether the cut was reached.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<bool> acceptance_allocation_cut(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::size_t at) {
    bool injected = false;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1},
      [&](
        auto& append,
        auto&,
        auto& segments,
        auto& targets,
        auto& work) -> seastar::
                      future<> {
                          caller client{append, budget, work, drive};
                          const auto empty = segments[0]->progress()->reserved;
                          auto input = co_await client.request(child_wire(100));
                          auto& injector
                            = seastar::memory::local_failure_injector();
                          auto cancel = seastar::defer(
                            [&injector] noexcept { injector.cancel(); });
                          auto stages = uninterrupted([&] {
                              injector.fail_after(at);
                              auto output = append.append(
                                *targets[0], std::move(input), work);
                              injected = injector.failed();
                              injector.cancel();
                              return output;
                          });
                          const auto decision = co_await drive.lifecycle(
                            std::move(stages.accepted));
                          const auto outcome = co_await drive.lifecycle(
                            std::move(stages.result));
                          const bool written = outcome.status
                                               == local_append_status::durable;
                          if (decision.accepted())
                              require(
                                written
                                  || outcome.status
                                       == local_append_status::not_written,
                                "an accepted request did not settle");
                          else
                              require(
                                outcome.status
                                    == local_append_status::not_written
                                  && segments[0]->progress()->reserved == empty,
                                "a rejected request left an effect");
                          const auto next = co_await client.settle(
                            *targets[0], child_wire(written ? 101 : 100));
                          require(
            durable(next).block.records.bytes().begin()
              == (written ? outcome.receipt->boundary.end().bytes
                          : empty.bytes),
            "an allocation failure left a hole or stopped the owner");
                      });
    co_return injected;
}
#endif

// Stop after a group's positions are admitted but before the WAL accepts it:
// the frozen group is dropped unwritten and the segment fenced.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> wal_stops_before_acceptance(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
#if !defined(SEASTAR_DEBUG)
    // Native debug mode preempts at every await: no synchronous window there.
    seastar::abort_source wal_stop;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .fenced = 1,
       .tolerate_close = tolerated_close::any,
       .wal_shutdown = &wal_stop},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto wal_start = writer.progress()->reserved;
          auto input = co_await client.request(child_wire(100));
          // Acceptance and formation complete; the group's task has not run.
          auto stages = uninterrupted(
            [&] { return append.append(*targets[0], std::move(input), work); });
          require(
            append.groups() == 1 && append.forming() == 0,
            "the request did not form its group synchronously");
          wal_stop.request_abort();
          const auto decision = co_await drive.lifecycle(
            std::move(stages.accepted));
          const auto outcome = co_await drive.lifecycle(
            std::move(stages.result));
          require(
            decision.accepted()
              && outcome.status == local_append_status::not_written
              && outcome.failure.error()
              && outcome.failure.error()->code() == errc::closed
              && writer.progress()->reserved == wal_start
              && segments[0]->failure().failed(),
            "a WAL stop before acceptance left a PREPARE or claimed success");
          const auto later = co_await drive.lifecycle(
            (co_await client.submit(*targets[0], child_wire(100))).result);
          require(
            later.status == local_append_status::not_written,
            "the owner accepted work after its WAL stopped");
      });
#else
    static_cast<void>(files);
    static_cast<void>(owner);
    static_cast<void>(spec);
    static_cast<void>(budget);
    static_cast<void>(drive);
    static_cast<void>(timer);
    co_return;
#endif
}

#if !defined(SEASTAR_DEBUG)
// Close right after a request forms its group, before its task froze anything,
// publishes it and runs its barrier.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> close_before_group_runs(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto input = co_await client.request(child_wire(100));
          auto stages = uninterrupted(
            [&] { return append.append(*targets[0], std::move(input), work); });
          require(
            append.groups() == 1 && append.forming() == 0,
            "the request did not form its group synchronously");
          auto closing = append.close();
          take(co_await drive.lifecycle(std::move(closing)));
          co_await client.accepted(stages, "request rejected");
          static_cast<void>(co_await client.durable(stages));
          require(
            segments[0]->progress()->durable.blocks == 1,
            "close dropped a formed group");
      });
}
#endif

// A normal append rejects sparse, relocated and wrongly routed children with no
// effect.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> identity_and_rejections(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto input = co_await client.request(child_wire(100));
          const auto identity
            = std::get<encoded_assigned_batch>(input.batch).info();
          const auto first = co_await settle(
            append.append(*targets[0], std::move(input), work), drive);
          const auto& head = durable(first);
          require(
            head.batch == identity
              && head.block.records.logical()
                   == identity.context.logical_span(),
            "a durable result lost the batch's original identity");
          co_await retired<Clock>(append, *segments[0], drive, timer);
          const auto reserved = segments[0]->progress()->reserved;
          const auto charged = budget.snapshot();
          // Sparse data, even at its original placement.
          co_await client.refused(
            co_await client.submit(*targets[0], assigned_wire(false, 32, true)),
            errc::invalid_argument);
          // Bound to another generation: a relocation needs an installer.
          co_await client.refused(
            co_await client.submit(*targets[0], child_wire(101, 2)),
            errc::wrong_context);
          // A routing epoch the child was not bound under.
          auto rerouted = co_await client.request(child_wire(101));
          rerouted.routing_epoch = model::range_routing_epoch::make(2).value();
          co_await client.refused(
            append.append(*targets[0], std::move(rerouted), work),
            errc::wrong_context);
          require(
            segments[0]->progress()->reserved == reserved
              && uncharged(budget, charged) && !segments[0]->failure().failed(),
            "a rejected child left positions, charges or a fence behind");
          const auto next = co_await client.settle(
            *targets[0], child_wire(101));
          require(
            durable(next).block.records.bytes().begin()
              == head.boundary.end().bytes,
            "rejections moved the next request's position");
      });
}

// A request that would take its segment's forming members past one WAL group
// waits for a formation; nothing is refused, and call order holds.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> full_group_starts_next(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .wal_capacity = byte_count{64_KiB}},
      [&](auto& append, auto&, auto&, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          std::vector<local_append_stages> offered;
          {
              const auto held
                = co_await local_append_test_access::hold_formation(append);
              for (std::uint64_t logical = 100; logical != 110; ++logical)
                  offered.push_back(
                    co_await client.submit(
                      *targets[0], valued_wire(logical, 7'000), large_width));
              // An acceptance may yield before it joins: seven are seen forming
              // first.
              for (std::size_t i = 0; i != 7; ++i)
                  co_await client.accepted(
                    offered[i], "a request beside a full group was refused");
          }
          std::vector<local_append_receipt> receipts;
          for (std::size_t i = 0; i != offered.size(); ++i) {
              if (i >= 7)
                  co_await client.accepted(
                    offered[i], "a request beside a full group was refused");
              receipts.push_back(co_await client.durable(offered[i]));
          }
          for (std::size_t i = 1; i != receipts.size(); ++i)
              require(
                follows(receipts[i - 1], receipts[i]),
                "requests of consecutive groups lost call order");
          require(
            receipts[6].boundary == receipts[0].boundary
              && !(receipts[7].boundary == receipts[6].boundary),
            "the full group did not end at seven requests");
      });
}

// Acceptance order is per segment: one segment's waiting request does not hold
// back another's.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> segment_orders_independent(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .segments = 2, .wal_capacity = byte_count{64_KiB}},
      [&](auto& append, auto&, auto&, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          std::vector<local_append_stages> first;
          std::optional<local_append_stages> other;
          {
              const auto held
                = co_await local_append_test_access::hold_formation(append);
              // Seven fill the forming set; the eighth waits, holding the
              // order.
              for (std::uint64_t logical = 100; logical != 108; ++logical)
                  first.push_back(
                    co_await client.submit(
                      *targets[0], valued_wire(logical, 7'000), large_width));
              other.emplace(
                co_await client.submit(*targets[1], child_wire(100, 2)));
              co_await client.accepted(
                *other,
                "a request waited for another segment's acceptance order");
              require(
                !first.back().accepted.available(),
                "a request beside a full forming set was accepted before a "
                "formation took the set");
          }
          std::vector<local_append_receipt> receipts;
          for (auto& stages : first) {
              co_await client.accepted(
                stages, "a request beside a full group was refused");
              receipts.push_back(co_await client.durable(stages));
          }
          static_cast<void>(co_await client.durable(*other));
          for (std::size_t i = 1; i != receipts.size(); ++i)
              require(
                follows(receipts[i - 1], receipts[i]),
                "a segment's requests lost call order");
      });
}

// A slot is not attached again while a request of its detached attachment still
// holds its order.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> detached_order_holder(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          caller client{append, budget, work, drive};
          const auto stale = *targets[0];
          const auto slot = access::slot_of(stale);
          auto head = co_await access::hold_order(append, stale);
          take(append.detach(stale));
          constexpr runtime::monotonic_duration poll{10'000'000};
          for (std::uint32_t i = 0;
               i != 1000 && !access::loop_returned(append, slot);
               ++i)
              co_await probe(
                drive, timer, Clock::now().checked_add(poll).value());
          require(
            access::loop_returned(append, slot),
            "a detached attachment's barrier loop did not return");
          require(
            !access::slot_free(append, slot),
            "a slot whose order is held was free for an attach");
          targets[0] = take(append.attach(*segments[0]));
          require(
            access::slot_of(*targets[0]) != slot,
            "an attach remade the order a detached request still holds");
          static_cast<void>(
            durable(co_await client.settle(*targets[0], child_wire(100))));
          head.reset();
          require(
            access::slot_free(append, slot),
            "a slot stayed taken after its last order holder left");
          require(
            access::order_units(append, access::slot_of(*targets[0])) == 1,
            "an attachment's order has other than one unit when idle");
      });
}

// Admission units are taken in arrival order from the owner's queues, never
// from a budget; an aborted wait leaves every unit free.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> admission_units_in_order(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr std::uint32_t requests = 4;
    constexpr byte_count family{4_MiB};
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.requests = requests, .admission = family},
      [&](auto& append, auto&, auto&, auto&, auto&) -> seastar::future<> {
          using access = local_append_test_access;
          seastar::abort_source never;
          const auto above = co_await drive.lifecycle(
            append.admit(byte_count{family.value() + 1}, never));
          require(
            !above && above.error().code() == errc::resource_exhausted,
            "a charge above the family was not refused at once");
          std::optional<append_units> first{
            take(co_await drive.lifecycle(append.admit(family, never)))};
          // Each wait queued before the next is made.
          const auto queued = [&append](std::size_t count) {
              return yield_until(
                [&append, count] {
                    return access::admission_waiters(append) == count;
                },
                "an admission never queued for bytes");
          };
          auto second = append.admit(family, never);
          co_await queued(1);
          auto third = append.admit(byte_count{1}, never);
          co_await queued(2);
          seastar::abort_source given_up;
          auto fourth = append.admit(byte_count{1}, given_up);
          co_await queued(3);
          require(
            !second.available() && !third.available() && !fourth.available(),
            "a request took units the family did not have");
          // Nothing waits on the budget's semaphores.
          require(
            budget.try_reserve(byte_count{4_KiB}).has_value(),
            "an admission waiter kept the budget from admitting");
          given_up.request_abort();
          const auto aborted = co_await drive.lifecycle(std::move(fourth));
          require(
            !aborted && aborted.error().code() == errc::aborted,
            "an aborted admission did not end");
          first.reset();
          std::optional<append_units> granted{
            take(co_await drive.lifecycle(std::move(second)))};
          require(
            access::admission_free(append)
              == std::pair<std::size_t, std::size_t>{requests - 2, 0},
            "units were not granted in arrival order");
          granted.reset();
          static_cast<void>(take(co_await drive.lifecycle(std::move(third))));
          require(
            access::admission_free(append)
              == std::pair<std::size_t, std::size_t>{requests, family.value()},
            "an aborted or completed admission kept units");
          std::vector<append_units> each;
          for (std::uint32_t i = 0; i != requests; ++i)
              each.push_back(take(
                co_await drive.lifecycle(append.admit(byte_count{1}, never))));
          auto beyond = append.admit(byte_count{1}, never);
          for (std::uint32_t i = 0; i != 100; ++i)
              co_await seastar::yield();
          require(
            !beyond.available(),
            "a request was admitted beyond the request bound");
          each.pop_back();
          static_cast<void>(take(co_await drive.lifecycle(std::move(beyond))));
      });
}

// A request's units are returned when the last share of its backing is dropped,
// or at once when it is refused.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> admission_units_follow_backing(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr std::uint32_t requests = 4;
    constexpr byte_count family{4_MiB};
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.requests = requests, .admission = family},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          caller client{append, budget, work, drive};
          seastar::abort_source never;
          const auto all_free = std::pair<std::size_t, std::size_t>{
            requests, family.value()};
          auto short_of = co_await client.request(child_wire(100));
          const auto charge = take(
            append.request_charge(*targets[0], short_of));
          require(
            charge.value() > short_of.backing.bytes().value(),
            "a request charges no more than its backing");
          short_of.units = take(
            co_await drive.lifecycle(
              append.admit(byte_count{charge.value() - 1}, never)));
          co_await client.refused(
            append.append(*targets[0], std::move(short_of), work),
            errc::invalid_argument);
          require(
            access::admission_free(append) == all_free,
            "a refused request kept its units");
          auto held = co_await client.request(child_wire(100));
          held.units = take(
            co_await drive.lifecycle(append.admit(charge, never)));
          std::optional<workload_reservation> share{held.backing.share()};
          static_cast<void>(durable(
            co_await settle(
              append.append(*targets[0], std::move(held), work), drive)));
          co_await retired<Clock>(append, *segments[0], drive, timer);
          require(
            access::admission_free(append)
              == std::pair<
                std::size_t,
                std::size_t>{requests - 1, family.value() - charge.value()},
            "units were returned while a share of the backing lived");
          share.reset();
          constexpr runtime::monotonic_duration poll{10'000'000};
          for (std::uint32_t i = 0;
               i != 100 && access::admission_free(append) != all_free;
               ++i)
              co_await probe(
                drive, timer, Clock::now().checked_add(poll).value());
          require(
            access::admission_free(append) == all_free,
            "units outlived the last share of the backing");
      });
}

// A start refuses an admission family the budget cannot hold beside every
// role's reservations, summed, naming the limit and what it would need.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> admission_start_checked(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {},
      [&](
        auto& append, auto& writer, auto&, auto&, auto&) -> seastar::future<> {
          using append_type = std::remove_reference_t<decltype(append)>;
          auto& commit = local_append_test_access::commit(append);
          const auto limit = budget.limits().bytes.value();
          local_append_config config;
          config.maximum_segments = 4;
          config.maximum_requests = 2;
          config.writers.working_bytes = byte_count{1_MiB};
          const auto made = [&](std::uint64_t family) {
              config.admission_bytes = byte_count{family};
              return append_type::make(
                budget,
                commit,
                writer,
                config,
                seastar::make_lw_shared<device_latch>());
          };
          const auto closed = [&](auto owner) -> seastar::future<> {
              take(co_await drive.lifecycle(owner->close()));
          };
          const auto used = budget.snapshot().bytes;
          const auto refused = made(limit);
          require(
            !refused && refused.error().code() == errc::resource_exhausted,
            "a family above the budget was not refused");
          const auto need = named(
            refused.error(), runtime::operation_context_key::actual);
          require(
            named(refused.error(), runtime::operation_context_key::limit)
                == limit
              && need && *need > limit,
            "a refused family did not name the budget's limit and its need");
          const auto base = *need - limit;
          const auto largest = limit - base;
          auto held = made(largest);
          require(
            held.has_value(),
            "the largest family the budget holds was refused");
          co_await closed(std::move(*held));
          const auto over = made(largest + 1);
          require(
            !over && over.error().code() == errc::resource_exhausted,
            "a family one byte above what the budget holds was accepted");
          // Two requests more add one group charge of each role: a role left
          // out of the sum, or not counted per group, is seen.
          const auto writers = take(
            append_type::segment_type::group_charge(budget, config.writers));
          const auto wal = take(writer.group_charge());
          const auto committed = take(commit.group_charge());
          require(
            writers.value() != 0 && wal.value() != 0 && committed.value() != 0,
            "a role draws nothing for a group");
          const auto per_group = writers.value() + wal.value()
                                 + committed.value();
          require(
            base - used >= config.maximum_requests * per_group,
            "a start's need left out a role's group charges");
          const auto need_for = [&](std::uint32_t requests) {
              config.maximum_requests = requests;
              const auto refusal = made(limit);
              require(
                !refusal && refusal.error().code() == errc::resource_exhausted,
                "a family above the budget was not refused");
              const auto named_need = named(
                refusal.error(), runtime::operation_context_key::actual);
              require(named_need.has_value(), "a refusal named no need");
              return *named_need;
          };
          const auto two = need_for(2);
          const auto four = need_for(4);
          const auto added = four - two;
          std::printf(
            "two requests more add %" PRIu64 " bytes to a start's need; "
            "two groups of every role are %" PRIu64 " (writers %" PRIu64
            ", WAL %" PRIu64 ", commit %" PRIu64 ")\n",
            added,
            2 * per_group,
            writers.value(),
            wal.value(),
            committed.value());
          require(
            four > two && added >= 2 * per_group,
            "two requests more did not add two groups of every role's "
            "charges");
          for (const auto role : {writers, wal, committed})
              require(
                added - 2 * per_group < 2 * role.value(),
                "two requests more added as much as a role's two groups "
                "beside the roles' charges");
          config.maximum_requests = 32;
          const auto tasks = made(1_MiB);
          require(
            !tasks && tasks.error().code() == errc::resource_exhausted
              && named(tasks.error(), runtime::operation_context_key::limit)
                   == budget.limits().tasks,
            "a start whose budget lacks the task units was not refused");
      });
}

// Each segment's portion of a group is placed whole, by its size: the WAL is
// offered only small portions' members.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> placement_by_size(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  bool deterministic) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .segments = 2, .placement = middle_placement},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto other = segments[1]->progress()->reserved;
          const auto unfrozen = segments[0]->progress()->reserved;
          // A blocker holds the WAL, so the next three form one group.
          auto blocker = co_await client.accept(
            *targets[0], child_wire(100), "blocking request rejected");
          co_await yield_until(
            [&segments, &unfrozen] {
                return !(segments[0]->progress()->reserved == unfrozen);
            },
            "the blocking request's group never froze");
          const std::array wires{
            child_wire(101), valued_wire(100, large_value, 2), child_wire(102)};
          const std::array<std::uint32_t, 3> owners{0, 1, 0};
          std::vector<local_append_stages> grouped;
          for (std::size_t i = 0; i != wires.size(); ++i)
              grouped.push_back(
                co_await client.submit(
                  *targets[owners[i]], wires[i], large_width));
          for (auto& stages : grouped)
              co_await client.accepted(stages, "grouped request rejected");
          const auto first = co_await client.durable(blocker);
          std::vector<local_append_outcome> results;
          for (auto& stages : grouped)
              results.push_back(
                co_await drive.lifecycle(std::move(stages.result)));
          const auto& a1 = durable(results[0]);
          const auto& b1 = durable(results[1]);
          const auto& a2 = durable(results[2]);
          require(
            first.placement == local_append_placement::wal
              && a1.placement == local_append_placement::wal
              && a2.placement == local_append_placement::wal
              && b1.placement == local_append_placement::segment && !b1.wal
              && b1.segment && b1.block.records.bytes().begin() == other.bytes
              && b1.segment->boundary().end().bytes >= b1.boundary.end().bytes,
            "a group's portions were not placed by their size");
          co_await covered<Clock>(append, drive, timer);
          // After the blocker's PREPARE only A1 and A2; nothing names segment
          // 2.
          const auto incarnation = writer.prepared_head()->incarnation;
          const auto stored = co_await read_wal(
            files, spec, incarnation, drive);
          const auto blocked = prepare_at(
            child_wire(100), incarnation, 8192, 1, first.block);
          auto at = 8192 + blocked.size();
          const std::array<const local_append_receipt*, 2> logged{&a1, &a2};
          const std::array logged_wires{wires[0], wires[2]};
          for (std::size_t i = 0; i != logged.size(); ++i) {
              const auto stamps = stamps_of(
                std::string_view{stored}.substr(at));
              const auto expected = prepare_at(
                logged_wires[i],
                incarnation,
                at,
                1,
                logged[i]->block,
                8192,
                stamps);
              require(
                stored.substr(at, expected.size()) == expected
                  && (!deterministic || stamps.ends_write == (i == 1)),
                "the WAL did not hold exactly the small portion's members in "
                "acceptance order");
              at += expected.size();
          }
          if (deterministic)
              require(
                writer.progress()->reserved.position().value() == at,
                "the WAL holds more than the small portion's members");

          // A group of large portions only: nothing reaches the WAL.
          const auto groups = writer.statistics().accepted_groups;
          const auto reserved = writer.progress()->reserved;
          const auto large = co_await client.settle(
            *targets[1], valued_wire(101, large_value, 2), large_width);
          const auto& alone = durable(large);
          require(
            alone.placement == local_append_placement::segment && !alone.wal
              && alone.segment && writer.statistics().accepted_groups == groups
              && writer.progress()->reserved == reserved,
            "a group of large portions reached the WAL");

          // A mixed portion in one forming set is placed in its segment whole.
          auto holding = co_await client.accept(
            *targets[0], child_wire(103), "blocking request rejected");
          auto small = co_await client.submit(*targets[1], child_wire(102, 2));
          auto big = co_await client.submit(
            *targets[1], valued_wire(103, large_value, 2), large_width);
          for (auto* stages : {&small, &big})
              co_await client.accepted(*stages, "forming request rejected");
          static_cast<void>(co_await client.durable(holding));
          const auto& together = co_await client.durable(small);
          const auto& whole = co_await client.durable(big);
          require(
            whole.placement == local_append_placement::segment && !whole.wal
              && (!deterministic
                  || (together.placement == local_append_placement::segment
                      && !together.wal && together.boundary == whole.boundary
                      && writer.statistics().accepted_groups == groups + 1)),
            "a portion with a large batch was not placed in its segment "
            "whole");
      });
}

// What one threshold made of the same requests.
struct placement_trace final {
    std::vector<local_append_placement> placements;
    std::array<std::optional<local_reported_boundary>, 2> reported;
    std::array<std::string, 2> data;
    std::uint64_t wal_groups{0};
    bool wal_written{false};
    local_append_statistics statistics;
    std::optional<std::uint64_t> flushes;
};
// A backend that does not count a file's flushes.
struct uncounted_flushes final {
    std::optional<std::uint64_t> operator()(const runtime::file_path&) const {
        return std::nullopt;
    }
};

// Results, reported prefixes and segment bytes must not depend on the
// threshold.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Count = uncounted_flushes>
seastar::future<placement_trace> placement_run(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  byte_count placement,
  byte_count hold = {},
  Count flushes = {}) {
    placement_trace trace;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .placement = placement,
       .hold = hold,
       .zeros_ahead = false},
      [&](auto& append, auto& writer, auto&, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto start = writer.progress()->reserved;
          const auto flushed = [&]() -> std::optional<std::uint64_t> {
              const auto first = flushes(segment_path(spec, 1));
              const auto second = flushes(segment_path(spec, 2));
              if (!first || !second) return std::nullopt;
              return *first + *second;
          };
          const auto before = flushed();
          for (std::uint64_t i = 0; i != 6; ++i) {
              const auto segment = i % 2;
              const auto logical = 100 + i / 2;
              const bool large = (i / 2 + segment) % 2 == 1;
              auto outcome = co_await client.settle(
                *targets[segment],
                large ? valued_wire(logical, large_value, segment + 1)
                      : child_wire(logical, segment + 1),
                large_width);
              trace.placements.push_back(durable(outcome).placement);
              co_await covered<Clock>(append, drive, timer);
          }
          for (std::uint32_t i = 0; i != 2; ++i)
              trace.reported[i] = take(append.reported(*targets[i]));
          trace.wal_groups = writer.statistics().accepted_groups;
          trace.wal_written = !(writer.progress()->reserved == start);
          trace.statistics = append.statistics();
          if (const auto after = flushed(); before && after)
              trace.flushes = *after - *before;
      });
    for (std::uint32_t i = 0; i != 2; ++i)
        trace.data[i] = co_await read_segment(files, spec, i + 1, drive);
    co_return trace;
}

// Runs placement_run's requests at three thresholds: they agree on everything
// but placement.
template<typename Run>
seastar::future<> placement_ends(Run run, bool held = false) {
    const auto segment = co_await run(byte_count{0});
    const auto middle = co_await run(middle_placement);
    const auto logged = co_await run(
      byte_count{std::numeric_limits<std::uint64_t>::max()});
    const auto records = [](const placement_trace& trace, std::uint32_t i) {
        const auto& covered = trace.reported[i]->covered;
        return std::pair{covered.logical(), covered.physical()};
    };
    for (const auto* trace : {&segment, &middle, &logged})
        require(
          trace->placements.size() == 6 && segment.reported[0]
            && segment.reported[1] && trace->reported[0] && trace->reported[1]
            && (held ? records(*trace, 0) == records(segment, 0)
                         && records(*trace, 1) == records(segment, 1)
                     : trace->data == segment.data
                         && trace->reported == segment.reported),
          "the threshold changed a result, a reported prefix or a segment's "
          "bytes");
    for (std::size_t i = 0; i != 6; ++i) {
        const bool large = (i / 2 + i % 2) % 2 == 1;
        require(
          segment.placements[i] == local_append_placement::segment
            && logged.placements[i] == local_append_placement::wal
            && middle.placements[i]
                 == (large ? local_append_placement::segment : local_append_placement::wal),
          "a portion was not placed as its size and the threshold say");
    }
    require(
      segment.wal_groups == 0 && !segment.wal_written && middle.wal_groups == 3
        && logged.wal_groups == 6,
      "a portion placed in its segment reached the WAL");
    // Each portion became durable in its segment by one barrier, so every
    // threshold flushes the segments as often.
    constexpr auto wal = static_cast<std::size_t>(local_append_placement::wal);
    constexpr auto in_segment = static_cast<std::size_t>(
      local_append_placement::segment);
    for (const auto* trace : {&segment, &middle, &logged}) {
        const auto& counted = trace->statistics;
        const auto placed = static_cast<std::uint64_t>(std::ranges::count(
          trace->placements, local_append_placement::segment));
        const auto synced
          = counted.runs[static_cast<std::size_t>(segment_run_close::synced)];
        require(
          counted.portions[in_segment] == placed
            && counted.portions[wal] == 6 - placed && counted.barriers == placed
            && counted.syncs == 6 - placed
            && (!trace->flushes || *trace->flushes == 6)
            && counted.held_portions == (held ? 6 - placed : 0)
            && synced == counted.held_portions
            && counted.runs[static_cast<std::size_t>(segment_run_close::filled)]
                 == 0
            && counted.held_bytes == 0 && counted.held_runs == 0
            && counted.unsynced_bytes == 0 && counted.unsynced_files == 0,
          "the owner's counts do not follow what each portion did");
    }
}

// Results publish in their segment's file order, whichever barrier makes each
// durable.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> file_order_publication(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  bool wal_slow,
  byte_count hold = {}) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .placement = middle_placement,
       .hold = hold,
       .zeros_ahead = false},
      [&](
        auto& append,
        auto& writer,
        auto&,
        auto& targets,
        auto& work) -> seastar::
                      future<> {
                          caller client{append, budget, work, drive};
                          // Each forms its own group before the next arrives.
                          const auto formed = [&]() -> seastar::future<> {
                              constexpr runtime::monotonic_duration poll{
                                1'000'000};
                              while (append.forming() != 0)
                                  co_await probe(
                                    drive,
                                    timer,
                                    Clock::now().checked_add(poll).value());
                          };
                          auto s1 = co_await client.accept(
                            *targets[0], child_wire(100), "S1 rejected");
                          co_await formed();
                          auto l = co_await client.accept(
                            *targets[0],
                            valued_wire(101, large_value),
                            "L rejected",
                            large_width);
                          co_await formed();
                          auto s2 = co_await client.accept(
                            *targets[0], child_wire(102), "S2 rejected");
                          co_await probe(
                            drive,
                            timer,
                            Clock::now().checked_add(half_second).value());
                          const auto wal = *writer.progress();
                          const bool first = s1.result.available();
                          const bool second = l.result.available();
                          const bool third = s2.result.available();
                          const auto* builder = take(
                            append.completed_retries(*targets[0]));
                          const auto derived = builder->facts();
                          const auto one = co_await drive.lifecycle(
                            std::move(s1.result));
                          if (wal_slow) {
                              require(
                                first && second && !third
                                  && durable(one).segment && !durable(one).wal,
                                "a segment barrier did not publish the "
                                "WAL-placed group "
                                "before it, or published one waiting for the "
                                "WAL");
                          } else {
                              require(
                                first && !second && !third && durable(one).wal
                                  && !durable(one).segment
                                  && wal.durable == wal.reserved,
                                "a group was published past one whose barrier "
                                "had not "
                                "completed");
                          }
                          // A fact is derived as its branch is published,
                          // never past one still undecided.
                          require(
                            derived
                              == static_cast<std::uint32_t>(first)
                                   + static_cast<std::uint32_t>(second)
                                   + static_cast<std::uint32_t>(third),
                            "a batch's fact was derived before its branch "
                            "was published");
                          const auto two = co_await drive.lifecycle(
                            std::move(l.result));
                          const auto three = co_await drive.lifecycle(
                            std::move(s2.result));
                          const auto& a = durable(one);
                          const auto& b = durable(two);
                          const auto& c = durable(three);
                          // Held, S1 ends with no footer, and its run's own
                          // comes before L.
                          const auto closed = (a.boundary.end().bytes.value()
                                               + 248 + 8191)
                                              / 8192 * 8192;
                          require(
            a.placement == local_append_placement::wal
              && b.placement == local_append_placement::segment
              && c.placement == local_append_placement::wal
              && a.boundary.footer().has_value() == (hold.value() == 0)
              && b.block.records.bytes().begin().value()
                   == (hold.value() == 0 ? a.boundary.end().bytes.value()
                                         : closed)
              && c.block.records.bytes().begin() == b.boundary.end().bytes,
            "the groups were not placed and ordered as written");
                          co_await covered<Clock>(append, drive, timer);
                          require(
                            take(append.reported(*targets[0]))
                              == reported_at(spec, c.boundary),
                            "the reported prefix did not reach the last group");
                          const auto* facts = take(
                            append.completed_retries(*targets[0]));
                          require(
                            facts->facts() == 3
                              && facts->find(completed_fact(a).id())
                                   == completed_fact(a)
                              && facts->find(completed_fact(b).id())
                                   == completed_fact(b)
                              && facts->find(completed_fact(c).id())
                                   == completed_fact(c),
                            "a published batch's fact was lost");
                      });
}

// WAL-placed groups held in their segment: each is published by its WAL
// barrier, and a sync closes the run with one footer that covers every reported
// request.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Count>
seastar::future<> held_until_synced(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Count flushes) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .hold = byte_count{64_KiB}, .zeros_ahead = false},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto& segment = *segments[0];
          const auto empty = segment.progress()->reserved;
          const auto path = segment_path(spec, 1);
          const auto before = flushes(path);
          std::vector<std::string> wires;
          std::vector<local_append_receipt> receipts;
          std::optional<runtime::file_position> follows;
          const auto held = [&](std::uint64_t logical) -> seastar::future<> {
              wires.push_back(child_wire(logical));
              auto outcome = co_await client.settle(*targets[0], wires.back());
              const auto& receipt = durable(outcome);
              const auto begins = receipt.block.records.bytes().begin();
              require(
                receipt.wal && !receipt.segment && !receipt.boundary.footer()
                  && (!follows || begins == *follows)
                  && take(append.reported(*targets[0]))
                       == reported_at(spec, receipt.boundary)
                  && segment.progress()->reported.bytes
                       == receipt.boundary.end().bytes,
                "a WAL-placed request was not held: published by its WAL "
                "barrier, back to back and reported");
              receipts.push_back(receipt);
              follows = receipt.boundary.end().bytes;
          };
          for (std::uint64_t logical = 100; logical != 104; ++logical)
              co_await held(logical);
          {
              const auto [open, snapshot] = obligations(append);
              require(
                segment.progress()->written == empty
                  && segment.progress()->durable == empty
                  && newest_footers(append).empty() && flushes(path) == before
                  && open.size() == 1 && open[0].pending == 4,
                "a held run was written, synced or discharged with no sync "
                "asked for");
              // One run holds the four, reported past every durable footer.
              const auto counted = append.statistics();
              require(
                counted.held_portions == 4 && counted.held_runs == 1
                  && counted.held_bytes == segment.held().value()
                  && counted.held_bytes != 0 && counted.unsynced_bytes != 0
                  && counted.unsynced_files == 1 && counted.syncs == 0,
                "the owner's counts disagree with the run it holds");
          }
          take(co_await drive.lifecycle(append.sync(*targets[0])));
          {
              const auto newest = newest_footers(append);
              const auto& last = receipts.back().boundary;
              require(
                newest.size() == 1
                  && newest[0].footer.begin() == last.end().bytes
                  && segment.progress()->durable.bytes == newest[0].footer.end()
                  && segment.progress()->written == segment.progress()->durable
                  && obligations(append).first.empty()
                  && take(append.reported(*targets[0]))
                       == reported_at(spec, last)
                  && (!before || flushes(path) == *before + 1),
                "a sync did not close, write and sync the held run once");
              const auto counted = append.statistics();
              require(
                counted
                      .runs[static_cast<std::size_t>(segment_run_close::synced)]
                    == 1
                  && counted.syncs == 1 && counted.held_runs == 0
                  && counted.held_bytes == 0 && counted.unsynced_bytes == 0
                  && counted.unsynced_files == 0,
                "the owner's counts disagree with the sync that wrote the "
                "run");
              const auto data = co_await read_segment(files, spec, 1, drive);
              for (std::size_t i = 0; i != receipts.size(); ++i) {
                  const auto& block = receipts[i].block;
                  const auto placed = block_at(wires[i], 1, block);
                  require(
                    data.substr(
                      block.records.bytes().begin().value(), placed.size())
                      == placed,
                    "a held block was not written where it was frozen");
              }
              follows = newest[0].footer.end();
          }
          for (std::uint64_t logical = 104; logical != 106; ++logical)
              co_await held(logical);
          take(co_await drive.lifecycle(append.quiesce(*targets[0])));
          const auto detached = take(append.detach(*targets[0]));
          const auto reported_end = receipts.back().boundary.end().bytes;
          require(
            detached.boundary
              && detached.boundary->footer.begin() == reported_end
              && segment.progress()->durable.bytes
                   == detached.boundary->footer.end()
              && obligations(append).first.empty(),
            "a quiesced attachment detached with reported requests its "
            "footer does not cover");
      });
}

// The WAL moving to a new file syncs exactly the segments whose groups the file
// left behind still holds, once each.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Count>
seastar::future<> rotation_syncs(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Count flushes) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .wal_capacity = byte_count{24_KiB},
       .zeros_ahead = false},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const std::array paths{segment_path(spec, 1), segment_path(spec, 2)};
          const std::array before{flushes(paths[0]), flushes(paths[1])};
          const auto synced = [&](std::uint32_t i) {
              return !before[i]
                       ? std::nullopt
                       : std::optional{*flushes(paths[i]) - *before[i]};
          };
          const auto settled = [&]() -> seastar::future<> {
              constexpr runtime::monotonic_duration poll{10'000'000};
              for (int i = 0; i != 100; ++i)
                  co_await probe(
                    drive, timer, Clock::now().checked_add(poll).value());
          };
          const auto first = writer.progress()->reserved.incarnation();
          std::optional<local_append_receipt> a;
          for (std::uint64_t logical : {100U, 101U})
              a = durable(
                co_await client.settle(*targets[0], child_wire(logical)));
          const auto b = durable(
            co_await client.settle(*targets[1], child_wire(100, 2)));
          co_await settled();
          const auto second = writer.progress()->reserved.incarnation();
          {
              const auto [open, snapshot] = obligations(append);
              require(
                !(second == first) && writer.statistics().rotations == 1
                  && segments[0]->progress()->durable == a->boundary.end()
                  && segments[1]->progress()->durable.blocks == 0
                  && (!synced(0) || *synced(0) == 1)
                  && (!synced(1) || *synced(1) == 0)
                  && append.reclaimable(first) && open.size() == 1
                  && open[0].segment == context(2) && open[0].wal == second,
                "a rotation did not sync exactly the segment the closed file "
                "held, once");
              // One round asked one sync; no result waited for a barrier.
              const auto counted = append.statistics();
              require(
                counted.sync_rounds == 1 && counted.round_syncs == 1
                  && counted.syncs == 1 && counted.barriers == 0,
                "the owner's counts disagree with the rotation's one sync");
          }
          // Both segments write into the second file; the third syncs both.
          const auto a3 = durable(
            co_await client.settle(*targets[0], child_wire(102)));
          const auto b3 = durable(
            co_await client.settle(*targets[1], child_wire(101, 2)));
          co_await settled();
          // The sync asked of B covers its group in the closed file, and maybe
          // its head group too.
          const auto reached = segments[1]->progress()->durable;
          const bool past = reached == b3.boundary.end();
          require(
            writer.statistics().rotations == 2
              && segments[0]->progress()->durable == a3.boundary.end()
              && (reached == b.boundary.end() || past)
              && (!synced(0) || *synced(0) == 2)
              && (!synced(1) || *synced(1) == 1) && append.reclaimable(second),
            "a rotation did not sync each segment the closed file held once");
          // Unless the sync reached B's head group, the head alone keeps a WAL
          // file.
          const auto counted = append.statistics();
          require(
            counted.sync_rounds == 2 && counted.round_syncs == 3
              && counted.syncs == 3 && counted.barriers == 0
              && counted.unsynced_files == (past ? 0U : 1U),
            "the owner's counts disagree with the rotations' syncs");
      });
}

// Held runs give their memory back under pressure: a request refused for memory
// has the held runs written, and the next finds the memory.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> pressure_releases_holds(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .hold = byte_count{4_MiB}},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          auto& segment = *segments[0];
          static_cast<void>(
            durable(co_await client.settle(*targets[0], child_wire(100))));
          require(
            segment.held().value() != 0, "the first request was not held");
          // Children are charged before memory is squeezed.
          std::vector<local_append_request> requests;
          for (std::uint64_t logical : {101U, 101U, 102U, 102U})
              requests.push_back(co_await client.request(child_wire(logical)));
          std::vector<workload_reservation> squeeze;
          const auto squeezed = [&] {
              auto amount = budget.limits().bytes.value();
              while (amount >= 4096) {
                  auto held = budget.try_reserve(byte_count{amount});
                  if (held)
                      squeeze.push_back(std::move(*held));
                  else
                      amount /= 2;
              }
          };
          squeezed();
          const auto refused =
            [&](local_append_stages stages) -> seastar::future<> {
              auto decision = co_await drive.lifecycle(
                std::move(stages.accepted));
              auto outcome = co_await drive.lifecycle(std::move(stages.result));
              require(
                !decision.accepted() && decision.failure.error()
                  && decision.failure.error()->code() == errc::queue_full
                  && outcome.status == local_append_status::not_written,
                "a request was not refused for memory");
          };
          co_await refused(
            append.append(*targets[0], std::move(requests[0]), work));
          // The refusal had the run written; its memory returns once hashed.
          for (int i = 0;
               i != 100
               && !(
                 segment.progress()->written == segment.progress()->reserved);
               ++i)
              co_await probe(
                drive,
                timer,
                Clock::now()
                  .checked_add(runtime::monotonic_duration{1'000'000})
                  .value());
          take(co_await drive.lifecycle(segment.digest_caught_up()));
          require(
            segment.held().value() == 0
              && segment.progress()->written == segment.progress()->reserved,
            "a request refused for memory did not have the held run written");
          // The footer written for it is what a barrier takes, with no run
          // held to close.
          take(co_await drive.lifecycle(append.sync(*targets[0])));
          static_cast<void>(durable(
            co_await settle(
              append.append(*targets[0], std::move(requests[1]), work),
              drive)));
          // Nothing left to release: the refusal stands.
          take(co_await drive.lifecycle(append.sync(*targets[0])));
          take(co_await drive.lifecycle(segment.digest_caught_up()));
          squeezed();
          co_await refused(
            append.append(*targets[0], std::move(requests[2]), work));
          co_await refused(
            append.append(*targets[0], std::move(requests[3]), work));
          squeeze.clear();
      });
}

// A rotation syncs as many segments at once as the owner lets.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Count>
seastar::future<> sync_limit(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::uint32_t syncs,
  Count flushes) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .wal_capacity = byte_count{24_KiB},
       .syncs = syncs,
       .zeros_ahead = false},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          caller client{append, budget, work, drive};
          const auto started = [&] {
              return flushes(segment_path(spec, 1)).value()
                     + flushes(segment_path(spec, 2)).value();
          };
          static_cast<void>(
            durable(co_await client.settle(*targets[0], child_wire(100))));
          static_cast<void>(
            durable(co_await client.settle(*targets[1], child_wire(100, 2))));
          const auto before = started();
          static_cast<void>(
            durable(co_await client.settle(*targets[0], child_wire(101))));
          co_await probe(
            drive, timer, Clock::now().checked_add(half_second).value());
          require(
            writer.statistics().rotations == 1
              && started() - before == std::min<std::uint64_t>(syncs, 2)
              && segments[0]->progress()->durable.blocks == 0
              && segments[1]->progress()->durable.blocks == 0,
            "the owner ran more syncs at once than it lets, or fewer");
          co_await covered<Clock>(append, drive, timer);
          require(
            segments[0]->progress()->durable.blocks == 2
              && segments[1]->progress()->durable.blocks == 1,
            "a sync that waited for its turn did not run");
      });
}

// The fixture child of `logical` assigned at `base` instead: its span moved,
// its checksums repaired; its digest does not cover the span.
inline std::string
child_assigned_at(std::uint64_t logical, std::uint64_t base) {
    auto child = child_wire(logical);
    put(child, 32 + 168, base, 8);
    put(child, 32 + 176, base + 1, 8);
    repair(child);
    return child;
}

// The submission of an assigned fixture child, verified whole, as a range
// hands storage a batch for it to assign.
inline seastar::future<model::verified_submitted_envelope> verified_submission(
  const std::string& assigned,
  codec::cooperative_work& work,
  std::size_t width = 67) {
    auto raw = co_await large_child(submitted_of(assigned), width);
    auto verified = co_await model::verify_submitted_envelope(
      std::move(raw), batch_expected(), budget(), work);
    require(verified.has_value(), "a fixture submission was not verified");
    co_return std::move(*verified);
}
// What acceptance makes of the submission of `assigned` where the child
// begins: the child, assigned in place.
inline seastar::future<encoded_assigned_batch> assigned_twin(
  const std::string& assigned,
  codec::cooperative_work& work,
  std::size_t width = 67) {
    auto made = assign_encoded_batch_in_place(
      co_await verified_submission(assigned, work, width),
      model::range_logical_end{get(assigned, 32 + 168, 8)},
      child_binding(get(assigned, 32 + 96, 8)),
      work.policy());
    require(made.has_value(), "a fixture submission was not assigned");
    co_return std::move(*made);
}
// A request of the submission of `assigned`, whose backing covers the
// assigned form its twin shows.
template<typename Budget>
seastar::future<local_append_request> submission(
  std::string assigned,
  Budget& resources,
  codec::cooperative_work& work,
  std::size_t width = 67) {
    const auto twin = co_await assigned_twin(assigned, work, width);
    auto backing = take(resources.try_reserve_buffer(twin.bytes()));
    co_return local_append_request{
      local_append_submission{
        co_await verified_submission(assigned, work, width),
        child_binding(get(assigned, 32 + 96, 8))},
      std::move(backing),
      batch_expected(),
      routing(),
      request_time,
      {}};
}
// What the submission of `assigned` charges when appended to `target`: its
// twin's charge.
template<typename Append, typename Budget>
seastar::future<byte_count> submission_charge(
  Append& append,
  local_append_target target,
  std::string assigned,
  Budget& resources,
  codec::cooperative_work& work,
  std::size_t width = 67) {
    auto twin = co_await assigned_twin(assigned, work, width);
    auto backing = take(resources.try_reserve_buffer(twin.bytes()));
    const local_append_request priced{
      std::move(twin),
      std::move(backing),
      batch_expected(),
      routing(),
      request_time,
      {}};
    co_return take(append.request_charge(target, priced));
}
// A case's caller of requests holding units, each costing `charge`.
template<typename Append, typename Driver>
struct holder final {
    Append& append;
    workload_budget& budget;
    codec::cooperative_work& work;
    Driver drive;
    byte_count charge;

    seastar::future<local_append_request>
    request(std::string assigned, std::size_t width = 67) {
        seastar::abort_source never;
        auto made = co_await submission(
          std::move(assigned), budget, work, width);
        made.units = take(
          co_await drive.lifecycle(append.admit(charge, never)));
        co_return made;
    }
    // Submitted, accepted and settled durable.
    seastar::future<local_append_receipt>
    settle(local_append_target target, std::string assigned) {
        co_return local_append_contract::durable(
          co_await local_append_contract::settle(
            append.append(target, co_await request(std::move(assigned)), work),
            drive));
    }
};
// The units a case's requests take, and the family that holds `count` of them.
template<typename Append, typename Budget>
seastar::future<byte_count> holder_charge(
  Append& append,
  local_append_target target,
  Budget& resources,
  codec::cooperative_work& work,
  std::uint32_t count,
  byte_count family) {
    const auto charge = co_await submission_charge(
      append, target, child_wire(100), resources, work);
    if (count * charge.value() > family.value())
        throw std::runtime_error(
          "the admission family of " + std::to_string(family.value())
          + " bytes holds fewer than " + std::to_string(count) + " requests of "
          + std::to_string(charge.value()));
    co_return charge;
}

// Storage assigns: queued submissions are each assigned where the segment's
// records end, in call order and with no gap; one aborted while it waits moves
// nothing.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> submissions_assigned_in_order(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::uint32_t count,
  std::uint32_t aborted,
  byte_count family) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.requests = count, .admission = family},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, count, family)};
          std::vector<local_append_request> requests;
          for (std::uint32_t i = 0; i != count; ++i)
              requests.push_back(co_await client.request(child_wire(100 + i)));
          const auto empty = segments[0]->progress()->reserved;
          seastar::abort_source never, given_up;
          // One account per request in flight.
          std::vector<std::unique_ptr<codec::cooperative_work>> accounts;
          std::vector<local_append_interest_stages> offered;
          {
              const auto head = co_await access::hold_order(
                append, *targets[0]);
              for (std::uint32_t i = 0; i != count; ++i) {
                  accounts.push_back(
                    std::make_unique<codec::cooperative_work>(
                      work.policy(), never));
                  offered.push_back(append.append(
                    *targets[0],
                    std::move(requests[i]),
                    *accounts.back(),
                    i == aborted ? given_up : never));
              }
              co_await yield_until(
                [&] {
                    return access::order_waiters(append, *targets[0]) == count;
                },
                "the requests did not wait for their segment's order");
              given_up.request_abort();
              co_await yield_until(
                [&] { return offered[aborted].accepted.available(); },
                "an aborted request was not refused at once");
              require(
                segments[0]->progress()->reserved == empty
                  && access::order_waiters(append, *targets[0]) == count - 1,
                "an aborted request moved its segment's end or another's "
                "turn");
          }
          std::uint64_t next = 100;
          std::vector<local_append_receipt> receipts;
          for (std::uint32_t i = 0; i != count; ++i) {
              auto decision = co_await drive.lifecycle(
                std::move(offered[i].accepted));
              auto outcome = co_await drive.lifecycle(
                std::move(offered[i].result));
              if (i == aborted) {
                  require(
                    !decision.accepted() && decision.failure.error()
                      && decision.failure.error()->code() == errc::aborted
                      && outcome
                      && outcome->status == local_append_status::not_written,
                    "a request aborted in its order was not refused");
                  continue;
              }
              require(
                decision.accepted() && outcome.has_value(),
                "a submission holding units was refused");
              receipts.push_back(durable(*outcome));
              const auto& span = receipts.back().batch.context.logical_span();
              require(
                decision.span == span
                  && span.begin() == model::range_logical_end{next}
                  && span.end() == model::range_logical_end{next + 1}
                  && receipts.back()
                         .batch.context.submitted()
                         .id()
                         .sequence()
                         .value()
                       == i + 1,
                "submissions were not assigned in call order with no gap");
              ++next;
          }
          require(
            segments[0]->progress()->reserved.logical
              == model::range_logical_end{next},
            "the segment's end is not where its last submission ends");
          // Each stored block is its child assigned at its place, byte for
          // byte.
          co_await covered<Clock>(append, drive, timer);
          const auto data = co_await read_segment(files, spec, 1, drive);
          for (const auto& receipt : receipts) {
              const auto at = receipt.block.records.bytes().begin().value();
              const auto expected = block_at(
                child_assigned_at(
                  99
                    + receipt.batch.context.submitted().id().sequence().value(),
                  receipt.batch.context.logical_span().begin().value()),
                1,
                receipt.block,
                8192,
                receipt.stamps);
              require(
                data.substr(at, expected.size()) == expected,
                "a stored block is not its child assigned at its place");
          }
      });
}

// One submission holding units is stored byte for byte as its child assigned
// where its segment's records end.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> submission_stored_as_its_child(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr byte_count family{4_MiB};
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.requests = 4, .admission = family},
      [&](auto& append, auto& writer, auto&, auto& targets, auto& work)
        -> seastar::future<> {
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 1, family)};
          const auto wal_start = writer.progress()->reserved;
          const auto wire = child_wire(100);
          const auto receipt = co_await client.settle(*targets[0], wire);
          co_await covered<Clock>(append, drive, timer);
          const auto incarnation = writer.prepared_head()->incarnation;
          const auto stored = co_await read_wal(
            files, spec, incarnation, drive);
          const auto expected = prepare_at(
            wire, incarnation, wal_start.position().value(), 1, receipt.block);
          require(
            stored.substr(wal_start.position().value(), expected.size())
              == expected,
            "a submission's PREPARE is not its child's at its place");
          const auto data = co_await read_segment(files, spec, 1, drive);
          const auto placed = block_at(wire, 1, receipt.block);
          require(
            data.substr(
              receipt.block.records.bytes().begin().value(), placed.size())
              == placed,
            "a submission's block is not its child's at its place");
      });
}

// Requests holding units wait in arrival order for a forming place and are
// never refused for one; one that gives up leaves everything free.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> holders_wait_for_places(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  byte_count family) {
    constexpr std::uint32_t places = maximum_wal_group_members;
    constexpr std::uint32_t count = places + 3;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.segments = 2, .requests = count, .admission = family},
      [&](auto& append, auto&, auto&, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, count, family)};
          seastar::abort_source never, given_up;
          std::vector<local_append_stages> first;
          auto formation = co_await access::hold_formation(append);
          for (std::uint32_t i = 0; i != places; ++i) {
              first.push_back(append.append(
                *targets[0],
                co_await client.request(child_wire(100 + i)),
                work));
              co_await require_accepted(first.back(), drive);
          }
          require(
            access::places(append) == std::pair<std::size_t, std::size_t>{0, 0},
            "the forming members did not hold every place");
          // A request of the second segment waits for a place, and the next
          // of that segment for its order behind it; one of the first then
          // waits for a place after it.
          codec::cooperative_work second_work{work.policy(), never};
          codec::cooperative_work third_work{work.policy(), never};
          codec::cooperative_work fourth_work{work.policy(), never};
          auto gives_up = append.append(
            *targets[1],
            co_await client.request(child_wire(100, 2)),
            second_work,
            given_up);
          co_await yield_until(
            [&] { return access::places(append).second == 1; },
            "a request without a place did not wait for one");
          auto later = append.append(
            *targets[1],
            co_await client.request(child_wire(101, 2)),
            third_work,
            never);
          auto next = append.append(
            *targets[0],
            co_await client.request(child_wire(100 + places)),
            fourth_work,
            never);
          co_await yield_until(
            [&] {
                return access::places(append).second == 2
                       && access::order_waiters(append, *targets[1]) == 1;
            },
            "requests without a place or their order did not wait");
          const auto taken = access::admission_free(append);
          given_up.request_abort();
          const auto refused = co_await drive.lifecycle(
            std::move(gives_up.accepted));
          require(
            !refused.accepted() && refused.failure.error()
              && refused.failure.error()->code() == errc::aborted,
            "a request that gave up waiting for a place was not refused");
          static_cast<void>(
            co_await drive.lifecycle(std::move(gives_up.result)));
          co_await yield_until(
            [&] { return access::places(append).second == 2; },
            "a request that gave up stayed in the places' queue");
          require(
            access::places(append).first == 0
              && access::admission_free(append).first == taken.first + 1,
            "a request that gave up kept a place or its units");
          formation.return_all();
          for (auto& stages : first)
              static_cast<void>(co_await durable_result(stages, drive));
          for (auto* stages : {&later, &next}) {
              const auto decision = co_await drive.lifecycle(
                std::move(stages->accepted));
              require(
                decision.accepted(),
                "a request that waited for a place was refused");
          }
          auto outcome = co_await drive.lifecycle(std::move(later.result));
          require(
            outcome
              && durable(*outcome).batch.context.logical_span().begin()
                   == model::range_logical_end{100},
            "the second segment's request did not take its first place");
          outcome = co_await drive.lifecycle(std::move(next.result));
          require(
            outcome
              && durable(*outcome).batch.context.logical_span().begin()
                   == model::range_logical_end{100 + places},
            "the first segment's request did not follow its forming members");
      });
}

// A forming set holding a request with units fails before its group freezes:
// the attachment refuses every later request with that failure.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> unfrozen_failure_latches(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr byte_count family{4_MiB};
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.requests = 6, .admission = family},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 3, family)};
          auto first = co_await client.request(child_wire(100));
          first.append_time = runtime::wall_time{10};
          static_cast<void>(durable(
            co_await settle(
              append.append(*targets[0], std::move(first), work), drive)));
          const auto end = segments[0]->progress()->reserved;
          const auto prefix = take(append.reported(*targets[0]));
          auto formation = co_await access::hold_formation(append);
          auto late = co_await client.request(child_wire(101));
          late.append_time = runtime::wall_time{5};
          auto failing = append.append(*targets[0], std::move(late), work);
          static_cast<void>(
            co_await drive.lifecycle(std::move(failing.accepted)));
          auto waiting = [&]() -> seastar::future<local_append_stages> {
              const auto head = co_await access::hold_order(
                append, *targets[0]);
              auto stages = append.append(
                *targets[0], co_await client.request(child_wire(102)), work);
              co_await yield_until(
                [&] { return access::order_waiters(append, *targets[0]) == 1; },
                "a request did not wait for its segment's order");
              formation.return_all();
              const auto failed = co_await drive.lifecycle(
                std::move(failing.result));
              require(
                failed.status == local_append_status::not_written
                  && failed.failure.error()
                  && failed.failure.error()->code() == errc::invalid_argument
                  && access::latched(append, *targets[0]),
                "a failed forming set did not latch its attachment");
              co_return stages;
          };
          constexpr auto latched = errc::invalid_argument;
          require(
            co_await refused_with(co_await waiting(), drive, latched),
            "the request waiting behind a failed set was not refused with "
            "its failure");
          require(
            co_await refused_with(
              append.append(
                *targets[0], co_await client.request(child_wire(102)), work),
              drive,
              latched),
            "a later request holding units was accepted after the latch");
          caller plain{append, budget, work, drive};
          require(
            co_await refused_with(
              co_await plain.submit(*targets[0], child_wire(101)),
              drive,
              latched),
            "a later request without units was accepted after the latch");
          co_await covered<Clock>(append, drive, timer);
          require(
            segments[0]->progress()->reserved == end
              && take(append.reported(*targets[0])) == prefix,
            "a latched attachment assigned or reported more");
      });
}

// Pressure with nothing in flight leaves a set of requests holding units
// forming; formation is retried from the shard's deadlines and the request
// becomes durable.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> pressure_keeps_holders_forming(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr byte_count family{4_MiB};
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .requests = 4, .admission = family},
      [&](auto& append, auto& writer, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 3, family)};
          const auto head = co_await client.settle(
            *targets[0], child_wire(100));
          co_await retired<Clock>(append, *segments[0], drive, timer);
          auto formation = co_await local_append_test_access::hold_formation(
            append);
          auto waiting = append.append(
            *targets[0], co_await client.request(child_wire(101)), work);
          co_await require_accepted(waiting, drive);
          // The budget's room left below what the WAL admission's execution
          // allowance takes.
          const auto used = budget.snapshot().bytes;
          const auto overhead = take(budget.reservation_charge(byte_count{}));
          std::optional<workload_reservation> squeeze{take(budget.try_reserve(
            byte_count{
              budget.limits().bytes.value() - used - 16_KiB
              - overhead.value()}))};
          require(
            !budget.try_reserve(writer.child_limits().execution_bytes),
            "fixture could not create WAL-side pressure");
          formation.return_all();
          constexpr runtime::monotonic_duration poll{10'000'000};
          for (std::uint32_t i = 0; i != 20; ++i)
              co_await probe(
                drive, timer, Clock::now().checked_add(poll).value());
          require(
            !waiting.result.available() && append.forming() == 1
              && segments[0]->progress()->reserved == head.boundary.end()
              && !segments[0]->failure().failed(),
            "pressure failed or froze a request holding units");
          // Nothing this owner sees frees the room: formation reruns from
          // deadlines. Any bound shows that; a device's sync under a loaded
          // host can take a second, so the bound is ten.
          squeeze.reset();
          for (std::uint32_t i = 0; i != 1'000 && !waiting.result.available();
               ++i)
              co_await probe(
                drive, timer, Clock::now().checked_add(poll).value());
          require(
            waiting.result.available(),
            "a request kept forming by pressure waited for a new acceptance "
            "once the pressure was released");
          const auto kept = durable(
            co_await drive.lifecycle(std::move(waiting.result)));
          const auto next = co_await client.settle(
            *targets[0], child_wire(102));
          require(
            kept.block.records.bytes().begin() == head.boundary.end().bytes
              && kept.batch.context.logical_span().begin()
                   == model::range_logical_end{101}
              && next.batch.context.logical_span().begin()
                   == model::range_logical_end{102},
            "a request kept forming under pressure left a hole");
      });
}

// A rotation at the retained limit whose relief is refused for want of space
// keeps the requests forming, and formation runs again once the space period
// has passed.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> relief_refused_for_space(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  workload_budget& reserve,
  Driver drive,
  Timer& timer) {
    constexpr byte_count family{4_MiB};
    // Short, so that a run on real time waits little for it.
    constexpr runtime::monotonic_duration period{50'000'000};
    constexpr runtime::monotonic_duration poll{10'000'000};
    std::vector<local_retention_pressure> reports;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .wal_capacity = byte_count{24_KiB},
       .retained_files = 2,
       .pressure = &reports,
       .requests = 4,
       .admission = family,
       .space_retry = period},
      [&](auto& append, auto& writer, auto&, auto& targets, auto& work)
        -> seastar::future<> {
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 3, family)};
          std::uint32_t asked = 0;
          bool room = false;
          take(append.bind_checkpointer(
            local_checkpointer{
              [](const local_durable_boundary&) noexcept
                -> runtime::result<void> { return {}; },
              [](const local_recovery_decision&, bool) noexcept
                -> runtime::result<void> { return {}; },
              {&reserve, &reserve},
              []() noexcept {},
              [&append, &asked, &room]() noexcept
                -> seastar::future<runtime::result<void>> {
                  ++asked;
                  if (!room)
                      return seastar::make_ready_future<runtime::result<void>>(
                        runtime::failure(
                          runtime::make_file_error(
                            errc::resource_exhausted,
                            runtime::file_failure_detail::no_space)));
                  append.wal_released(false);
                  return seastar::make_ready_future<runtime::result<void>>(
                    runtime::result<void>{});
              },
              []() noexcept {}}));
          const auto unbound = seastar::defer(
            [&append] noexcept { append.unbind_checkpointer(); });
          take(append.start_reclaiming());
          // Requests until one needs the rotation the limit holds; it stays
          // forming.
          std::optional<local_append_stages> kept;
          for (std::uint64_t logical = 100; !kept && logical != 116;
               ++logical) {
              auto stages = append.append(
                *targets[0],
                co_await client.request(child_wire(logical)),
                work);
              co_await require_accepted(stages, drive);
              for (std::uint32_t i = 0;
                   i != 100 && !stages.result.available() && reports.empty();
                   ++i)
                  co_await probe(
                    drive, timer, Clock::now().checked_add(poll).value());
              if (!reports.empty()) {
                  kept.emplace(std::move(stages));
                  break;
              }
              static_cast<void>(co_await durable_result(stages, drive));
              co_await covered<Clock>(append, drive, timer);
          }
          require(
            kept && reports.size() == 1 && asked == 1
              && reports[0].retained == 2 && reports[0].limit == 2
              && !reports[0].segment && reports[0].reclaim
              && runtime::file_detail(*reports[0].reclaim)
                   == runtime::file_failure_detail::no_space
              && append.forming() == 1 && !kept->result.available(),
            "no request holding units was left forming by a relief at the "
            "retained limit refused for want of space");
          // Not asked again within the period, whatever runs meanwhile.
          co_await probe(
            drive,
            timer,
            Clock::now()
              .checked_add(
                runtime::monotonic_duration{period.nanoseconds() / 2})
              .value());
          require(
            asked == 1 && !kept->result.available(),
            "a relief refused for want of space was asked again before the "
            "space period had passed");
          // Asked again once it has, and again a period after that.
          for (std::uint32_t i = 0; i != 100 && asked < 2; ++i)
              co_await probe(
                drive, timer, Clock::now().checked_add(poll).value());
          require(
            asked == 2 && !kept->result.available() && append.forming() == 1,
            "a request holding units that a relief refused for want of "
            "space left forming was not formed again once the space period "
            "had passed");
          room = true;
          for (std::uint32_t i = 0; i != 100 && !kept->result.available(); ++i)
              co_await probe(
                drive, timer, Clock::now().checked_add(poll).value());
          require(
            asked == 3 && kept->result.available(),
            "a request holding units was not formed once a relief refused "
            "for want of space found room again");
          static_cast<void>(co_await durable_result(*kept, drive));
          require(
            writer.statistics().rotations == 2
              && append.retention() == wal_retention{2, 2},
            "the relief that found room did not let the rotation go on");
          // The refusals' end is told once, after them, by the file the
          // relief released.
          require(
            std::ranges::count_if(
              reports, [](const auto& report) { return report.cleared; })
                == 1
              && reports.back().cleared && !append.retention_pressure()
              && std::ranges::none_of(
                reports.begin(),
                reports.end() - 1,
                [](const auto& report) { return report.cleared; }),
            "the end of the pressure was not told once, after its refusals");
      });
}

// Age is judged when a request heads its segment's order: one that reaches the
// head after the lifetime ends is refused roll-required.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> aged_at_the_head(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr byte_count family{4_MiB};
    constexpr runtime::monotonic_duration lifetime{300'000'000};
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .requests = 4,
       .admission = family,
       .lifetime = lifetime},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          std::optional<runtime::monotonic_time> ends;
          std::uint32_t refusals = 0;
          segment_roll_reasons reasons;
          take(
            segments[0]->observe_roll(
              segment_roll_observer{
                [&ends](runtime::monotonic_time at) noexcept { ends = at; },
                [&](segment_roll_reasons why) noexcept {
                    ++refusals;
                    reasons = why;
                }}));
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 3, family)};
          // The first group starts the lifetime.
          const auto head = co_await client.settle(
            *targets[0], child_wire(100));
          require(ends.has_value(), "the first group started no lifetime");
          // Accepted within the lifetime, and kept from forming past it.
          auto formation = co_await access::hold_formation(append);
          auto early = append.append(
            *targets[0], co_await client.request(child_wire(101)), work);
          co_await require_accepted(early, drive);
          require(
            Clock::now() < *ends,
            "the fixture accepted its request after the lifetime ended");
          co_await probe(
            drive,
            timer,
            ends->checked_add(runtime::monotonic_duration{1'000'000}).value());
          formation.return_all();
          const auto kept = co_await durable_result(early, drive);
          require(
            kept.batch.context.logical_span().begin()
                == model::range_logical_end{101}
              && kept.block.records.bytes().begin() == head.boundary.end().bytes
              && refusals == 0,
            "a request accepted within the lifetime was not appended after "
            "it ended");
          // Past the end, the next request is refused at the head.
          const auto reserved = segments[0]->progress()->reserved;
          auto late = append.append(
            *targets[0], co_await client.request(child_wire(102)), work);
          const auto decision = co_await drive.lifecycle(
            std::move(late.accepted));
          const auto outcome = co_await drive.lifecycle(std::move(late.result));
          require(
            !decision.accepted() && !decision.failure.failed()
              && decision.capacity == segment_capacity_decision::roll_required
              && outcome.status == local_append_status::not_written
              && !outcome.receipt && refusals == 1
              && reasons == segment_roll_reasons{segment_roll_reason::age},
            "a request that reached its head after the lifetime ended was "
            "not refused for age");
          require(
            segments[0]->progress()->reserved == reserved
              && access::admission_free(append)
                   == std::pair<std::size_t, std::size_t>{4, family.value()},
            "a request refused for age was assigned or kept its units");
      });
}

// A quiesce while requests holding units wait for their segment's order
// refuses them closed, with nothing assigned.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> quiesce_refuses_waiting_holders(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr byte_count family{4_MiB};
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.requests = 4, .admission = family},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 2, family)};
          const auto empty = segments[0]->progress()->reserved;
          auto first = co_await client.request(child_wire(100));
          auto second = co_await client.request(child_wire(101));
          seastar::abort_source never;
          codec::cooperative_work first_work{work.policy(), never};
          codec::cooperative_work second_work{work.policy(), never};
          std::optional<seastar::future<runtime::result<void>>> quiesced;
          std::vector<local_append_stages> waiting;
          {
              const auto head = co_await access::hold_order(
                append, *targets[0]);
              waiting.push_back(
                append.append(*targets[0], std::move(first), first_work));
              waiting.push_back(
                append.append(*targets[0], std::move(second), second_work));
              co_await yield_until(
                [&] { return access::order_waiters(append, *targets[0]) == 2; },
                "the requests did not wait for their order");
              quiesced.emplace(append.quiesce(*targets[0]));
          }
          for (auto& stages : waiting)
              require(
                co_await refused_with(std::move(stages), drive, errc::closed),
                "a request waiting for its order was not refused closed at "
                "the quiesce");
          take(co_await drive.lifecycle(std::move(*quiesced)));
          require(
            segments[0]->progress()->reserved == empty
              && access::admission_free(append)
                   == std::pair<std::size_t, std::size_t>{4, family.value()},
            "a quiesce left a waiting request assigned or holding units");
      });
}

// How a case ends the acceptance of requests waiting in an owner.
enum class waiters_ended_by : std::uint8_t { shutdown, close, detach };

// Requests wait in each of the owner's queues; stop or close refuses each of
// them closed at once with nothing assigned, and a detach refuses the one
// waiting for its segment's order.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> waiters_refused_at_stop(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  waiters_ended_by end) {
    constexpr byte_count family{4_MiB};
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.segments = 2, .requests = 4, .admission = family},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 3, family)};
          seastar::abort_source environment, never;
          if (end == waiters_ended_by::shutdown)
              take(append.bind_shutdown(environment));
          const std::array empty{
            segments[0]->progress()->reserved,
            segments[1]->progress()->reserved};
          auto placing = co_await client.request(child_wire(100));
          auto ordering = co_await client.request(child_wire(100, 2));
          // Every byte of the family is taken: the next admission waits.
          std::optional<append_units> rest{take(
            co_await drive.lifecycle(append.admit(
              byte_count{access::admission_free(append).second}, never)))};
          auto admitting = append.admit(client.charge, never);
          codec::cooperative_work placing_work{work.policy(), never};
          codec::cooperative_work ordering_work{work.policy(), never};
          std::optional<local_append_stages> waiting_place, waiting_order;
          std::optional<seastar::future<runtime::result<void>>> closing;
          {
              auto places = access::hold_places(append);
              const auto head = co_await access::hold_order(
                append, *targets[1]);
              waiting_place.emplace(
                append.append(*targets[0], std::move(placing), placing_work));
              waiting_order.emplace(
                append.append(*targets[1], std::move(ordering), ordering_work));
              co_await yield_until(
                [&] {
                    return access::places(append).second == 1
                           && access::order_waiters(append, *targets[1]) == 1
                           && access::admission_waiters(append) == 1;
                },
                "requests did not wait for a place, their order and their "
                "units");
              switch (end) {
              case waiters_ended_by::shutdown:
                  environment.request_abort();
                  break;
              case waiters_ended_by::close:
                  closing.emplace(append.close());
                  break;
              case waiters_ended_by::detach:
                  static_cast<void>(take(append.detach(*targets[1])));
                  break;
              }
              if (end == waiters_ended_by::detach)
                  co_await yield_until(
                    [&] { return waiting_order->accepted.available(); },
                    "a detach left a request waiting for its order");
              else
                  co_await yield_until(
                    [&] {
                        return waiting_place->accepted.available()
                               && waiting_order->accepted.available()
                               && admitting.available();
                    },
                    "a stop left a request waiting for a place, for its "
                    "order or for its units");
          }
          require(
            co_await refused_with(
              std::move(*waiting_order), drive, errc::closed),
            "a request waiting for its order was not refused closed");
          require(
            segments[1]->progress()->reserved == empty[1],
            "a request refused while it waited for its order was assigned");
          if (end == waiters_ended_by::detach) {
              rest.reset();
              static_cast<void>(
                take(co_await drive.lifecycle(std::move(admitting))));
              static_cast<void>(co_await durable_result(*waiting_place, drive));
              co_return;
          }
          require(
            co_await refused_with(
              std::move(*waiting_place), drive, errc::closed),
            "a request waiting for a place was not refused closed");
          const auto units = co_await drive.lifecycle(std::move(admitting));
          require(
            !units && units.error().code() == errc::closed,
            "an admission waiting for its family's bytes was not refused "
            "closed");
          if (closing) take(co_await drive.lifecycle(std::move(*closing)));
          require(
            segments[0]->progress()->reserved == empty[0],
            "a request refused while it waited for a place was assigned");
      });
}

// The WAL fails while a set of requests holding units forms: the set is not
// written, its attachment refuses every later request, and the failure is
// reported once.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> wal_failure_while_holders_form(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const local_device_spec& data,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Found found) {
    constexpr byte_count family{4_MiB};
    std::vector<local_storage_failure> failures;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .failures = &failures,
       .tolerate_close = tolerated_close::device_io,
       .requests = 4,
       .admission = family,
       .on = {&data, &data}},
      [&](auto& append, auto& writer, auto&, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 3, family)};
          caller plain{append, budget, work, drive};
          const auto head = writer.prepared_head();
          require(head.has_value(), "the WAL has no head");
          const bool armed = found(wal_path(spec, head->incarnation));
          auto first = co_await plain.accept(
            *targets[0], child_wire(100), "the first request was rejected");
          co_await yield_until(
            [&] { return append.forming() == 0; },
            "the first request's group did not form");
          auto formation = co_await drive.lifecycle(
            access::hold_formation(append));
          auto forming = append.append(
            *targets[0], co_await client.request(child_wire(101)), work);
          co_await require_accepted(forming, drive);
          if (!armed) {
              formation.return_all();
              static_cast<void>(co_await plain.durable(first));
              static_cast<void>(co_await durable_result(forming, drive));
              co_return;
          }
          constexpr runtime::monotonic_duration poll{1'000'000'000};
          for (std::uint32_t i = 0; i != 64 && failures.empty(); ++i)
              co_await probe(
                drive, timer, Clock::now().checked_add(poll).value());
          require(
            failures.size() == 1 && failures[0].path == local_storage_path::wal
              && told_detail(failures[0])
                   == runtime::file_failure_detail::device_io
              && append.forming() == 1,
            "the WAL's flush did not fail while a set holding units formed");
          formation.return_all();
          for (std::uint32_t i = 0; i != 100 && !forming.result.available();
               ++i)
              co_await probe(
                drive,
                timer,
                Clock::now()
                  .checked_add(runtime::monotonic_duration{10'000'000})
                  .value());
          require(
            forming.result.available(),
            "a set of requests holding units stayed forming once the WAL "
            "failed");
          const auto refused = co_await drive.lifecycle(
            std::move(forming.result));
          require(
            refused.status == local_append_status::not_written
              && !refused.receipt && refused.failure.failed()
              && access::latched(append, *targets[0]),
            "a set of requests holding units that the failed WAL could not "
            "take was written, or left its attachment unlatched");
          require(
            co_await refused_with(
              append.append(
                *targets[0], co_await client.request(child_wire(102)), work),
              drive,
              errc::closed),
            "a request holding units was accepted after the WAL failed");
          static_cast<void>(co_await drive.lifecycle(std::move(first.result)));
          require(
            failures.size() == 1, "the WAL's failure was not reported once");
      });
}

// The group commit stops while a set holding units forms: the set fails
// unwritten and the owner refuses later work.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> wal_stopped_while_holders_form(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr byte_count family{4_MiB};
    seastar::abort_source wal_stop;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .tolerate_close = tolerated_close::any,
       .wal_shutdown = &wal_stop,
       .requests = 4,
       .admission = family},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 3, family)};
          const auto empty = segments[0]->progress()->reserved;
          auto formation = co_await access::hold_formation(append);
          auto forming = append.append(
            *targets[0], co_await client.request(child_wire(100)), work);
          co_await require_accepted(forming, drive);
          wal_stop.request_abort();
          formation.return_all();
          constexpr runtime::monotonic_duration poll{10'000'000};
          for (std::uint32_t i = 0; i != 100 && !forming.result.available();
               ++i)
              co_await probe(
                drive, timer, Clock::now().checked_add(poll).value());
          require(
            forming.result.available(),
            "a set of requests holding units stayed forming once the WAL "
            "stopped");
          const auto refused = co_await drive.lifecycle(
            std::move(forming.result));
          require(
            refused.status == local_append_status::not_written
              && !refused.receipt && refused.failure.failed()
              && access::latched(append, *targets[0])
              && segments[0]->progress()->reserved == empty,
            "a set of requests holding units the stopped WAL refused was "
            "written, or left its attachment unlatched");
          require(
            co_await refused_with(
              append.append(
                *targets[0], co_await client.request(child_wire(101)), work),
              drive,
              errc::closed),
            "a request holding units was accepted after the WAL stopped");
      });
}

// One WAL group with a request on each of two devices, and the WAL's flush
// fails: each member settles by its own device.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> wal_group_failure_across_devices(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const local_device_spec& data,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    std::vector<local_storage_failure> failures;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .segments = 2,
       .failures = &failures,
       .tolerate_close = tolerated_close::device_io,
       .on = {nullptr, &data}},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          caller client{append, budget, work, drive};
          std::optional<local_append_stages> shared, apart;
          {
              auto formation = co_await access::hold_formation(append);
              shared.emplace(
                co_await client.accept(
                  *targets[0], child_wire(100), "request rejected"));
              apart.emplace(
                co_await client.accept(
                  *targets[1], child_wire(100, 2), "request rejected"));
          }
          const auto first = co_await drive.lifecycle(
            std::move(shared->result));
          const auto second = co_await drive.lifecycle(
            std::move(apart->result));
          co_await covered<Clock>(append, drive, timer);
          require(
            !failures.empty() && failures[0].path == local_storage_path::wal
              && told_detail(failures[0])
                   == runtime::file_failure_detail::device_io,
            "the WAL's failure was not reported first and classified");
          const auto& rescued = durable(second);
          require(
            rescued.segment && !rescued.wal
              && segments[1]->progress()->durable.blocks == 1
              && !segments[1]->failure().failed(),
            "the member on a data device of its own was not made durable by "
            "its segment's barrier");
          require(
            first.status == local_append_status::uncertain && !first.receipt
              && segments[0]->failure().failed(),
            "the member on the WAL's device was not uncertain, or its "
            "segment stood in for the WAL");
          require(
            std::ranges::count_if(
              failures,
              [](const local_storage_failure& told) {
                  return told.path == local_storage_path::wal;
              })
              == 1,
            "the WAL's failure was not reported once");
      });
}

// A request granted its order during a freeze is assigned at the end the freeze
// moved to; a stale end is refused wrong_context.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> freeze_moves_the_assigned_end(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr byte_count family{4_MiB};
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.requests = 4, .admission = family},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 3, family)};
          seastar::abort_source never;
          auto formation = co_await access::hold_formation(append);
          auto first = append.append(
            *targets[0], co_await client.request(child_wire(100)), work);
          co_await require_accepted(first, drive);
          std::optional<local_append_stages> thawed;
          {
              auto frozen = access::hold_freeze(append, *targets[0]);
              thawed.emplace(append.append(
                *targets[0], co_await client.request(child_wire(101)), work));
              co_await yield_until(
                [&] {
                    return access::frozen_waiters(append, *targets[0]) == 1;
                },
                "a request did not wait for its segment's freeze");
              // The formation freezes the set, which tells the waiting request.
              formation.return_all();
              co_await require_accepted(*thawed, drive);
              const auto kept = co_await durable_result(first, drive);
              const auto after = co_await durable_result(*thawed, drive);
              require(
                kept.boundary.end().logical == model::range_logical_end{101}
                  && after.batch.context.logical_span().begin()
                       == model::range_logical_end{101}
                  && follows(kept, after),
                "a request granted its order during a freeze was assigned "
                "before the end the freeze moved to");
          }
          // The stream's next batch, at an end the segment has passed.
          const auto end = segments[0]->progress()->reserved;
          auto stale = co_await local_append_contract::request(
            child_assigned_at(103, 101), budget, work);
          stale.units = take(
            co_await drive.lifecycle(append.admit(
              take(append.request_charge(*targets[0], stale)), never)));
          require(
            co_await refused_with(
              append.append(*targets[0], std::move(stale), work),
              drive,
              errc::wrong_context),
            "a batch assigned at a stale end was not refused wrong_context");
          require(
            segments[0]->progress()->reserved == end,
            "a batch assigned at a stale end moved its segment");
      });
}

// Seeded concurrent requests holding units, to two segments: none is refused
// but those given up, and each segment's accepted requests are assigned
// consecutively.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> overlapping_submissions(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::uint64_t seed,
  std::uint32_t rounds) {
    constexpr byte_count family{4_MiB};
    constexpr std::uint32_t in_flight = 4;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.segments = 2, .requests = in_flight, .admission = family},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, in_flight, family)};
          require(
            co_await submission_charge(
              append, *targets[1], child_wire(100, 2), budget, work)
              == client.charge,
            "the two segments price a request differently");
          seeded_stream drawn{seed};
          const auto draw = [&drawn] { return drawn.next(); };
          std::array<std::uint64_t, 2> submitted{0, 0}, accepted{0, 0};
          seastar::abort_source never;
          for (std::uint32_t round = 0; round != rounds; ++round) {
              const auto count = 1 + draw() % in_flight;
              const bool hold = draw() % 2 == 0;
              struct offer final {
                  std::uint32_t segment{0};
                  std::unique_ptr<codec::cooperative_work> account;
                  std::unique_ptr<seastar::abort_source> source;
                  std::optional<local_append_interest_stages> stages;
                  bool given_up{false};
              };
              std::vector<offer> offers(count);
              for (auto& each : offers) {
                  each.segment = static_cast<std::uint32_t>(draw() % 2);
                  each.given_up = draw() % 4 == 0;
              }
              std::vector<local_append_request> requests;
              for (auto& each : offers) {
                  const auto k = each.segment;
                  requests.push_back(
                    co_await client.request(
                      child_wire(100 + submitted[k]++, k + 1)));
              }
              {
                  std::unique_ptr<local_append_test_access::held_order> head;
                  if (hold)
                      head = co_await access::hold_order(append, *targets[0]);
                  for (std::size_t i = 0; i != count; ++i) {
                      auto& each = offers[i];
                      each.account = std::make_unique<codec::cooperative_work>(
                        work.policy(), never);
                      each.source = std::make_unique<seastar::abort_source>();
                      each.stages.emplace(append.append(
                        *targets[each.segment],
                        std::move(requests[i]),
                        *each.account,
                        *each.source));
                      if (each.given_up) each.source->request_abort();
                  }
              }
              for (auto& each : offers) {
                  const auto k = each.segment;
                  auto decision = co_await drive.lifecycle(
                    std::move(each.stages->accepted));
                  auto outcome = co_await drive.lifecycle(
                    std::move(each.stages->result));
                  if (!decision.accepted()) {
                      require(
                        each.given_up && decision.failure.error()
                          && decision.failure.error()->code() == errc::aborted,
                        "a request holding units was refused, or refused "
                        "other than for giving up");
                      continue;
                  }
                  ++accepted[k];
                  // A caller that gave up after acceptance learns nothing.
                  if (!outcome) {
                      require(
                        each.given_up
                          && outcome.error().code() == errc::aborted,
                        "an accepted request's result failed");
                      continue;
                  }
                  const auto& receipt = durable(*outcome);
                  const auto begin
                    = receipt.batch.context.logical_span().begin().value();
                  require(
                    begin == 100 + accepted[k] - 1,
                    "a segment's requests were not assigned consecutively "
                    "in the order it took them");
              }
              // A given-up request may still be forming: wait for every
              // formation first.
              constexpr runtime::monotonic_duration poll{10'000'000};
              for (std::uint32_t i = 0; i != 1000 && append.forming() != 0; ++i)
                  co_await probe(
                    drive, timer, Clock::now().checked_add(poll).value());
              require(append.forming() == 0, "accepted requests never formed");
              co_await covered<Clock>(append, drive, timer);
              for (std::uint32_t k = 0; k != 2; ++k) {
                  const auto end
                    = segments[k]->progress()->reserved.logical.value();
                  if (end != 100 + accepted[k])
                      throw std::runtime_error(
                        "segment " + std::to_string(k) + " ends at "
                        + std::to_string(end) + " after "
                        + std::to_string(accepted[k])
                        + " accepted requests in round "
                        + std::to_string(round));
              }
          }
      });
}

// An assignment the caller gave up while waiting burns no offset: the next
// request is assigned the same offsets.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> room_wait_burns_nothing(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr byte_count family{8_MiB};
    constexpr std::size_t value = 20'000;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1,
       .wal_capacity = byte_count{64_KiB},
       .requests = 4,
       .admission = family},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          const auto charge = co_await submission_charge(
            append,
            *targets[0],
            valued_wire(100, value),
            budget,
            work,
            large_width);
          require(
            4 * charge.value() <= family.value(),
            "the admission family holds fewer requests than the case makes");
          holder client{append, budget, work, drive, charge};
          seastar::abort_source never, given_up;
          codec::cooperative_work waiting_work{work.policy(), never};
          codec::cooperative_work next_work{work.policy(), never};
          std::vector<local_append_stages> first;
          std::optional<local_append_interest_stages> next;
          {
              auto formation = co_await access::hold_formation(append);
              for (std::uint64_t logical = 100; logical != 102; ++logical) {
                  first.push_back(append.append(
                    *targets[0],
                    co_await client.request(
                      valued_wire(logical, value), large_width),
                    work));
                  co_await require_accepted(first.back(), drive);
              }
              const auto empty = segments[0]->progress()->reserved;
              const auto waiting = [&] {
                  return access::frozen_waiters(append, *targets[0]) == 1;
              };
              auto gives_up = append.append(
                *targets[0],
                co_await client.request(valued_wire(102, value), large_width),
                waiting_work,
                given_up);
              co_await yield_until(
                waiting, "a request with no room in its set did not wait");
              require(
                append.forming() == 2, "a request with no room joined its set");
              given_up.request_abort();
              co_await yield_until(
                [&] { return gives_up.accepted.available(); },
                "a request given up waiting for room was not refused at once");
              const auto refused = co_await std::move(gives_up.accepted);
              const auto outcome = co_await drive.lifecycle(
                std::move(gives_up.result));
              require(
                !refused.accepted() && refused.failure.error()
                  && refused.failure.error()->code() == errc::aborted && outcome
                  && outcome->status == local_append_status::not_written
                  && access::frozen_waiters(append, *targets[0]) == 0
                  && segments[0]->progress()->reserved == empty,
                "a request given up waiting for room left a trace");
              next.emplace(append.append(
                *targets[0],
                co_await client.request(valued_wire(102, value), large_width),
                next_work,
                never));
              co_await yield_until(
                waiting, "the next request did not wait for room");
          }
          for (auto& stages : first)
              static_cast<void>(co_await durable_result(stages, drive));
          const auto decision = co_await drive.lifecycle(
            std::move(next->accepted));
          const auto outcome = co_await drive.lifecycle(
            std::move(next->result));
          require(
            decision.accepted() && outcome
              && durable(*outcome).batch.context.logical_span().begin()
                   == model::range_logical_end{102},
            "the request after a given-up one did not take its offsets");
      });
}

#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION) && !defined(SEASTAR_DEBUG)
// One allocation failure on the synchronous path of a submission holding units
// that joins a forming member: a refusal has no effect, and no failure is
// swallowed with the request accepted. Returns whether the cut was reached.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<bool> submission_allocation_cut(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::size_t at) {
    constexpr byte_count family{4_MiB};
    bool injected = false;
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 1, .requests = 4, .admission = family},
      [&](auto& append, auto&, auto& segments, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, 3, family)};
          const auto empty = segments[0]->progress()->reserved;
          auto formation = co_await access::hold_formation(append);
          auto first = append.append(
            *targets[0], co_await client.request(child_wire(100)), work);
          co_await require_accepted(first, drive);
          auto input = co_await client.request(child_wire(101));
          auto& injector = seastar::memory::local_failure_injector();
          auto cancel = seastar::defer(
            [&injector] noexcept { injector.cancel(); });
          auto stages = uninterrupted([&] {
              injector.fail_after(at);
              auto output = append.append(*targets[0], std::move(input), work);
              injected = injector.failed();
              injector.cancel();
              return output;
          });
          const auto decision = co_await drive.lifecycle(
            std::move(stages.accepted));
          formation.return_all();
          const auto kept = co_await drive.lifecycle(std::move(first.result));
          const auto outcome = co_await drive.lifecycle(
            std::move(stages.result));
          require(
            !injected || !decision.accepted(),
            "an allocation failure in a submission's acceptance was "
            "swallowed and the request accepted");
          if (!decision.accepted()) {
              require(
                outcome.status == local_append_status::not_written
                  && durable(kept).block.records.bytes().begin() == empty.bytes,
                "a refused join failed or moved the forming member");
              const auto next = co_await client.settle(
                *targets[0], child_wire(101));
              require(
                next.batch.context.logical_span().begin()
                    == model::range_logical_end{101}
                  && follows(durable(kept), next),
                "an allocation failure in acceptance left a hole");
              co_return;
          }
          require(
            outcome.status == local_append_status::durable
              && kept.status == local_append_status::durable,
            "a request accepted with no allocation failing was not durable "
            "with the member before it");
          const auto next = co_await client.settle(
            *targets[0], child_wire(102));
          require(
            next.batch.context.logical_span().begin()
              == model::range_logical_end{102},
            "the request after two durable ones was misplaced");
      });
    co_return injected;
}
#endif

#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
// The allocations of one warm acceptance of a submission holding units: every
// later member of a set counts at most `joining`, whatever the set's size.
// Counted by Seastar's allocator, which only its builds have.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> acceptance_allocations(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::uint32_t members,
  std::uint32_t segments,
  byte_count family,
  std::uint64_t first,
  std::uint64_t joining) {
    co_await with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.segments = segments, .requests = members, .admission = family},
      [&](auto& append, auto&, auto&, auto& targets, auto& work)
        -> seastar::future<> {
          using access = local_append_test_access;
          holder client{
            append,
            budget,
            work,
            drive,
            co_await holder_charge(
              append, *targets[0], budget, work, members, family)};
          // Warm: streams open, and pools have served these sizes.
          std::array<std::uint64_t, 2> next{100, 100};
          for (std::uint32_t round = 0; round != 2; ++round)
              for (std::uint32_t k = 0; k != segments; ++k)
                  static_cast<void>(co_await client.settle(
                    *targets[k], child_wire(next[k]++, k + 1)));
          co_await covered<Clock>(append, drive, timer);
          std::vector<local_append_request> requests;
          for (std::uint32_t i = 0; i != members; ++i) {
              const auto k = i % segments;
              requests.push_back(
                co_await client.request(child_wire(next[k]++, k + 1)));
          }
          std::vector<local_append_stages> offered;
          offered.reserve(members);
          std::vector<std::uint64_t> counted;
          std::vector<std::int64_t> reserved;
          counted.reserve(members);
          reserved.reserve(members);
          seastar::abort_source never;
          std::deque<codec::cooperative_work> accounts;
          {
              auto formation = co_await access::hold_formation(append);
              for (std::uint32_t i = 0; i != members; ++i) {
                  const auto k = i % segments;
                  auto& account = accounts.emplace_back(work.policy(), never);
                  const auto taken = budget.snapshot().accepted;
                  const auto before = seastar::memory::stats().mallocs();
                  offered.push_back(uninterrupted([&] {
                      return append.append(
                        *targets[k], std::move(requests[i]), account);
                  }));
                  counted.push_back(
                    seastar::memory::stats().mallocs() - before);
                  // The reservations it took, kept or adopted into another.
                  reserved.push_back(
                    static_cast<std::int64_t>(budget.snapshot().accepted)
                    - static_cast<std::int64_t>(taken));
                  require(
                    offered.back().accepted.available(),
                    "an acceptance with nothing to wait for suspended");
                  co_await require_accepted(offered.back(), drive);
              }
          }
          for (auto& stages : offered)
              static_cast<void>(co_await durable_result(stages, drive));
          for (std::size_t i = 0; i != counted.size(); ++i)
              std::printf(
                "acceptance %zu of %" PRIu32 " in %" PRIu32
                " segments: %" PRIu64 " allocations, %" PRId64
                " reservations\n",
                i,
                members,
                segments,
                counted[i],
                reserved[i]);
          // Every joining member allocates the same, whatever the set's size.
          const auto beside = [&](std::size_t i) {
              return static_cast<std::int64_t>(counted[i]) - reserved[i];
          };
          for (std::size_t i = segments + 1; i < counted.size(); ++i)
              if (beside(i) != beside(segments))
                  throw std::runtime_error(
                    "acceptance " + std::to_string(i) + " allocated "
                    + std::to_string(beside(i))
                    + " times beside its reservations, where the first join "
                      "allocated "
                    + std::to_string(beside(segments)));
          for (std::size_t i = 0; i != counted.size(); ++i) {
              const bool opens = i < segments;
              const auto pinned = opens ? first : joining;
              if (counted[i] > pinned)
                  throw std::runtime_error(
                    "acceptance " + std::to_string(i) + " allocated "
                    + std::to_string(counted[i]) + " times, pinned at "
                    + std::to_string(pinned));
          }
      });
}
#endif

} // namespace kwaque::storage::testing::local_append_contract
