#pragma once

#include "src/runtime/file_error.h"
#include "src/storage/local_metadata_layout.h"
#include "src/storage/recovery_inventory.h"
#include "src/storage/recovery_plan.h"
#include "src/storage/recovery_publication.h"
#include "src/storage/recovery_seal.h"
#include "src/storage/retry_lookup.h"
#include "src/storage/segment_leaf.h"
#include "src/storage/sparse_index.h"
#include "src/storage/tests/local_store_walks.h"
#include "src/storage/tests/retry_test_support.h"
#include "src/storage/tests/seeded_stream.h"
#include "src/storage/tests/segment_scan_contract.h"
#include "src/storage/tests/wal_test_support.h"

#include <seastar/core/chunked_vector.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/defer.hh>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace kwaque::storage {
// What a contract asks of a decision log that no caller may.
class recovery_decision_log_test_access final {
public:
    template<typename Log>
    static seastar::future<runtime::result<recovery_decision_outcome>> persist(
      Log& log,
      local_recovery_decision value,
      storage_alignment alignment,
      codec::cooperative_work& work) {
        auto entered = co_await log.enter(work, nullptr);
        if (!entered) co_return runtime::failure(entered.error());
        const auto taken = std::move(*entered);
        co_return co_await log.persist(value, alignment, work);
    }
};
} // namespace kwaque::storage

namespace kwaque::storage::testing::recovery_contract {
using installation_contract::descriptor;
using installation_contract::origin;
using installation_contract::segment;
using installation_contract::segment_head;
using reader_contract::active_boundary;
using reader_contract::chain_control;
using reader_contract::put_wal;
using reader_contract::sealed_boundary;
using reader_contract::wal;
using scan_contract::descriptor_b;
using scan_contract::head_control;
using scan_contract::interleaved;
using scan_contract::origin_b;
using scan_contract::seed_targets;
using scan_contract::segment_b;
using scan_contract::segment_head_b;
using segment_scan_contract::active_a;
using segment_scan_contract::block_a;
using segment_scan_contract::data_path;
using store_contract::limits;
using store_contract::read_bytes;
using store_contract::require;
using store_contract::take;
using store_contract::write_bytes;

inline recovery_target target_a(
  std::optional<local_footer_reference> pin = std::nullopt,
  local_object_state state = local_object_state::active,
  std::uint64_t generation = 1) {
    return {
      descriptor(),
      segment_head(),
      origin(),
      state,
      local_publication_generation::make(generation).value(),
      pin};
}
inline recovery_target target_b() {
    return {
      descriptor_b(),
      segment_head_b(),
      origin_b(),
      local_object_state::active,
      local_publication_generation::make(1).value(),
      std::nullopt};
}
// Fixture scan limits; the tail window holds every PREPARE.
inline recovery_merge_limits merge_limits(std::uint32_t cursors = 2) {
    return {
      scan_contract::scan_limits(),
      segment_scan_contract::scan_limits(),
      cursors,
      16,
      8,
      byte_count{storage::detail::recovery_write_bytes},
      256,
      byte_count{1_MiB}};
}
inline std::string segment_b_bytes() {
    return local_fixture::read("data_header_b")
           + local_fixture::read("block_b1") + local_fixture::read("footer_b");
}
// A PREPARE of the head file wal(1), independently framed; by default its
// stamps certify nothing. A segment's first request is appended at 1 ns, every
// later one at 2 ns.
inline std::string prepare_at(
  std::string child,
  std::uint64_t wal_position,
  segment_context target,
  std::uint64_t physical,
  std::uint64_t position,
  std::int64_t append_time = 1,
  std::uint64_t certified = 4096,
  std::uint64_t wal_certified = 4096) {
    return wal_wire(
      std::move(child),
      {wal_write_context::make(
         wal(1), alignment(4096), runtime::file_position{wal_position})
         .value(),
       runtime::file_position{4096},
       segment_write_context::make(
         target,
         alignment(4096),
         model::segment_relative_end{physical},
         runtime::file_position{position})
         .value(),
       runtime::file_position{4096},
       model::range_routing_epoch::make(1).value(),
       batch_expected()},
      32,
      wal_prepare_stamps{
        true,
        runtime::wall_time{append_time},
        runtime::file_position{certified},
        runtime::file_position{wal_certified}});
}

inline std::string name(const segment_context& value) {
    if (value == segment()) return "A";
    if (value == segment_b()) return "B";
    return "?";
}
inline std::string number(std::uint64_t value) { return std::to_string(value); }
inline std::string stop_name(segment_scan_stop stop) {
    switch (stop) {
    case segment_scan_stop::end:
        return "end";
    case segment_scan_stop::unwritten:
        return "unwritten";
    case segment_scan_stop::torn:
        return "torn";
    case segment_scan_stop::corrupt:
        return "corrupt";
    case segment_scan_stop::malformed:
        return "malformed";
    case segment_scan_stop::foreign:
        return "foreign";
    }
    return "?";
}
inline std::string verdict_name(segment_scan_verdict verdict) {
    switch (verdict) {
    case segment_scan_verdict::clean:
        return "clean";
    case segment_scan_verdict::uncertified_tail:
        return "tail";
    case segment_scan_verdict::corrupt:
        return "corrupt";
    }
    return "?";
}
// One line per item, so whole enumerations compare as text.
inline std::string describe(const recovery_item& item) {
    return std::visit(
      [](const auto& value) -> std::string {
          using T = std::remove_cvref_t<decltype(value)>;
          if constexpr (std::is_same_v<T, recovery_slot_report>) {
              auto out = "slot " + name(value.segment) + " "
                         + number(value.position.value()) + " "
                         + std::string{value.matched->label};
              if (value.begin)
                  out += " w" + number(value.begin->position().value());
              return out;
          } else if constexpr (std::is_same_v<T, recovery_unresolved_report>) {
              return "unresolved w" + number(value.begin.position().value())
                     + (value.resolution == wal_target_resolution::unknown ? " unknown" : " misplaced");
          } else if constexpr (std::is_same_v<T, recovery_region_report>) {
              return "region "
                     + (value.wal ? "wal" + number(value.wal->bytes()[15])
                                  : name(*value.segment))
                     + " " + number(value.begin.value()) + "-"
                     + number(value.end.value()) + " "
                     + std::string{value.matched->label};
          } else if constexpr (std::is_same_v<T, recovery_segment_report>) {
              return "segment " + name(value.segment) + " boundary="
                     + (value.boundary
                          ? number(value.boundary->footer.position().value())
                          : std::string{"-"})
                     + " " + (value.scanned ? stop_name(value.stop) : "cold")
                     + " " + verdict_name(value.verdict)
                     + " sat=" + number(value.satisfied)
                     + " fo=" + number(value.footer_only)
                     + " mat=" + number(value.materialize)
                     + " cand=" + number(value.candidates)
                     + " suf=" + number(value.suffix)
                     + " conf=" + number(value.conflicts)
                     + " unres=" + number(value.unresolved);
          } else if constexpr (std::is_same_v<T, recovery_run_report>) {
              return "run " + name(value.segment) + " "
                     + number(value.begin.value()) + "-"
                     + number(value.end.value())
                     + " sat=" + number(value.satisfied)
                     + " mat=" + number(value.materialize)
                     + " cand=" + number(value.candidates)
                     + " conf=" + number(value.conflicts)
                     + " fo=" + number(value.footer_only)
                     + " suf=" + number(value.suffix);
          } else {
              return "obligation " + name(value.segment)
                     + " sat=" + number(value.satisfied)
                     + " pinned=" + number(value.pinned)
                     + (value.first_pinned
                          ? " first=w"
                              + number(value.first_pinned->position().value())
                          : std::string{});
          }
      },
      item);
}

struct kept_items final {
    std::vector<recovery_item>* out;
    seastar::future<runtime::result<bool>>
    operator()(const recovery_item& item) const {
        out->push_back(item);
        return seastar::make_ready_future<runtime::result<bool>>(true);
    }
};

// Records every item, and stops after `stop_after` items.
struct record final {
    std::vector<std::string>* out;
    recovery_planner* planner{nullptr};
    std::size_t stop_after{std::numeric_limits<std::size_t>::max()};
    std::size_t* seen;
    seastar::future<runtime::result<bool>>
    operator()(const recovery_item& item) const {
        out->push_back(describe(item));
        if (planner)
            if (auto observed = planner->observe(item); !observed)
                return seastar::make_ready_future<runtime::result<bool>>(
                  runtime::failure(observed.error()));
        ++*seen;
        return seastar::make_ready_future<runtime::result<bool>>(
          *seen < stop_after);
    }
};

template<typename Backend, typename Owner, typename Driver>
seastar::future<runtime::result<recovery_merge_result>> merge(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  table_view<recovery_target> targets,
  std::vector<std::string>& out,
  Driver drive,
  std::uint32_t cursors = 2,
  std::optional<recovery_resume> resume = std::nullopt,
  std::size_t stop_after = std::numeric_limits<std::size_t>::max(),
  const local_shard_control& control = head_control(),
  recovery_planner* planner = nullptr,
  recovery_tails* tails = nullptr,
  recovery_writes writes = recovery_writes::none) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array specs{spec};
    std::size_t seen = 0;
    co_return co_await drive.lifecycle(reconcile_local_recovery(
      files,
      owner,
      std::span<const local_device_spec>{specs},
      spec,
      0,
      control,
      std::nullopt,
      targets,
      budget,
      merge_limits(cursors),
      work,
      record{&out, planner, stop_after, &seen},
      writes,
      resume,
      tails));
}

// Writes `tail` as a start's writing pass does: it must reach the boundary its
// proving pass found, or the bytes changed under recovery (wrong_context).
template<typename Backend, typename Owner>
seastar::future<runtime::result<void>> write_tail(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  const recovery_tails& tails,
  const recovery_tail& tail,
  workload_budget& budget,
  codec::cooperative_work& work) {
    using member = detail::recovery_tail_member;
    struct writing final {
        const recovery_tail* tail;
        std::optional<runtime::operation_error> failure{};
        bool reached{false};
        static seastar::future<runtime::result<bool>> told() {
            return seastar::make_ready_future<runtime::result<bool>>(true);
        }
        auto slot(const member&, const detail::recovery_tail_slot&) {
            return told();
        }
        auto wait(const member&, const detail::recovery_tail_slot&) {
            return told();
        }
        auto cover(const member&, bool, bool) { return told(); }
        auto uncover(const member&) { return told(); }
        auto region(const member&, const detail::recovery_tail_region&) {
            return told();
        }
        auto prepare(const member&, const recovery_tail_prepare&) {
            return told();
        }
        auto
        finished(const member&, const detail::recovery_tail_outcome& walked) {
            const auto& kept = tail->boundary;
            reached = walked.boundary.has_value() == kept.has_value()
                      && (!kept || walked.boundary->footer == kept->footer);
            return told();
        }
        bool failed(const member&, const runtime::operation_error& why) {
            failure = why;
            return false;
        }
    } handler{&tail};
    const auto& history = tail.history;
    const std::array members{member{
      0,
      &tail.span,
      wal_target{
        history.segment,
        history.alignment,
        history.data_start,
        history.profile,
        tail.device},
      &tail,
      &spec}};
    auto passed = co_await detail::run_recovery_tail_pass(
      files,
      owner,
      spec,
      0,
      tails,
      table_view<member>{members},
      recovery_writes::rewrite,
      budget,
      work,
      handler);
    if (!passed) co_return runtime::failure(passed.error());
    if (!handler.reached)
        co_return runtime::failure(detail::path_error(errc::wrong_context));
    co_return runtime::result<void>{};
}

// A3's and A4's PREPAREs, with the later fixtures.
inline std::string prepare_a3();
inline std::string prepare_a4(std::uint64_t physical = 3);

// The store merge_pass reads: segments A and B interleaved in one head.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> seed_interleaved(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    co_await write_bytes(files, data_path(spec, segment()), active_a(), drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
}

// A read that fails is unavailability, never an end: the merge fails with the
// read's own error.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> failed_read(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  std::string_view regions,
  Driver drive) {
    const std::array targets{target_a(), target_b()};
    std::vector<std::string> out;
    auto merged = co_await merge(
      files, owner, spec, budget, targets, out, drive);
    require(
      !merged && merged.error().code() == errc::io_failure
        && recovery_failure_verdict(merged.error().code())
             == recovery_store_verdict::unavailable
        && std::none_of(
          out.begin(),
          out.end(),
          [regions](const auto& line) { return line.starts_with(regions); }),
      "a failed read ended a file's content");
}

// One pass over the WAL; a stopped enumeration resumes exactly where it stopped
// while its inputs are unchanged.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> merge_pass(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    require(
      prepare_at(local_fixture::read("child_a1"), 4096, segment(), 0, 4096)
          == local_fixture::read("prepare_a1")
        && prepare_at(
             local_fixture::read("child_a2"), 12288, segment(), 1, 4495, 2)
             == local_fixture::read("prepare_a2"),
      "PREPAREs are not framed as the fixtures");
    co_await write_bytes(files, data_path(spec, segment()), active_a(), drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    const std::array targets{target_a(), target_b()};
    const std::vector<std::string> expected{
      "region wal1 4096-16384 @content",
      "slot A 4096 @satisfied w4096",
      "slot A 4495 @satisfied w12288",
      "region A 4096-8192 @content",
      "segment A boundary=4894 end clean sat=2 fo=0 mat=0 cand=0 suf=0 "
      "conf=0 unres=0",
      "slot B 4096 @satisfied w8192",
      "region B 4096-8192 @content",
      "segment B boundary=4535 end clean sat=1 fo=0 mat=0 cand=0 suf=0 "
      "conf=0 unres=0",
      "obligation A sat=2 pinned=0",
      "obligation B sat=1 pinned=0"};
    std::vector<std::string> out;
    auto result = take(
      co_await merge(files, owner, spec, budget, targets, out, drive));
    require(
      out == expected && !result.resume && result.delivered == expected.size()
        && result.reloads == 0 && result.wal.prepares == 3
        && result.wal.content_end
        && result.wal.content_end->position().value() == 16384,
      "one merge pass did not join every copy");
    // One open walk still reads each segment once, in one run.
    out.clear();
    result = take(
      co_await merge(files, owner, spec, budget, targets, out, drive, 1));
    require(
      out == expected && result.reloads == 0,
      "one walk changed the merge or reread a segment");

    // A stopped enumeration resumes after its last delivered item.
    out.clear();
    result = take(
      co_await merge(
        files, owner, spec, budget, targets, out, drive, 1, std::nullopt, 3));
    require(
      out.size() == 3 && result.resume && result.resume->items == 3
        && result.delivered == 3,
      "a stopped enumeration did not return its resume point");
    const auto token = *result.resume;
    result = take(
      co_await merge(
        files, owner, spec, budget, targets, out, drive, 2, token));
    require(
      out == expected && !result.resume
        && result.delivered == expected.size() - 3,
      "a resumed enumeration repeated or lost items");
    // A token binds every object and generation it was derived from.
    const std::array republished{
      target_a(std::nullopt, local_object_state::active, 2), target_b()};
    auto stale = co_await merge(
      files, owner, spec, budget, republished, out, drive, 2, token);
    require(
      !stale && stale.error().code() == errc::wrong_context,
      "a token survived a new publication generation");
    auto other_head = head_control();
    other_head.wal_head->header_digest = codec::immutable_object_digest{
      exact_digest("another header")};
    stale = co_await merge(
      files,
      owner,
      spec,
      budget,
      targets,
      out,
      drive,
      2,
      token,
      std::numeric_limits<std::size_t>::max(),
      other_head);
    require(
      !stale && stale.error().code() == errc::wrong_context,
      "a token survived another WAL head");
    require(
      (co_await read_bytes(files, data_path(spec, segment()), drive))
        == active_a(),
      "merging changed segment bytes");

    // With one walk open, B's walk closes A's, and A's reopens at its last
    // verified footer: only the reload count differs.
    co_await write_bytes(
      files,
      data_path(spec, segment()),
      active_a() + std::string(4096, '\0'),
      drive);
    co_await put_wal(files, spec, wal(1), interleaved() + prepare_a3(), drive);
    const std::array reordered{target_b(), target_a()};
    const auto control = head_control();
    const std::array specs{spec};
    constexpr std::array widths{1U, 2U, maximum_recovery_cursors};
    std::array<std::vector<std::string>, widths.size()> served;
    std::array<std::uint32_t, widths.size()> reloads{};
    for (std::size_t w = 0; w != widths.size(); ++w) {
        const auto cursors = widths[w];
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        auto limits = merge_limits(cursors);
        limits.pending = 2;
        std::size_t seen = 0;
        auto& out = served[w];
        reloads[w] = take(
                       co_await drive.lifecycle(reconcile_local_recovery(
                         files,
                         owner,
                         std::span<const local_device_spec>{specs},
                         spec,
                         0,
                         control,
                         std::nullopt,
                         reordered,
                         budget,
                         limits,
                         work,
                         record{
                           &out,
                           nullptr,
                           std::numeric_limits<std::size_t>::max(),
                           &seen},
                         recovery_writes::none)))
                       .reloads;
    }
    require(
      served[0] == served[1] && served[0] == served[2] && reloads[0] == 1
        && reloads[1] == 0 && reloads[2] == 0
        && std::count_if(
             served[0].begin(),
             served[0].end(),
             [](const auto& line) { return line.starts_with("slot A 8192 "); })
             == 1,
      "a walk closed by another changed the merge or was not reopened");
}

// Per-segment order, pinned evidence, sealed extents, candidates, suffixes
// and damage, each from scanned bytes.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> merge_cases(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto a = data_path(spec, segment());
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    const auto header = local_fixture::read("wal_header");
    const auto header_a = local_fixture::read("data_header_a");
    struct merge_case final {
        std::string segment_a, wal;
        std::optional<local_footer_reference> pin;
        local_object_state state;
        std::vector<std::string> a_items;
        const char* message;
    };
    const std::array cases{
      // A2's PREPARE before A1's: the earlier target is out of WAL order.
      merge_case{
        active_a(),
        header
          + prepare_at(
            local_fixture::read("child_a2"), 4096, segment(), 1, 4495, 2)
          + prepare_at(
            local_fixture::read("child_a1"), 8192, segment(), 0, 4096),
        std::nullopt,
        local_object_state::active,
        {"slot A 4096 @block_out_of_order w8192",
         "slot A 4096 @footer_only",
         "slot A 4495 @satisfied w4096",
         "region A 4096-8192 @content",
         "segment A boundary=4894 end clean sat=1 fo=1 mat=0 cand=0 suf=0 "
         "conf=1 unres=0"},
        "a non-increasing target was not a conflict"},
      // Slots inside the pinned footer's history get a layout check only.
      merge_case{
        active_a(),
        interleaved(),
        active_boundary(),
        local_object_state::active,
        {"slot A 4096 @satisfied_pinned w4096",
         "slot A 4495 @satisfied_pinned w12288",
         "region A 4096-8192 @content",
         "segment A boundary=4894 end clean sat=2 fo=0 mat=0 cand=0 suf=0 "
         "conf=0 unres=0"},
        "pinned evidence was scanned again"},
      // A sealed extent is cold: its root pins every slot below it.
      merge_case{
        active_a() + local_fixture::read("sealed_a"),
        interleaved(),
        sealed_boundary(),
        local_object_state::sealed,
        {"slot A 4096 @satisfied_pinned w4096",
         "slot A 4495 @satisfied_pinned w12288",
         "segment A boundary=- cold clean sat=2 fo=0 mat=0 cand=0 suf=0 "
         "conf=0 unres=0"},
        "a sealed extent was read or its slots lost"},
      // No block was ever written: each PREPARE fills its slot past the end.
      merge_case{
        header_a,
        interleaved(),
        std::nullopt,
        local_object_state::active,
        {"slot A 4096 @materialize w4096",
         "slot A 4495 @materialize w12288",
         "region A 4096-8192 @materialized",
         "segment A boundary=4894 end clean sat=0 fo=0 mat=2 cand=0 suf=0 "
         "conf=0 unres=0"},
        "PREPAREs whose blocks were never written were not filled"},
      // A1's block survives without a footer: A2 is filled, the footer derived.
      merge_case{
        header_a + local_fixture::read("block_a1")
          + std::string(8192 - 4495, '\0'),
        interleaved(),
        std::nullopt,
        local_object_state::active,
        {"slot A 4096 @adopt w4096",
         "slot A 4495 @materialize w12288",
         "region A 4495-8192 @materialized",
         "region A 4096-4495 @content",
         "segment A boundary=4894 end clean sat=0 fo=0 mat=2 cand=0 suf=0 "
         "conf=0 unres=0"},
        "a block before damage and a lost one were not published"},
      // Without A1's PREPARE its block is a suffix, and A2 stays a candidate.
      merge_case{
        header_a + local_fixture::read("block_a1")
          + std::string(8192 - 4495, '\0'),
        header
          + prepare_at(
            local_fixture::read("child_a2"), 4096, segment(), 1, 4495, 2)
          + local_fixture::read("prepare_b1"),
        std::nullopt,
        local_object_state::active,
        {"slot A 4495 @candidate w4096",
         "slot A 4096 @suffix_unsourced",
         "region A 4495-8192 @uncertified_tail",
         "region A 4096-4495 @content",
         "segment A boundary=- unwritten tail sat=0 fo=0 mat=0 cand=1 suf=1 "
         "conf=0 unres=0"},
        "a PREPARE after a block without its own was filled"},
      // After a lost segment-placed group, the next request stays a candidate.
      merge_case{
        header_a + local_fixture::read("block_a1")
          + std::string(8192 - 4495, '\0'),
        header + local_fixture::read("prepare_a1")
          + local_fixture::read("prepare_b1")
          + prepare_at(data_child(102), 12288, segment(), 2, 8192, 2),
        std::nullopt,
        local_object_state::active,
        {"slot A 4096 @adopt w4096",
         "slot A 8192 @candidate w12288",
         "region A 4495-8192 @materialized",
         "region A 4096-4495 @content",
         "segment A boundary=4495 end clean sat=0 fo=0 mat=1 cand=1 suf=0 "
         "conf=0 unres=0"},
        "a run before a lost group was not closed, or a slot after it filled"},
      // A certified segment-placed group, damaged: proven corrupt.
      merge_case{
        segment_scan_contract::active_a().substr(0, 4495)
          + std::string(4894 - 4495, '\0')
          + segment_scan_contract::active_a().substr(4894)
          + std::string(4096, '\0'),
        header + prepare_at(data_child(102), 4096, segment(), 2, 8192, 2, 8192)
          + local_fixture::read("prepare_b1"),
        std::nullopt,
        local_object_state::active,
        {"slot A 8192 @candidate w4096",
         "slot A 4096 @suffix_unsourced",
         "region A 4495-12288 @corruption",
         "region A 4096-4495 @content",
         "segment A boundary=- unwritten corrupt sat=0 fo=0 mat=0 cand=1 "
         "suf=1 conf=0 unres=0"},
        "certified damage a later stamp proves was not corruption"},
      // A PREPARE naming the slot a verified footer occupies.
      merge_case{
        active_a(),
        header + local_fixture::read("prepare_a1")
          + prepare_at(
            local_fixture::read("child_a2"), 8192, segment(), 1, 4894, 2),
        std::nullopt,
        local_object_state::active,
        {"slot A 4096 @satisfied w4096",
         "slot A 4495 @footer_only",
         "slot A 4894 @covered_misplaced w8192",
         "region A 4096-8192 @content",
         "segment A boundary=4894 end clean sat=1 fo=1 mat=0 cand=0 suf=0 "
         "conf=1 unres=0"},
        "a PREPARE naming a footer's slot was not a conflict"},
    };
    for (const auto& test : cases) {
        co_await write_bytes(files, a, test.segment_a, drive);
        co_await put_wal(files, spec, wal(1), test.wal, drive);
        const std::array targets{target_a(test.pin, test.state), target_b()};
        std::vector<std::string> out;
        take(co_await merge(files, owner, spec, budget, targets, out, drive));
        std::vector<std::string> a_items;
        for (const auto& line : out)
            if (
              line.starts_with("slot A") || line.starts_with("region A")
              || line.starts_with("segment A"))
                a_items.push_back(line);
        require(a_items == test.a_items, test.message);
        require(
          (co_await read_bytes(files, a, drive)) == test.segment_a,
          "merging changed segment bytes");
    }
    // PREPAREs past a sealed extent were discarded: no conflict, no pin.
    {
        const auto sealed = active_a() + local_fixture::read("sealed_a");
        co_await write_bytes(files, a, sealed, drive);
        co_await put_wal(
          files,
          spec,
          wal(1),
          interleaved() + prepare_a3() + prepare_a4(),
          drive);
        const std::array targets{
          target_a(sealed_boundary(), local_object_state::sealed), target_b()};
        auto planner = take(recovery_planner::make(targets, budget));
        std::vector<std::string> out;
        const auto merged = take(
          co_await merge(
            files,
            owner,
            spec,
            budget,
            targets,
            out,
            drive,
            2,
            std::nullopt,
            std::numeric_limits<std::size_t>::max(),
            head_control(),
            &planner));
        take(planner.finish(merged));
        std::vector<std::string> a_items;
        for (const auto& line : out)
            if (
              line.starts_with("slot A") || line.starts_with("region A")
              || line.starts_with("segment A")
              || line.starts_with("obligation A"))
                a_items.push_back(line);
        const std::vector<std::string> expected{
          "slot A 4096 @satisfied_pinned w4096",
          "slot A 4495 @satisfied_pinned w12288",
          "slot A 8192 @excluded w16384",
          "slot A 12288 @excluded w20480",
          "segment A boundary=- cold clean sat=2 fo=0 mat=0 cand=0 suf=0 "
          "conf=0 unres=0",
          "obligation A sat=4 pinned=0"};
        require(
          a_items == expected,
          "PREPAREs a sealed root left out were a conflict or pinned their "
          "WAL file");
        require(
          planner.segments()[0].action == recovery_plan_action::retain
            && planner.segments()[0].discarded == 2
            && planner.segments()[0].candidates == 0 && planner.ready(),
          "a sealed segment with PREPAREs its seal left out was not kept "
          "as it is");
        require(
          (co_await read_bytes(files, a, drive)) == sealed,
          "merging changed a sealed extent");
    }
    // The same request encoded differently: the copies differ.
    const auto block_a1 = local_fixture::read("block_a1");
    const auto compressed = block_a(101, 1, 4495, true, 2);
    const auto footer_at = 4495 + compressed.size();
    co_await write_bytes(
      files,
      a,
      header_a + block_a1 + compressed
        + footer_wire(
          {scope(100, 102, 0, 2, 4096, footer_at),
           2,
           scope(101, 102, 1, 2, 4495, footer_at),
           segment_scan_contract::times_a(),
           crc(block_a1 + compressed)},
          {segment_scan_contract::history_a(),
           runtime::file_position{footer_at}}),
      drive);
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    const std::array targets{target_a(), target_b()};
    std::vector<std::string> out;
    take(co_await merge(files, owner, spec, budget, targets, out, drive));
    require(
      std::ranges::find(out, "slot A 4495 @differing_copies w12288")
        != out.end(),
      "differing copies of one slot were not compared");
    // The merge keeps only a compared PREPARE's digest, and reads it again to
    // name the differing field.
    {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        const std::array specs{spec};
        std::vector<recovery_item> items;
        take(
          co_await drive.lifecycle(reconcile_local_recovery(
            files,
            owner,
            std::span<const local_device_spec>{specs},
            spec,
            0,
            head_control(),
            std::nullopt,
            targets,
            budget,
            merge_limits(),
            work,
            kept_items{&items},
            recovery_writes::none)));
        const auto differing = std::ranges::find_if(
          items, [](const recovery_item& item) {
              const auto* found = std::get_if<recovery_slot_report>(&item);
              return found && found->position.value() == 4495
                     && found->matched->classification
                          == recovery_classification::conflict;
          });
        require(
          differing != items.end()
            && std::get<recovery_slot_report>(*differing).difference
                 == recovery_copy_difference::length
            && budget.snapshot().bytes == 0,
          "differing copies were not named by their PREPARE read again");
    }
    // A run with a differing block is never written again.
    {
        auto planner = take(recovery_planner::make(targets, budget));
        std::vector<std::string> planned;
        const auto merged = take(
          co_await merge(
            files,
            owner,
            spec,
            budget,
            targets,
            planned,
            drive,
            2,
            std::nullopt,
            std::numeric_limits<std::size_t>::max(),
            head_control(),
            &planner));
        take(planner.finish(merged));
        require(
          planner.segments()[0].rewritten == 0,
          "a slot of a run holding a differing block counted as written "
          "again");
    }
    // One segment named twice is refused by the merge and by the planner,
    // each on the canonical order it keeps.
    {
        const std::array twice{target_a(), target_b(), target_a()};
        std::vector<std::string> refused;
        const auto merged = co_await merge(
          files, owner, spec, budget, twice, refused, drive);
        require(
          !merged && merged.error().code() == errc::invalid_argument
            && refused.empty(),
          "a merge took one segment twice");
        const auto planner = recovery_planner::make(twice, budget);
        require(
          !planner && planner.error().code() == errc::invalid_argument,
          "a planner took one segment twice");
        // So is a catalog that lists one segment twice, before the inventory
        // reads anything.
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        const std::array specs{spec};
        const std::array listed{
          recovery_catalog_entry{descriptor(), segment_head(), origin()},
          recovery_catalog_entry{descriptor_b(), segment_head_b(), origin_b()},
          recovery_catalog_entry{descriptor(), segment_head(), origin()}};
        const auto found = co_await drive.lifecycle(open_recovery_inventory(
          files,
          owner,
          std::span<const local_device_spec>{specs},
          0,
          listed,
          {},
          budget,
          limits(),
          merge_limits().segment,
          work));
        require(
          !found && found.error().code() == errc::invalid_argument
            && budget.snapshot().bytes == 0,
          "an inventory took one segment twice");
    }
}

// With rewrite, the merge writes runs the WAL holds; without, nothing.
template<typename Backend, typename Owner, typename Driver>
seastar::future<recovery_planner> plan(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  table_view<recovery_target> targets,
  Driver drive,
  const local_shard_control& control = head_control(),
  recovery_tails* tails = nullptr,
  recovery_writes writes = recovery_writes::none) {
    auto planner = take(recovery_planner::make(targets, budget));
    std::vector<std::string> out;
    auto merged = take(
      co_await merge(
        files,
        owner,
        spec,
        budget,
        targets,
        out,
        drive,
        2,
        std::nullopt,
        std::numeric_limits<std::size_t>::max(),
        control,
        &planner,
        tails,
        writes));
    take(planner.finish(merged));
    co_return std::move(planner);
}

// Restart plans from damaged bytes keep every byte: the head's content ends at
// its first damage, later intact PREPAREs stay uncertified, and damage below
// certification stops recovery.
template<
  typename Backend,
  typename Owner,
  typename Driver,
  typename Reads = store_contract::uncounted_reads,
  typename Writes = store_contract::uncounted_writes>
seastar::future<> plan_cases(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Reads reads = {},
  Writes writes = {}) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto a = data_path(spec, segment());
    const auto wal_path = take(
      take(local_paths::make(spec.root)).wal(0, wal(1)));
    // A plan made without writes changes nothing, and reads no WAL byte past
    // the header more than once a pass.
    const auto wal_header = local_fixture::read("wal_header").size();
    const auto counted_plan =
      [&](auto&&... args) -> seastar::future<recovery_planner> {
        const auto size
          = take(co_await drive.lifecycle(files.stat(wal_path))).size.value();
        const auto read_before = reads(wal_path);
        const auto written_before = writes();
        auto planned = co_await plan(args...);
        const auto read_after = reads(wal_path);
        const auto written_after = writes();
        require(
          !written_before || *written_after == *written_before,
          "planning wrote to the store");
        if (read_before && read_after) {
            const auto first = std::min(
              {size,
               local_metadata_first_read_bytes.value(),
               store_contract::limits().operation_bytes.value()});
            require(
              *read_after - *read_before
                <= 2 * first + 3 * (size > wal_header ? size - wal_header : 0),
              "planning read a WAL byte more than once a pass");
        }
        co_return planned;
    };
    co_await write_bytes(files, a, active_a(), drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    const std::array targets{target_a(), target_b()};
    const auto expect = [&](
                          const recovery_planner& planned,
                          recovery_plan_action wal_action,
                          std::optional<std::uint64_t> predecessor,
                          recovery_plan_action a_action,
                          bool ready,
                          const char* message) {
        const auto& wal_plan = planned.wal();
        const auto segments = planned.segments();
        require(
          wal_plan.action == wal_action
            && (predecessor
                  ? wal_plan.predecessor
                      && wal_plan.predecessor->position().value() == *predecessor
                  : !wal_plan.predecessor)
            && segments.size() == 2 && segments[0].action == a_action
            && planned.ready() == ready,
          message);
    };

    // A cut-off final PREPARE: the head ends before it.
    auto truncated = interleaved();
    truncated.resize(truncated.size() - 4);
    co_await put_wal(files, spec, wal(1), truncated, drive);
    auto planned = co_await counted_plan(
      files, owner, spec, budget, targets, drive);
    expect(
      planned,
      recovery_plan_action::activate_successor,
      12288,
      recovery_plan_action::publish_recovering,
      true,
      "a torn final PREPARE was not closed by a successor");
    require(
      planned.segments()[0].boundary == active_boundary()
        && planned.segments()[0].candidates == 0,
      "a footer-covered block became a candidate after its PREPARE tore");
    require(
      (co_await read_bytes(files, wal_path, drive)) == truncated,
      "planning changed the head");

    // A tear must land before the PREPARE's child ends; the rest is padding.
    const auto payload = [](std::string_view prepare) {
        return 32 + 168 + get(prepare, 32 + 160, 4);
    };
    const auto a2_payload = payload(local_fixture::read("prepare_a2"));
    const auto b1_payload = payload(local_fixture::read("prepare_b1"));
    require(
      a2_payload > 256 && b1_payload > 256,
      "a tear at 256 would miss the PREPARE payloads");
    // A final PREPARE torn mid-write: zeros from inside its payload to the
    // end of the file.
    auto torn = interleaved();
    std::fill(torn.begin() + 12288 + 256, torn.end(), '\0');
    co_await put_wal(files, spec, wal(1), torn, drive);
    planned = co_await counted_plan(files, owner, spec, budget, targets, drive);
    expect(
      planned,
      recovery_plan_action::activate_successor,
      12288,
      recovery_plan_action::publish_recovering,
      true,
      "a torn final record was not closed by a successor");

    // A zeroed span in the second PREPARE: the head ends at the damage.
    auto middle = interleaved();
    std::fill(middle.begin() + 8192 + 256, middle.begin() + 8192 + 512, '\0');
    co_await put_wal(files, spec, wal(1), middle, drive);
    std::vector<std::string> out;
    auto merged = take(
      co_await merge(files, owner, spec, budget, targets, out, drive));
    require(
      merged.wal.content_end
        && merged.wal.content_end->position().value() == 8192
        && std::find(out.begin(), out.end(), "slot A 4495 @footer_only")
             != out.end()
        && std::find(out.begin(), out.end(), "slot B 4096 @footer_only")
             != out.end()
        && std::find(
             out.begin(), out.end(), "region wal1 8192-16384 @uncertified_tail")
             != out.end(),
      "a PREPARE after the head's first damage became evidence");
    planned = co_await counted_plan(files, owner, spec, budget, targets, drive);
    expect(
      planned,
      recovery_plan_action::activate_successor,
      8192,
      recovery_plan_action::publish_recovering,
      true,
      "interior head damage dropped later evidence");
    require(
      (co_await read_bytes(files, wal_path, drive)) == middle,
      "planning changed the damaged head");

    // Damage below a later PREPARE's certified stamp is proven corruption.
    auto proven = interleaved();
    proven[8192 + 24] ^= 1;
    proven.replace(
      12288,
      4096,
      prepare_at(
        local_fixture::read("child_a2"),
        12288,
        segment(),
        1,
        4495,
        2,
        4096,
        12288));
    co_await put_wal(files, spec, wal(1), proven, drive);
    out.clear();
    take(co_await merge(files, owner, spec, budget, targets, out, drive));
    require(
      std::find(out.begin(), out.end(), "region wal1 8192-16384 @corruption")
        != out.end(),
      "head damage a later stamp proves certified was not corruption");
    planned = co_await counted_plan(files, owner, spec, budget, targets, drive);
    require(
      planned.wal().action == recovery_plan_action::stop
        && planned.wal().reason == recovery_plan_reason::corruption
        && !planned.ready()
        && (co_await read_bytes(files, wal_path, drive)) == proven,
      "proven head corruption became a plan or changed the head");
    require(
      planned.wal().damaged_file == wal(1)
        && planned.wal().damage == runtime::file_position{8192},
      "a WAL stopped for corruption did not name where its damage begins");

    // The same damage in a rotated file's sealed prefix is proven corruption,
    // of that file and not of the head.
    co_await put_wal(
      files, spec, wal(9), local_fixture::read("wal_successor_gap"), drive);
    planned = co_await counted_plan(
      files, owner, spec, budget, targets, drive, chain_control());
    require(
      planned.wal().action == recovery_plan_action::stop
        && planned.wal().reason == recovery_plan_reason::corruption
        && !planned.ready(),
      "damage in a sealed prefix became a plan");
    require(
      planned.wal().damaged_file == wal(1)
        && planned.wal().damage == runtime::file_position{8192},
      "a WAL stopped for damage in a sealed prefix did not name its place");
    co_await put_wal(files, spec, wal(1), interleaved(), drive);

    // Damage to the pinned footer is proven corruption of that segment.
    auto pinned = active_a();
    pinned[4894 + 40] ^= 1;
    co_await write_bytes(files, a, pinned, drive);
    const std::array pinned_targets{target_a(active_boundary()), target_b()};
    planned = co_await counted_plan(
      files, owner, spec, budget, pinned_targets, drive);
    require(
      planned.segments()[0].action == recovery_plan_action::stop
        && planned.segments()[0].reason == recovery_plan_reason::corruption
        && planned.segments()[1].action
             == recovery_plan_action::publish_recovering
        && !planned.ready(),
      "damage below a pin did not stop its segment");
    require(
      (co_await read_bytes(files, a, drive)) == pinned,
      "planning changed a damaged segment");

    // A segment tail the WAL fills: the plan publishes the derived footer; the
    // zeros after it stay an uncertified tail.
    const auto tail = local_fixture::read("data_header_a")
                      + local_fixture::read("block_a1")
                      + std::string(4096, '\0');
    co_await write_bytes(files, a, tail, drive);
    planned = co_await counted_plan(files, owner, spec, budget, targets, drive);
    require(
      planned.segments()[0].action == recovery_plan_action::publish_recovering
        && planned.segments()[0].boundary == active_boundary()
        && planned.segments()[0].recovered_end.value() == 102
        && planned.segments()[0].materialized == 2
        && planned.segments()[0].repaired == 0
        && planned.segments()[0].candidates == 0
        && planned.segments()[0].suffix == 0
        && planned.segments()[0].uncertified_tail && planned.ready(),
      "a tail the WAL fills was not planned for publication");
    require(
      (co_await read_bytes(files, a, drive)) == tail,
      "planning wrote the tail it fills");
    // Without A1's PREPARE nothing after its block is filled, and nothing is
    // truncated.
    co_await put_wal(
      files,
      spec,
      wal(1),
      local_fixture::read("wal_header")
        + prepare_at(
          local_fixture::read("child_a2"), 4096, segment(), 1, 4495, 2)
        + local_fixture::read("prepare_b1"),
      drive);
    planned = co_await counted_plan(files, owner, spec, budget, targets, drive);
    require(
      planned.segments()[0].action == recovery_plan_action::publish_recovering
        && !planned.segments()[0].boundary
        && planned.segments()[0].materialized == 0
        && planned.segments()[0].candidates == 1
        && planned.segments()[0].suffix == 1 && planned.ready(),
      "an uncertified tail was not kept for resolution");
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    // An already pinned recovering segment needs no new publication.
    co_await write_bytes(files, a, active_a(), drive);
    const std::array recovering{
      target_a(active_boundary(), local_object_state::recovering), target_b()};
    planned = co_await counted_plan(
      files, owner, spec, budget, recovering, drive);
    require(
      planned.segments()[0].action == recovery_plan_action::retain
        && planned.segments()[0].boundary == active_boundary(),
      "a recovering pin was republished or lowered");

    // Unsupported bytes are never planned over.
    auto unsupported = local_fixture::read("prepare_b1");
    put(unsupported, 32 + 124, 2, 2);
    repair(unsupported);
    co_await put_wal(
      files,
      spec,
      wal(1),
      local_fixture::read("wal_header") + local_fixture::read("prepare_a1")
        + unsupported,
      drive);
    auto planner = take(recovery_planner::make(targets, budget));
    out.clear();
    auto rejected = co_await merge(
      files,
      owner,
      spec,
      budget,
      targets,
      out,
      drive,
      2,
      std::nullopt,
      std::numeric_limits<std::size_t>::max(),
      head_control(),
      &planner);
    require(
      !rejected && rejected.error().code() == errc::unsupported_format,
      "an unsupported PREPARE was planned over");
}

// A seal these tests refuse before it reads a fact.
struct no_facts final {
    seastar::future<runtime::result<std::vector<completed_retry>>>
    read(std::uint32_t, std::uint32_t, codec::cooperative_work&) {
        return seastar::make_ready_future<
          runtime::result<std::vector<completed_retry>>>(
          runtime::failure(detail::path_error(errc::out_of_range)));
    }
};
inline segment_writer_config seal_config(std::uint64_t retry) {
    return {
      local_object_sequence::make(retry).value(),
      installation_contract::limits()};
}
inline recovery_decision_pin
decision_pin(std::uint64_t sequence, std::string_view record) {
    return {
      local_decision_sequence::make(sequence).value(),
      codec::immutable_object_digest{exact_digest(record)},
      byte_count{record.size()}};
}
inline local_wal_cursor cursor(std::uint64_t position) {
    return take(
      local_wal_cursor::make(wal(1), runtime::file_position{position}));
}
// The completed fact a seal derives from an assigned child, acknowledged in its
// own generation.
inline completed_retry fact_of(std::string_view child) {
    const auto number = [child](std::size_t offset) {
        std::uint64_t value = 0;
        for (std::size_t i = 0; i != 8; ++i)
            value |= std::uint64_t{static_cast<unsigned char>(
                       child[32 + offset + i])}
                     << (8U * i);
        return value;
    };
    const auto bytes = [child](std::size_t offset) {
        std::array<std::uint8_t, 16> value{};
        for (std::size_t i = 0; i != value.size(); ++i)
            value[i] = static_cast<std::uint8_t>(child[32 + offset + i]);
        return value;
    };
    codec::content_digest digest{};
    for (std::size_t i = 0; i != digest.size(); ++i)
        digest[i] = static_cast<unsigned char>(child[32 + 104 + i]);
    const auto generation = model::segment_generation::make(number(96)).value();
    return completed_retry::make(
             model::batch_id::make(
               model::producer_id::make(bytes(0)).value(),
               model::producer_epoch::make(number(16)).value(),
               model::producer_stream_id::make(number(24)).value(),
               model::batch_sequence{number(32)})
               .value(),
             codec::semantic_batch_digest{digest},
             model::producer_stream_binding::make(
               model::topic_id::make(bytes(40)).value(),
               model::range_id::make(bytes(56)).value(),
               model::range_routing_epoch::make(number(72)).value(),
               model::segment_id::make(bytes(80)).value(),
               generation)
               .value(),
             model::range_logical_span::from_count(
               model::range_logical_end{number(168)},
               model::range_logical_count{number(176) - number(168)})
               .value(),
             generation)
      .value();
}
// The children of segment A's first `count` blocks, A1 to A4.
inline std::vector<std::string> children_a(std::size_t count) {
    std::vector<std::string> children{
      local_fixture::read("child_a1"),
      local_fixture::read("child_a2"),
      data_child(102),
      data_child(103)};
    children.resize(count);
    return children;
}
// The retry bundle of a seal of segment A at `end` over these children: one
// page of their facts.
inline std::string
retry_bundle_a(std::uint64_t end, std::span<const std::string> children) {
    if (children.empty()) return {};
    std::vector<completed_retry> facts;
    facts.reserve(children.size());
    for (const auto& child : children)
        facts.push_back(fact_of(child));
    return retry_page_wire(
      facts, {segment_scan_contract::history_a(), runtime::file_position{end}});
}
// The sealed root of segment A at `end` over these blocks' children, which
// names the page of their facts.
inline std::string sealed_root(
  std::uint64_t end,
  std::string_view extent,
  storage::coverage covered,
  storage::coverage last,
  std::span<const std::string> children) {
    const auto blocks = static_cast<std::uint32_t>(children.size());
    // A1 is stamped at 1 ns and every later block at 2 ns, all carrying
    // records of the same time.
    const boundary_times times = blocks == 0 ? boundary_times{}
                                             : segment_scan_contract::times_a();
    const auto page = retry_bundle_a(end, children);
    std::vector<page_ref> refs;
    if (!page.empty()) refs.push_back(reference(page, 0, 0, blocks));
    return sealed_wire(
      {covered, blocks, last, times, 0},
      exact_digest(extent),
      refs,
      {segment_scan_contract::history_a(), runtime::file_position{end}});
}

// Segment A packs A1 at 4096, A2 at 4495 and footer_a at 4894, which ends at
// 8192. A3 follows at 8192, the footer naming it at 8591, and A4 at 12288
// after that footer's end. PREPAREs for A3 and A4 follow the interleaved head
// at 16384 and 20480.
inline std::string block_a4() { return block_a(103, 3, 12288, false, 2); }
// A pin on the footer naming A3, the second group's.
inline local_footer_reference pin_a3() {
    return segment_scan_contract::footer_reference(
      segment_scan_contract::footer_a3(),
      segment_scan_contract::footer_a3_at());
}
// The footer naming the prefix through A4, right after it: the one that
// closes an extent keeping A4, at 16384.
inline std::uint64_t footer_a4_at() { return 12288 + block_a4().size(); }
inline std::string footer_a4() {
    const auto stored = local_fixture::read("block_a1")
                        + local_fixture::read("block_a2")
                        + local_fixture::read("footer_a")
                        + segment_scan_contract::block_a3()
                        + segment_scan_contract::footer_a3() + block_a4();
    const auto at = footer_a4_at();
    return footer_wire(
      {scope(100, 104, 0, 4, 4096, at),
       4,
       scope(103, 104, 3, 4, 12288, at),
       segment_scan_contract::times_a(),
       crc(stored)},
      {segment_scan_contract::history_a(), runtime::file_position{at}});
}
inline std::string prepare_a3() {
    return prepare_at(data_child(102), 16384, segment(), 2, 8192, 2);
}
inline std::string prepare_a4(std::uint64_t physical) {
    return prepare_at(data_child(103), 20480, segment(), physical, 12288, 2);
}

// One PREPARE of a segment's suffix plan: its source in wal(1), its slot and
// its exact bytes.
struct planned_prepare final {
    std::uint64_t begin, end, target;
    std::string bytes;
};
inline std::vector<planned_prepare> planned_a(std::size_t count) {
    std::vector<planned_prepare> all{
      {4096, 8192, 4096, local_fixture::read("prepare_a1")},
      {12288, 16384, 4495, local_fixture::read("prepare_a2")},
      {16384, 20480, 8192, prepare_a3()},
      {20480, 24576, 12288, prepare_a4()}};
    all.resize(count);
    return all;
}
// The canonical suffix plan's identity, framed independently: the domain,
// the segment, the end, then each PREPARE's source, slot and exact digest in
// WAL order, then their count, every integer as eight little-endian bytes.
inline codec::content_digest suffix_identity(
  const segment_context& target,
  std::uint64_t end,
  const std::vector<planned_prepare>& entries) {
    std::string framed{"KQ/RECOVERY-SUFFIX-PLAN/1"};
    const auto le = [&framed](std::uint64_t value) {
        for (std::size_t i = 0; i < 8; ++i)
            framed.push_back(static_cast<char>(value >> (8U * i)));
    };
    const auto raw = [&framed](const auto& bytes) {
        for (const auto byte : bytes)
            framed.push_back(static_cast<char>(byte));
    };
    const auto cluster = target.cluster();
    const auto topic = target.topic();
    const auto range = target.range();
    const auto id = target.segment();
    const auto incarnation = wal(1);
    raw(cluster.bytes());
    raw(topic.bytes());
    raw(range.bytes());
    raw(id.bytes());
    le(target.generation().value());
    le(end);
    for (const auto& entry : entries) {
        raw(incarnation.bytes());
        le(entry.begin);
        le(entry.end);
        le(entry.target);
        raw(exact_digest(entry.bytes));
    }
    le(entries.size());
    return exact_digest(framed);
}
// The plan a seal at `end` names; empty when the pinned footer already ends at
// or after `end`.
inline codec::content_digest seal_plan(
  std::uint64_t end,
  const local_footer_reference& pin,
  const std::vector<planned_prepare>& entries) {
    return suffix_identity(
      segment(),
      end,
      end <= pin.position().value() + pin.bytes().value()
        ? std::vector<planned_prepare>{}
        : entries);
}

// A decision record for segment A, encoded by the production codec as an input
// only.
template<typename Backend, typename Driver>
seastar::future<recovery_decision_pin> put_decision(
  Backend& files,
  const local_device_spec& spec,
  std::uint64_t sequence,
  local_recovery_action action,
  std::uint64_t end,
  codec::content_digest plan,
  std::uint64_t content_end,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const local_recovery_decision value{
      cursor(content_end),
      codec::immutable_object_digest{plan},
      segment(),
      runtime::file_position{end},
      action,
      905};
    const auto header = local_metadata_header::make(
                          local_metadata_kind::recovery_decision,
                          spec.shard_owner(0).value(),
                          local_publication_generation::make(sequence).value())
                          .value();
    auto encoded = co_await drive.lifecycle(encode_local_metadata(
      {header, alignment(4096), alignment(4096)},
      local_metadata_payload{value},
      work,
      installation_contract::limits().operation_bytes,
      installation_contract::limits().charge));
    require(encoded.has_value(), "decision record not encoded");
    const auto bytes = flat(encoded->bytes);
    const auto paths = take(local_paths::make(spec.root));
    co_await write_bytes(
      files,
      take(paths.sequence_file(0, local_sequence_file::decision, sequence)),
      bytes,
      drive);
    co_return decision_pin(sequence, bytes);
}
// A segment's current publication (A's by default), encoded by the
// production codec as an input only.
template<typename Backend, typename Driver>
seastar::future<std::string> put_publication(
  Backend& files,
  const local_device_spec& spec,
  local_object_state state,
  std::optional<local_footer_reference> boundary,
  std::uint64_t generation,
  Driver drive,
  segment_context target = segment()) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const local_object_publication value{target, state, boundary, {}};
    const auto header
      = local_metadata_header::make(
          local_metadata_kind::object_publication,
          spec.shard_owner(0).value(),
          local_publication_generation::make(generation).value())
          .value();
    auto encoded = co_await drive.lifecycle(encode_local_metadata(
      {header, alignment(4096), alignment(4096)},
      local_metadata_payload{value},
      work,
      installation_contract::limits().operation_bytes,
      installation_contract::limits().charge));
    require(encoded.has_value(), "publication not encoded");
    const auto bytes = flat(encoded->bytes);
    const auto paths = take(local_paths::make(spec.root));
    co_await write_bytes(
      files,
      take(paths.segment_file(
        0,
        {target.segment(), target.generation()},
        local_segment_file::published)),
      bytes,
      drive);
    co_return bytes;
}
template<typename Backend, typename Driver>
seastar::future<bool>
present(Backend& files, const runtime::file_path& path, Driver drive) {
    auto status = co_await drive.lifecycle(files.stat(path));
    co_return status.has_value();
}
inline recovery_suffix_source suffix_source(
  std::span<const local_device_spec> devices,
  recovery_target target = target_a()) {
    return {
      devices,
      head_control(),
      std::nullopt,
      std::move(target),
      scan_contract::scan_limits()};
}
// Executes segment A's recovered seal under a decision's pin.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Index = segment_no_index>
seastar::future<runtime::result<recovered_seal_outcome>> execute_seal(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  recovery_decision_pin decision,
  std::uint64_t retry,
  Driver drive,
  local_object_state state = local_object_state::active,
  Index index = {}) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array specs{spec};
    const auto source = suffix_source(specs, target_a(std::nullopt, state));
    co_return co_await drive.lifecycle(
      execute_recovered_seal<Clock>(
        files,
        owner,
        spec,
        spec,
        0,
        source,
        decision,
        budget,
        seal_config(retry),
        segment_scan_contract::scan_limits(),
        work,
        std::move(index)));
}

// Resolves a supplied seal on the single device `spec` whose end the store
// proves, and returns its decision.
template<typename Backend, typename Owner, typename Driver>
seastar::future<recovery_decision_outcome> decide_seal(
  recovery_decision_log<Backend, Owner>& log,
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  const recovery_suffix_source& source,
  recovery_seal_resolution resolution,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto resolved = take(
      co_await drive.lifecycle(resolve_recovered_seal(
        log,
        files,
        owner,
        spec,
        spec,
        0,
        source,
        resolution,
        budget,
        segment_scan_contract::scan_limits(),
        work)));
    require(resolved.decided.has_value(), "a provable seal was not decided");
    co_return std::move(*resolved.decided);
}

// Owner-supplied resolutions become durable decisions before anything they
// authorize runs; the same resolution replays and a contradicting one is
// refused.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> decisions(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    using control_type = local_control_owner<Backend, Owner>;
    using allocator_type = local_id_allocator<Backend, Owner>;
    using log_type = recovery_decision_log<Backend, Owner>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto paths = take(local_paths::make(spec.root));
    co_await write_bytes(
      files,
      data_path(spec, segment()),
      active_a() + std::string(4096, '\0'),
      drive);
    // A seal is proved from the segment's publication, as it executes.
    co_await put_publication(
      files, spec, local_object_state::active, active_boundary(), 1, drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    co_await put_wal(files, spec, wal(1), interleaved() + prepare_a3(), drive);
    co_await write_bytes(
      files,
      take(paths.control(0)),
      local_fixture::read("control_head"),
      drive);
    const auto record_path = [&](std::uint64_t sequence) {
        return take(
          paths.sequence_file(0, local_sequence_file::decision, sequence));
    };
    auto control = take(
      co_await drive.lifecycle(
        control_type::open(
          files, owner, spec, 0, true, budget, limits(), work)));
    std::unique_ptr<allocator_type> ids;
    std::unique_ptr<log_type> log;
    runtime::first_failure failed;
    try {
        ids = take(allocator_type::make(*control, budget, 4));
        log = take(
          log_type::make(files, owner, spec, 0, *ids, budget, {limits(), 8}));
        const std::array specs{spec};
        const auto source_a = suffix_source(specs, target_a(active_boundary()));
        const auto source_b = suffix_source(specs, target_b());

        // A candidate decision pins its exact PREPARE, durable under its pin.
        const recovery_candidate_resolution a3{
          cursor(16384),
          segment(),
          runtime::file_position{8192},
          local_recovery_action::reconstruct,
          901};
        // A resolution must name a PREPARE the WAL classifies at that slot.
        auto misplaced = a3;
        misplaced.target = runtime::file_position{8591};
        auto missing = co_await drive.lifecycle(
          log->resolve(misplaced, source_a, work));
        require(
          !missing && missing.error().code() == errc::not_found,
          "a decision named a slot its PREPARE does not");
        misplaced = a3;
        misplaced.prepare = cursor(20480);
        missing = co_await drive.lifecycle(
          log->resolve(misplaced, source_a, work));
        require(
          !missing && missing.error().code() == errc::not_found,
          "a decision named a PREPARE the WAL does not hold");

        const auto created = take(
          co_await drive.lifecycle(log->resolve(a3, source_a, work)));
        const local_recovery_decision a3_value{
          cursor(16384),
          codec::immutable_object_digest{exact_digest(prepare_a3())},
          segment(),
          runtime::file_position{8192},
          local_recovery_action::reconstruct,
          901};
        require(
          created.status == recovery_decision_status::created
            && created.record.value == a3_value
            && created.record.pin.sequence.value() == 1,
          "a candidate decision did not pin its exact PREPARE");
        require(
          take(
            co_await drive.lifecycle(
              detail::load_recovery_decision(
                files,
                owner,
                spec,
                0,
                created.record.pin,
                descriptor(),
                budget,
                limits(),
                work)))
            == a3_value,
          "a candidate decision is not durable under its pin");

        // The same resolution replays; another action for it is refused.
        auto replayed = take(
          co_await drive.lifecycle(log->resolve(a3, source_a, work)));
        require(
          replayed.status == recovery_decision_status::exists
            && replayed.record.pin == created.record.pin,
          "a repeated candidate decision did not replay");
        auto other = a3;
        other.action = local_recovery_action::discard;
        auto refused = take(
          co_await drive.lifecycle(log->resolve(other, source_a, work)));
        require(
          refused.status == recovery_decision_status::conflict
            && refused.record.pin == created.record.pin,
          "a contradicting candidate decision was not refused");
        require(
          !(co_await present(files, record_path(2), drive)),
          "a replayed or refused decision wrote a record");

        // A seal whose layout cannot be proved is answered with where the proof
        // stopped, and nothing is persisted.
        auto unproved = take(
          co_await drive.lifecycle(resolve_recovered_seal(
            *log,
            files,
            owner,
            spec,
            spec,
            0,
            source_a,
            recovery_seal_resolution{
              segment(), runtime::file_position{16384}, 902},
            budget,
            segment_scan_contract::scan_limits(),
            work)));
        require(
          !unproved.decided && unproved.gap == recovered_seal_gap::unproved
            && unproved.at == runtime::file_position{8591}
            && !(co_await present(files, record_path(2), drive)),
          "a seal whose layout was not proved was persisted");

        // One segment decision pins the WAL content end and its suffix plan,
        // agreeing with the candidate decision held for it.
        const recovery_seal_resolution seal{
          segment(), runtime::file_position{12288}, 902};
        const auto sealed = co_await decide_seal(
          *log, files, owner, spec, budget, source_a, seal, drive);
        require(
          sealed.status == recovery_decision_status::created
            && sealed.record.value
                 == local_recovery_decision{cursor(20480), codec::immutable_object_digest{suffix_identity(segment(), 12288, planned_a(3))}, segment(), runtime::file_position{12288}, local_recovery_action::seal_at, 902}
            && sealed.record.pin.sequence.value() == 2,
          "a segment decision did not pin its suffix plan");
        auto again = co_await decide_seal(
          *log, files, owner, spec, budget, source_a, seal, drive);
        require(
          again.status == recovery_decision_status::exists
            && again.record.pin == sealed.record.pin,
          "a repeated segment decision did not replay");
        auto lower = seal;
        lower.end = runtime::file_position{8192};
        again = co_await decide_seal(
          *log, files, owner, spec, budget, source_a, lower, drive);
        require(
          again.status == recovery_decision_status::conflict
            && again.record.pin == sealed.record.pin,
          "a second end for one segment was not refused");

        // That record resolves every candidate of the segment: one below the
        // end is kept, so discarding it contradicts the seal.
        recovery_candidate_resolution a2{
          cursor(12288),
          segment(),
          runtime::file_position{4495},
          local_recovery_action::reconstruct,
          903};
        auto resolved = take(
          co_await drive.lifecycle(log->resolve(a2, source_a, work)));
        require(
          resolved.status == recovery_decision_status::resolved
            && resolved.record.pin == sealed.record.pin,
          "a segment decision did not resolve its candidates");
        a2.action = local_recovery_action::discard;
        resolved = take(
          co_await drive.lifecycle(log->resolve(a2, source_a, work)));
        require(
          resolved.status == recovery_decision_status::conflict,
          "a candidate decision contradicting the seal was accepted");

        // A held candidate decision that a seal would contradict blocks it.
        const recovery_candidate_resolution b1{
          cursor(8192),
          segment_b(),
          runtime::file_position{4096},
          local_recovery_action::discard,
          904};
        const auto discarded = take(
          co_await drive.lifecycle(log->resolve(b1, source_b, work)));
        require(
          discarded.status == recovery_decision_status::created
            && discarded.record.pin.sequence.value() == 3,
          "a discard decision was not persisted");
        auto blocked = co_await decide_seal(
          *log,
          files,
          owner,
          spec,
          budget,
          source_b,
          recovery_seal_resolution{
            segment_b(), runtime::file_position{8192}, 906},
          drive);
        require(
          blocked.status == recovery_decision_status::conflict
            && blocked.record.pin == discarded.record.pin
            && !(co_await present(files, record_path(4), drive)),
          "a seal contradicting a held candidate decision was persisted");

        // After a restart the pins are held again and still answer.
        failed.observe(co_await drive.lifecycle(log->close()));
        log.reset();
        log = take(
          log_type::make(files, owner, spec, 0, *ids, budget, {limits(), 8}));
        for (const auto& [pin, held] : std::array<
               std::pair<recovery_decision_pin, local_segment_descriptor>,
               3>{
               {{created.record.pin, descriptor()},
                {sealed.record.pin, descriptor()},
                {discarded.record.pin, descriptor_b()}}})
            take(co_await drive.lifecycle(log->adopt(pin, held, work)));
        again = co_await decide_seal(
          *log, files, owner, spec, budget, source_a, seal, drive);
        require(
          again.status == recovery_decision_status::exists
            && again.record.pin == sealed.record.pin
            && log->decisions().size() == 3,
          "adopted decisions did not replay after a restart");
        auto forged = sealed.record.pin;
        forged.digest = created.record.pin.digest;
        auto rejected = co_await drive.lifecycle(
          log->adopt(forged, descriptor(), work));
        require(!rejected, "a pin with another identity was adopted");
        failed.observe(co_await drive.lifecycle(log->close()));
        log.reset();
        log = take(
          log_type::make(files, owner, spec, 0, *ids, budget, {limits(), 1}));
        take(
          co_await drive.lifecycle(
            log->adopt(created.record.pin, descriptor(), work)));
        const auto past = co_await drive.lifecycle(
          log->adopt(discarded.record.pin, descriptor_b(), work));
        require(
          !past && store_contract::refused_at(past.error(), 1),
          "a log took in more decisions than it holds");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (log) failed.observe(co_await drive.lifecycle(log->close()));
    log.reset();
    if (ids) failed.observe(co_await drive.lifecycle(ids->close()));
    ids.reset();
    failed.observe(co_await drive.lifecycle(control->close()));
    control.reset();
    take(failed.outcome());
}

// A decision log that fails to allocate is not made, with nothing charged and
// nothing left to close.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> decision_log_allocations(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    using control_type = local_control_owner<Backend, Owner>;
    using allocator_type = local_id_allocator<Backend, Owner>;
    using log_type = recovery_decision_log<Backend, Owner>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await seed_targets(files, owner, spec, budget, drive);
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    const auto paths = take(local_paths::make(spec.root));
    co_await write_bytes(
      files,
      take(paths.control(0)),
      local_fixture::read("control_head"),
      drive);
    auto control = take(
      co_await drive.lifecycle(
        control_type::open(
          files, owner, spec, 0, true, budget, limits(), work)));
    std::unique_ptr<allocator_type> ids;
    std::unique_ptr<log_type> log;
    runtime::first_failure failed;
    try {
        ids = take(allocator_type::make(*control, budget, 4));
        const recovery_decision_limits sized{limits(), 8};
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION) && !defined(SEASTAR_DEBUG)
        const auto baseline = budget.snapshot();
        auto& injector = seastar::memory::local_failure_injector();
        for (std::size_t at = 0; !log; ++at) {
            require(at != 64, "making a decision log never passed its cuts");
            // Copied before the cut, so that only the log's own allocations
            // are counted.
            auto copied = spec;
            injector.fail_after(at);
            std::optional<runtime::result<std::unique_ptr<log_type>>> made;
            try {
                made.emplace(
                  log_type::make(
                    files, owner, std::move(copied), 0, *ids, budget, sized));
            } catch (const std::bad_alloc&) {
            }
            const auto injected = injector.failed();
            injector.cancel();
            if (made && *made) log = std::move(**made);
            const auto now = budget.snapshot();
            require(
              injected
                ? !log
                    && (!made || made->error().code() == errc::resource_exhausted)
                    && now.tasks == baseline.tasks
                    && now.bytes == baseline.bytes
                    && now.handles == baseline.handles
                : log != nullptr,
              "a decision log that failed to allocate was not refused clean");
        }
#else
        log = take(log_type::make(files, owner, spec, 0, *ids, budget, sized));
#endif
    } catch (...) {
        failed.observe(std::current_exception());
    }
    if (log) failed.observe(co_await drive.lifecycle(log->close()));
    log.reset();
    if (ids) failed.observe(co_await drive.lifecycle(ids->close()));
    ids.reset();
    failed.observe(co_await drive.lifecycle(control->close()));
    control.reset();
    take(failed.outcome());
}

inline segment_context decided_segment(std::uint64_t generation) {
    return segment_context::make(
             id<model::cluster_id>(0x11),
             id<model::topic_id>(0x10),
             id<model::range_id>(0x20),
             id<model::segment_id>(0x30),
             model::segment_generation::make(generation).value())
      .value();
}
inline local_segment_descriptor decided_descriptor(std::uint64_t generation) {
    auto value = descriptor();
    value.segment = decided_segment(generation);
    return value;
}
// A seal decision for that segment, as a failure seal makes one.
inline local_recovery_decision decided_seal(std::uint64_t generation) {
    return {
      cursor(16384),
      codec::immutable_object_digest{exact_digest(number(generation))},
      decided_segment(generation),
      runtime::file_position{8192},
      local_recovery_action::seal_at,
      generation};
}

// A log holds more decisions than one 128 KiB array, in fragments that each
// stay one allocation. Retired files are unlinked with no directory sync, so a
// crash brings them back and the next life unlinks them again; a discovery's
// directory sync makes the unlinks durable. crash() returns false where the
// backend cannot crash.
template<typename Backend, typename Owner, typename Driver, typename Crash>
seastar::future<> decision_collection(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Crash crash) {
    using control_type = local_control_owner<Backend, Owner>;
    using allocator_type = local_id_allocator<Backend, Owner>;
    using log_type = recovery_decision_log<Backend, Owner>;
    using access = recovery_decision_log_test_access;
    constexpr std::uint32_t count = 1024;
    constexpr std::uint32_t room = 1100;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await seed_targets(files, owner, spec, budget, drive);
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    const auto paths = take(local_paths::make(spec.root));
    // The WAL's directory is entered durably too, so that a crash leaves
    // the store the next life opens.
    {
        const auto made = take(paths.wal(0, wal(1))).value();
        const auto directory = made.substr(0, made.rfind('/'));
        take(
          co_await drive.lifecycle(files.sync_directory(take(
            runtime::file_path::make(
              directory.substr(0, directory.rfind('/')))))));
    }
    co_await write_bytes(
      files,
      take(paths.control(0)),
      local_fixture::read("control_head"),
      drive);
    const auto record_path = [&](std::uint64_t sequence) {
        return take(
          paths.sequence_file(0, local_sequence_file::decision, sequence));
    };
    auto control = take(
      co_await drive.lifecycle(
        control_type::open(
          files, owner, spec, 0, true, budget, limits(), work)));
    std::unique_ptr<allocator_type> ids;
    std::unique_ptr<log_type> log;
    runtime::first_failure failed;
    std::vector<recovery_decision_pin> pins;
    bool crashed = false;
    try {
        ids = take(allocator_type::make(*control, budget, count));
        log = take(
          log_type::make(
            files, owner, spec, 0, *ids, budget, {limits(), room}));
        pins.reserve(count);
        for (std::uint64_t generation = 1; generation <= count; ++generation) {
            const auto made = take(
              co_await drive.lifecycle(
                access::persist(
                  *log, decided_seal(generation), alignment(4096), work)));
            require(
              made.status == recovery_decision_status::created
                && made.record.value == decided_seal(generation),
              "a decision past one array's room was not held");
            pins.push_back(made.record.pin);
        }
        require(
          log->decisions().size() == count
            && log->decisions().capacity() == room
            && log->decisions()[count - 1].pin == pins.back(),
          "the log does not hold every decision it made");

        // A restart reads them all back, in fragments of at most 128 KiB.
        std::vector<local_segment_descriptor> listed;
        listed.reserve(count);
        for (std::uint64_t generation = 1; generation <= count; ++generation)
            listed.push_back(decided_descriptor(generation));
        auto fields = take(control->snapshot()).fields;
        const auto rediscover =
          [&]() -> seastar::future<std::pair<
                  recovery_decision_discovery,
                  seastar::chunked_vector<recovery_decision_record>>> {
            static_assert(
              seastar::chunked_vector<
                recovery_decision_record>::max_frag_bytes()
              <= maximum_contiguous_allocation_bytes - 32);
            seastar::chunked_vector<recovery_decision_record> found;
            found.reserve(room);
            std::uint32_t unmatched = 0;
            auto discovered = take(
              co_await drive.lifecycle(discover_recovery_decisions(
                files,
                owner,
                spec,
                0,
                fields,
                table_view<local_segment_descriptor>{listed},
                budget,
                {limits(), room},
                work,
                [&found](const recovery_decision_record& value) {
                    found.push_back(value);
                    return seastar::make_ready_future<runtime::result<bool>>(
                      true);
                },
                [&unmatched](local_decision_sequence) noexcept {
                    ++unmatched;
                })));
            require(
              discovered.complete && unmatched == discovered.unmatched,
              "a discovery did not read every record");
            co_return std::pair{discovered, std::move(found)};
        };
        {
            const auto [discovered, found] = co_await rediscover();
            // Each published pin is read back once: sequences are distinct.
            bool same = found.size() == count;
            for (std::uint32_t at = 0; same && at != count; ++at)
                same = std::ranges::count(pins, found[at].pin) == 1
                       && found[at].value
                            == decided_seal(found[at].value.owner_decision_id);
            require(
              discovered.decisions == count && discovered.unmatched == 0
                && same,
              "a restart did not read back every decision held");
        }

        // Retired, half of them leave the log and their files go.
        for (std::uint32_t at = 0; at < count; at += 2)
            require(
              co_await drive.lifecycle(log->retire(pins[at].sequence)),
              "a decision was not retired");
        bool gone = log->decisions().size() == count / 2;
        for (std::uint32_t at = 0; gone && at != count; ++at)
            gone = (co_await present(
                     files, record_path(pins[at].sequence.value()), drive))
                   == (at % 2 == 1);
        require(gone, "a retired decision stayed, or a held one went");
        require(
          !log->settled({decided_segment(1), runtime::file_position{8192}, 1})
            && log->settled(
              {decided_segment(2), runtime::file_position{8192}, 2}),
          "a retired decision still answered, or a held one did not");
        // Retired again: the log answers that they are gone.
        for (std::uint32_t at = 0; at < count; at += 2)
            require(
              co_await drive.lifecycle(log->retire(pins[at].sequence)),
              "a decision retired twice was not answered gone");
        require(
          log->decisions().size() == count / 2,
          "a second retirement changed what the log holds");

        // Nothing synced the directory since: a crash brings every one back,
        // and the next life's log unlinks them again.
        if (co_await crash()) {
            bool back = true;
            for (const auto& pin : pins)
                back = back
                       && co_await present(
                         files, record_path(pin.sequence.value()), drive);
            require(back, "a crash did not bring back an unsynced unlink");
            // The dead process's owners let go of what they held, whatever
            // their closes answer.
            static_cast<void>(co_await drive.lifecycle(log->close()));
            log.reset();
            static_cast<void>(co_await drive.lifecycle(ids->close()));
            ids.reset();
            static_cast<void>(co_await drive.lifecycle(control->close()));
            control.reset();
            control = take(
              co_await drive.lifecycle(
                control_type::open(
                  files, owner, spec, 0, true, budget, limits(), work)));
            ids = take(allocator_type::make(*control, budget, count));
            log = take(
              log_type::make(
                files, owner, spec, 0, *ids, budget, {limits(), room}));
            fields = take(control->snapshot()).fields;
            const auto [again, found] = co_await rediscover();
            require(
              again.decisions == count && found.size() == count,
              "the decisions a crash brought back were not read");
            for (std::uint32_t at = 0; at < count; at += 2)
                require(
                  co_await drive.lifecycle(log->retire(pins[at].sequence)),
                  "a decision the log did not hold was not unlinked");
            require(
              log->decisions().size() == 0,
              "a log made afresh held a decision it only unlinked");
            bool unlinked = true;
            for (std::uint32_t at = 0; unlinked && at != count; ++at)
                unlinked
                  = (co_await present(
                      files, record_path(pins[at].sequence.value()), drive))
                    == (at % 2 == 1);
            require(unlinked, "the next life's log did not unlink them");
        }
        // The directory sync a discovery begins with makes the unlinks
        // durable: a crash after it brings none back.
        {
            const auto [kept, found] = co_await rediscover();
            require(
              kept.decisions == count / 2 && found.size() == count / 2,
              "a discovery did not read exactly the decisions left");
        }
        // A record naming no listed segment is never held nor counted against
        // the limit.
        {
            const std::vector<local_segment_descriptor> quarter(
              listed.begin(), listed.begin() + count / 4);
            std::uint32_t held = 0;
            std::vector<local_decision_sequence> unmatched;
            const auto discover = [&](std::uint32_t most) {
                held = 0;
                unmatched.clear();
                unmatched.reserve(count);
                return drive.lifecycle(discover_recovery_decisions(
                  files,
                  owner,
                  spec,
                  0,
                  fields,
                  table_view<local_segment_descriptor>{quarter},
                  budget,
                  {limits(), most},
                  work,
                  [&held](const recovery_decision_record&) {
                      ++held;
                      return seastar::make_ready_future<runtime::result<bool>>(
                        true);
                  },
                  [&unmatched](local_decision_sequence sequence) noexcept {
                      unmatched.push_back(sequence);
                  }));
            };
            const auto past = co_await discover(count / 8 - 1);
            require(
              !past && store_contract::refused_at(past.error(), count / 8 - 1),
              "more decisions than a start reads back were not refused at that "
              "bound");
            const auto narrow = take(co_await discover(count / 8));
            require(
              narrow.complete && narrow.decisions == count / 8
                && held == count / 8 && narrow.unmatched == 3 * count / 8
                && unmatched.size() == 3 * count / 8,
              "a record naming no listed segment was held or counted");
        }
        if (co_await crash()) {
            crashed = true;
            const auto [kept, found] = co_await rediscover();
            require(
              kept.decisions == count / 2 && found.size() == count / 2,
              "an unlink a discovery made durable came back");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    // What closes after a crash may fail; it lets go of what it held all
    // the same.
    runtime::first_failure closing;
    if (log) closing.observe(co_await drive.lifecycle(log->close()));
    log.reset();
    if (ids) closing.observe(co_await drive.lifecycle(ids->close()));
    ids.reset();
    if (control) closing.observe(co_await drive.lifecycle(control->close()));
    control.reset();
    if (!crashed) take(closing.outcome());
    take(failed.outcome());
}

// How many reads a file has had, where a backend can tell.
struct uncounted_reads final {
    std::optional<std::uint64_t>
    operator()(const runtime::file_path&) const noexcept {
        return std::nullopt;
    }
};

// A segment tail leaves only inside a recovered seal executing a durable
// decision: decision, sealed root, truncation, flush, sealed publication. A
// crash after any step resumes from the same decision.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Reads = uncounted_reads>
seastar::future<> recovered_seal(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Reads reads = {}) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto paths = take(local_paths::make(spec.root));
    const local_segment_name name{segment().segment(), segment().generation()};
    const auto data = data_path(spec, segment());
    const auto published = take(
      paths.segment_file(0, name, local_segment_file::published));
    const auto wal_path = take(paths.wal(0, wal(1)));
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    const auto a1 = local_fixture::read("block_a1");
    const auto a2 = local_fixture::read("block_a2");
    const auto footer_a = local_fixture::read("footer_a");
    const auto boundary = co_await put_publication(
      files, spec, local_object_state::active, active_boundary(), 1, drive);
    const auto execute =
      [&](
        recovery_decision_pin decision,
        std::uint64_t retry,
        local_object_state state = local_object_state::active) {
          return execute_seal<Clock>(
            files, owner, spec, budget, decision, retry, drive, state);
      };
    const auto unchanged =
      [&](const std::string& bytes, const char* message) -> seastar::future<> {
        require(
          (co_await read_bytes(files, data, drive)) == bytes
            && (co_await read_bytes(files, published, drive)) == boundary
            && (co_await read_bytes(files, wal_path, drive)) == interleaved(),
          message);
    };
    const auto plan = [](std::uint64_t end) {
        return seal_plan(end, active_boundary(), planned_a(2));
    };
    const auto suffix = active_a() + segment_scan_contract::block_a3()
                        + std::string(4096, '\0');
    co_await write_bytes(files, data, suffix, drive);

    // Any decision but this segment's seal of the current plan changes nothing.
    const auto at_footer_record = std::string(4096, 'x');
    auto refused = co_await execute(decision_pin(64, at_footer_record), 50);
    require(!refused, "a seal ran without a durable decision");
    co_await unchanged(suffix, "a refused seal changed bytes");
    const auto at_footer = co_await put_decision(
      files,
      spec,
      64,
      local_recovery_action::seal_at,
      8192,
      plan(8192),
      16384,
      drive);
    refused = co_await execute(decision_pin(64, at_footer_record), 50);
    require(
      !refused && refused.error().code() == errc::corrupt_data,
      "a decision with another identity authorized a seal");
    const auto discard = co_await put_decision(
      files,
      spec,
      66,
      local_recovery_action::discard,
      8192,
      plan(8192),
      16384,
      drive);
    refused = co_await execute(discard, 50);
    require(
      !refused && refused.error().code() == errc::wrong_context,
      "a candidate decision authorized a segment seal");
    const auto stale = co_await put_decision(
      files,
      spec,
      68,
      local_recovery_action::seal_at,
      8192,
      exact_digest("another plan"),
      16384,
      drive);
    refused = co_await execute(stale, 50);
    require(
      !refused && refused.error().code() == errc::wrong_context,
      "a decision naming another suffix plan authorized a seal");
    // Past A3's closing footer with no candidate: not proved, nothing changes.
    const auto beyond = co_await put_decision(
      files,
      spec,
      67,
      local_recovery_action::seal_at,
      16384,
      plan(16384),
      16384,
      drive);
    auto gap = take(co_await execute(beyond, 50));
    require(
      gap.unresolved == recovered_seal_gap::unproved && gap.at
        && gap.at->value() == 8591 && !gap.seal.boundary,
      "a seal past the surviving objects was not left unresolved");
    co_await unchanged(suffix, "an unresolved seal changed bytes");

    // Sealed at the decided end: the suffix goes, the WAL is untouched.
    const auto root = sealed_root(
      8192,
      a1 + a2 + footer_a,
      scope(100, 102, 0, 2, 4096, 8192),
      scope(101, 102, 1, 2, 4495, 4894),
      children_a(2));
    const auto sealed_bytes = active_a() + root;
    const auto expect_sealed = [&](const char* message) -> seastar::future<> {
        require(
          (co_await read_bytes(files, data, drive)) == sealed_bytes
            && (co_await read_bytes(files, wal_path, drive)) == interleaved(),
          message);
        auto generation = co_await segment_scan_contract::open_generation(
          files, owner, spec, budget, drive);
        require(
          generation.publication.state == local_object_state::sealed
            && generation.publication.boundary
            && generation.publication.boundary->position().value() == 8192
            && generation.publication.boundary->digest().bytes()
                 == exact_digest(root),
          message);
        co_await segment_scan_contract::close_generation(generation, drive);
    };
    // The verifying walk also feeds the index: the segment is read once.
    auto index = take(active_sparse_index::make({byte_count{0}}, 16, budget));
    auto sealed = take(
      co_await execute_seal<Clock>(
        files,
        owner,
        spec,
        budget,
        at_footer,
        50,
        drive,
        local_object_state::active,
        sparse_index_seal{&index, local_object_sequence::make(90).value()}));
    require(
      !sealed.already_sealed && sealed.seal.boundary
        && sealed.seal.boundary->position().value() == 8192 && sealed.seal.retry
        && sealed.seal.retry->sequence().value() == 50 && sealed.blocks == 0
        && sealed.footers == 0,
      "the recovered seal did not report its root");
    require(
      sealed.seal.index && sealed.seal.index->sequence().value() == 90
        && index.frozen() && index.size() == 2 && index.skipped() == 0
        && index[0].logical_anchor().value() == 100
        && index[0].block_position().value() == 4096
        && index[1].logical_anchor().value() == 101
        && index[1].block_position().value() == 4495,
      "the recovered seal's walk did not index the extent it sealed");
    // Its times are the walk's, and its leaf folds A1's and A2's batches.
    segment_content_leaf leaf;
    for (const auto& child : children_a(2)) {
        const auto fact = fact_of(child);
        leaf.fold(fact.returned_span(), fact.submitted_digest());
    }
    require(
      sealed.seal.times == std::optional{segment_scan_contract::times_a()}
        && sealed.seal.leaf == std::optional{leaf},
      "the recovered seal did not report its blocks' times and leaf");
    co_await expect_sealed("the recovered seal left a tail or wrong root");
    {
        // The sealed publication names that index, and its root opens.
        auto generation = co_await segment_scan_contract::open_generation(
          files, owner, spec, budget, drive);
        require(
          !generation.publication.roots.empty()
            && generation.publication.roots.front() == *sealed.seal.index
            && !generation.index_rebuild,
          "the recovered seal's index is not named, or does not open");
        // Each batch it kept is answerable from its summary, and the
        // stream's newest is the last of them.
        runtime::first_failure looked;
        try {
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            const auto pin = take(generation.owner->pin());
            auto lookup = take(
              co_await drive.lifecycle(
                completed_retry_lookup::open(pin, budget, work)));
            const auto children = children_a(2);
            const auto first = fact_of(children[0]);
            const auto second = fact_of(children[1]);
            const auto found = take(
              co_await drive.lifecycle(lookup.find(first.id(), work)));
            const auto newest = take(
              co_await drive.lifecycle(
                lookup.find_stream_last(retry_prefix::of(first.id()), work)));
            require(
              lookup.facts() == 2 && found == first && newest == second,
              "a batch the recovered seal kept is not answerable");
        } catch (...) {
            looked.observe(std::current_exception());
        }
        co_await segment_scan_contract::close_generation(generation, drive);
        take(looked.outcome());
    }
    // Its summary holds the facts its walk derived: nothing supplied them.
    require(
      (co_await read_bytes(
        files,
        take(paths.object(0, name, sealed.seal.retry->sequence())),
        drive))
        == retry_bundle_a(8192, children_a(2)),
      "the recovered seal's summary is not the facts of the blocks it kept");
    // Repeating the decision finds it done, reading only the data file's header
    // and the sealed root.
    const auto before = reads(data);
    sealed = take(co_await execute(at_footer, 51));
    const auto after = reads(data);
    require(
      sealed.already_sealed && sealed.seal.index
        && sealed.seal.index->sequence().value() == 90
        && sealed.seal.times == std::optional{segment_scan_contract::times_a()}
        && !sealed.seal.leaf && (!before || !after || *after == *before + 2),
      "a completed seal ran again, lost the index it named, or did not read "
      "its root's times once");
    co_await expect_sealed("a completed seal changed bytes");

    // A crash between the root and the publication resumes to the same state.
    for (const auto& [bytes, retry] :
         std::array<std::pair<std::string, std::uint64_t>, 2>{
           {{active_a() + root + std::string(4096, '\0'), 52},
            {sealed_bytes, 53}}}) {
        co_await write_bytes(files, data, bytes, drive);
        co_await write_bytes(files, published, boundary, drive);
        sealed = take(co_await execute(at_footer, retry));
        require(!sealed.already_sealed, "an interrupted seal was not resumed");
        co_await expect_sealed("a resumed seal reached another state");
    }

    // An owner's end below the recovered boundary: the root at the end of
    // footer_a replaces A3 and the pinned footer.
    const auto pinned_a3 = co_await put_publication(
      files, spec, local_object_state::active, pin_a3(), 1, drive);
    const auto lower = co_await put_decision(
      files,
      spec,
      65,
      local_recovery_action::seal_at,
      8192,
      plan(8192),
      16384,
      drive);
    // Nothing past the decided end is in its summary.
    for (const auto& [bytes, retry] :
         std::array<std::pair<std::string, std::uint64_t>, 2>{
           {{active_a() + segment_scan_contract::block_a3()
               + segment_scan_contract::footer_a3(),
             54},
            {active_a() + root + block_a4(), 55}}}) {
        co_await write_bytes(files, data, bytes, drive);
        co_await write_bytes(files, published, pinned_a3, drive);
        sealed = take(co_await execute(lower, retry));
        require(
          sealed.seal.boundary
            && sealed.seal.boundary->position().value() == 8192
            && (co_await read_bytes(files, data, drive)) == sealed_bytes,
          "a seal below the recovered boundary did not end at its decision");
    }

    // A recovering publication opens metadata-only and roll-required; only
    // the recovered seal changes it.
    co_await write_bytes(files, data, active_a(), drive);
    const local_object_publication recovering{
      segment(), local_object_state::recovering, active_boundary(), {}};
    co_await put_publication(
      files, spec, local_object_state::recovering, active_boundary(), 2, drive);
    {
        using writer_type = segment_writer<Backend, Owner, Clock>;
        auto writer = take(
          co_await drive.lifecycle(
            writer_type::open_existing(
              files,
              owner,
              spec,
              0,
              {local_publication_generation::make(2).value(),
               recovering,
               descriptor(),
               origin(),
               {}},
              budget,
              seal_config(56),
              work)));
        runtime::first_failure failed;
        try {
            require(
              writer->recovered() && take(writer->roll_required())
                && writer->append_state() == model::append_state::active
                && !writer->capture(),
              "a recovering publication reopened for append");
            auto ordinary = co_await drive.lifecycle(
              writer->seal(no_facts{}, 0, work));
            require(
              ordinary.failure.failed() && !ordinary.boundary,
              "an ordinary seal ran on a recovered segment");
            // Refused before what it is said to hold is looked at.
            auto written = co_await drive.lifecycle(writer->write_recovered(
              runtime::file_position{8192},
              co_await installation_contract::buffer_async(
                segment_scan_contract::block_a3()),
              work,
              recovered_write_staged{}));
            require(
              !written && written.error().code() == errc::closed,
              "a recovered segment was written outside a decided seal");
            // Nor may it seal a verified extent: only an owner opened to
            // execute a durable decision truncates.
            auto extent = take(
              co_await drive.lifecycle(verify_local_segment_extent(
                files,
                owner,
                spec,
                0,
                segment_scan_contract::history_a(),
                runtime::file_position{8192},
                budget,
                segment_scan_contract::scan_limits(),
                work,
                [](const segment_scanned_object&) {
                    return seastar::make_ready_future<runtime::result<bool>>(
                      true);
                })));
            auto unauthorized = co_await drive.lifecycle(
              writer->seal_recovered(std::move(extent), no_facts{}, 0, work));
            require(
              unauthorized.failure.failed() && !unauthorized.boundary,
              "a recovered segment was sealed without a decision");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(writer->close()));
        take(failed.outcome());
    }
    require(
      (co_await read_bytes(files, data, drive)) == active_a(),
      "a recovering open changed bytes");
    sealed = take(
      co_await execute(at_footer, 57, local_object_state::recovering));
    require(
      sealed.seal.boundary
        && (co_await read_bytes(files, data, drive)) == sealed_bytes,
      "a recovering segment did not seal at its decision");
}

// A recovered seal's write takes its staging only from a reservation of the
// writer's own budget holding at least recovered_write_staging()'s price; each
// refusal fails the owner and writes nothing.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver>
seastar::future<> recovered_write_staging_held(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  workload_budget& other) {
    using writer_type = segment_writer<Backend, Owner, Clock>;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto data = data_path(spec, segment());
    co_await write_bytes(files, data, active_a(), drive);
    co_await put_publication(
      files, spec, local_object_state::active, active_boundary(), 1, drive);
    constexpr std::uint64_t unit = 4096;
    const runtime::file_position at{active_a().size()};
    enum class held_as : std::uint8_t {
        foreign,
        short_of_price,
        longer,
        price
    };
    struct attempt final {
        held_as held;
        std::optional<errc> refused;
        const char* message;
    };
    for (const auto& each : std::array{
           attempt{
             held_as::foreign,
             errc::wrong_context,
             "a recovered write took its staging from another budget"},
           attempt{
             held_as::short_of_price,
             errc::invalid_argument,
             "a recovered write took its staging from a reservation holding "
             "less than its price"},
           attempt{
             held_as::longer,
             errc::invalid_argument,
             "a recovered write longer than its staging's price was taken"},
           attempt{
             held_as::price,
             std::nullopt,
             "a recovered write its held staging covers was refused"}}) {
        auto writer = take(
          co_await drive.lifecycle(
            writer_type::open_recovered_seal(
              files,
              owner,
              spec,
              0,
              descriptor(),
              origin(),
              budget,
              seal_config(70),
              work)));
        runtime::first_failure failed;
        try {
            const auto priced = take(
              co_await drive.lifecycle(
                writer->recovered_write_staging(byte_count{unit}, work)));
            auto held = take(
              each.held == held_as::foreign
                ? other.try_reserve(priced)
                : budget.try_reserve(
                    each.held == held_as::short_of_price
                      ? byte_count{priced.value() - 1}
                      : priced));
            const auto length = each.held == held_as::longer ? 2 * unit : unit;
            auto written = co_await drive.lifecycle(writer->write_recovered(
              at,
              co_await installation_contract::buffer_async(
                std::string(length, 'w'), unit),
              work,
              recovered_write_staged{&held, priced}));
            if (each.refused)
                require(
                  !written && written.error().code() == *each.refused,
                  each.message);
            else
                require(written.has_value(), each.message);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        // A refusal failed the owner: its close reports it.
        auto closed = co_await drive.lifecycle(writer->close());
        if (each.refused && !failed.failed())
            require(
              !closed && closed.error().code() == *each.refused,
              "a refused recovered write did not fail its owner");
        else
            failed.observe(closed);
        take(failed.outcome());
        const auto bytes = co_await read_bytes(files, data, drive);
        require(
          each.refused ? bytes == active_a()
                       : bytes == active_a() + std::string(unit, 'w'),
          each.refused ? "a refused recovered write changed bytes"
                       : "a recovered write did not place its bytes");
    }
}

// One flush of the data file covers the root and the truncation before the
// sealed publication, so a crash just after it keeps exactly the sealed extent.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Flushes,
  typename Crash>
seastar::future<> crash_after_seal(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Flushes flushes,
  Crash crash) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto data = data_path(spec, segment());
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    co_await put_publication(
      files, spec, local_object_state::active, active_boundary(), 1, drive);
    co_await write_bytes(
      files,
      data,
      active_a() + segment_scan_contract::block_a3() + std::string(4096, '\0'),
      drive);
    const auto decision = co_await put_decision(
      files,
      spec,
      64,
      local_recovery_action::seal_at,
      8192,
      seal_plan(8192, active_boundary(), planned_a(2)),
      16384,
      drive);
    const auto root = sealed_root(
      8192,
      local_fixture::read("block_a1") + local_fixture::read("block_a2")
        + local_fixture::read("footer_a"),
      scope(100, 102, 0, 2, 4096, 8192),
      scope(101, 102, 1, 2, 4495, 4894),
      children_a(2));
    const auto before = flushes(data);
    auto sealed = take(
      co_await execute_seal<Clock>(
        files, owner, spec, budget, decision, 50, drive));
    require(
      sealed.seal.boundary && sealed.seal.boundary->position().value() == 8192,
      "the recovered seal did not seal at its decision");
    if (before)
        require(
          flushes(data) == *before + 1,
          "the recovered seal did not flush its data file exactly once");
    crash();
    require(
      (co_await read_bytes(files, data, drive)) == active_a() + root,
      "a crash after a recovered seal lost its root or truncation");
    auto generation = co_await segment_scan_contract::open_generation(
      files, owner, spec, budget, drive);
    const bool kept = generation.publication.state == local_object_state::sealed
                      && generation.publication.boundary
                      && generation.publication.boundary->digest().bytes()
                           == exact_digest(root);
    co_await segment_scan_contract::close_generation(generation, drive);
    require(kept, "a crash after a recovered seal lost its publication");
}

// Reconstruction happens only inside the recovered seal, slot by slot in file
// order; whatever cannot be proved leaves the segment and the WAL untouched.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver>
seastar::future<> reconstruction(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto paths = take(local_paths::make(spec.root));
    const local_segment_name name{segment().segment(), segment().generation()};
    const auto data = data_path(spec, segment());
    const auto published = take(
      paths.segment_file(0, name, local_segment_file::published));
    const auto wal_path = take(paths.wal(0, wal(1)));
    const auto a1 = local_fixture::read("block_a1");
    const auto a2 = local_fixture::read("block_a2");
    const auto footer_a = local_fixture::read("footer_a");
    const auto a3 = segment_scan_contract::block_a3();
    const auto footer_a3 = segment_scan_contract::footer_a3();
    const auto a4 = block_a4();
    const auto full_wal = interleaved() + prepare_a3() + prepare_a4();
    std::uint64_t sequence = 70, retry = 70;
    struct attempt final {
        recovered_seal_outcome outcome;
        std::string bytes;
    };
    // Resets the store, then executes a seal at `end` of the WAL's plan.
    const auto run = [&](
                       std::string segment_bytes,
                       std::string wal_bytes,
                       std::uint64_t end,
                       std::size_t planned,
                       std::uint64_t content_end)
      -> seastar::future<runtime::result<attempt>> {
        co_await write_bytes(files, data, segment_bytes, drive);
        co_await put_wal(files, spec, wal(1), wal_bytes, drive);
        co_await put_publication(
          files, spec, local_object_state::active, active_boundary(), 1, drive);
        const auto decision = co_await put_decision(
          files,
          spec,
          sequence++,
          local_recovery_action::seal_at,
          end,
          seal_plan(end, active_boundary(), planned_a(planned)),
          content_end,
          drive);
        auto outcome = co_await execute_seal<Clock>(
          files, owner, spec, budget, decision, retry++, drive);
        if (!outcome) co_return runtime::failure(outcome.error());
        require(
          (co_await read_bytes(files, wal_path, drive)) == wal_bytes,
          "a recovered seal changed the WAL");
        co_return attempt{*outcome, co_await read_bytes(files, data, drive)};
    };
    const auto sealed_at = [&](const attempt& done, std::uint64_t end) {
        return done.outcome.unresolved == recovered_seal_gap::none
               && done.outcome.seal.boundary
               && done.outcome.seal.boundary->position().value() == end;
    };

    // Two groups of candidates after the pinned footer; every byte placed is
    // exactly what the writer would have written.
    const auto sealed_extent = active_a() + a3 + footer_a3 + a4 + footer_a4();
    const auto root = sealed_root(
      16384,
      a1 + a2 + footer_a + a3 + footer_a3 + a4 + footer_a4(),
      scope(100, 104, 0, 4, 4096, 16384),
      scope(103, 104, 3, 4, 12288, footer_a4_at()),
      children_a(4));
    auto done = take(
      co_await run(
        active_a() + std::string(4096, '\0'), full_wal, 16384, 4, 24576));
    require(
      sealed_at(done, 16384) && done.outcome.blocks == 2
        && done.outcome.footers == 2 && done.bytes == sealed_extent + root,
      "candidates and their group footers were not reconstructed exactly");

    // Interrupted at any object or before the root: the same state.
    for (const auto& [bytes, blocks, footers] :
         std::array<std::tuple<std::string, std::uint32_t, std::uint32_t>, 2>{
           {{active_a() + a3 + std::string(12288 - 8192 - a3.size(), '\0'),
             1,
             2},
            {sealed_extent, 0, 0}}}) {
        done = take(co_await run(bytes, full_wal, 16384, 4, 24576));
        require(
          sealed_at(done, 16384) && done.outcome.blocks == blocks
            && done.outcome.footers == footers
            && done.bytes == sealed_extent + root,
          "an interrupted reconstruction did not resume to the same state");
    }

    // A later member's PREPARE lost: the owner seals after A3.
    const auto a3_root = sealed_root(
      12288,
      a1 + a2 + footer_a + a3 + footer_a3,
      scope(100, 103, 0, 3, 4096, 12288),
      scope(102, 103, 2, 3, 8192, 8192 + a3.size()),
      children_a(3));
    const auto partial_wal = interleaved() + prepare_a3();
    done = take(
      co_await run(
        active_a() + std::string(8192, '\0'), partial_wal, 12288, 3, 20480));
    require(
      sealed_at(done, 12288) && done.outcome.blocks == 1
        && done.outcome.footers == 1
        && done.bytes == active_a() + a3 + footer_a3 + a3_root,
      "a partial group was not closed after its surviving candidate");

    // A surviving later footer must name the reconstructed prefix.
    done = take(
      co_await run(
        active_a() + std::string(a3.size(), '\0') + footer_a3,
        partial_wal,
        12288,
        3,
        20480));
    require(
      sealed_at(done, 12288) && done.outcome.blocks == 1
        && done.outcome.footers == 0
        && done.bytes == active_a() + a3 + footer_a3 + a3_root,
      "a surviving footer did not verify the reconstruction");

    // A held run lost in a file recycled from another segment: its groups are
    // unwritten space here, reconstructed over as zeros.
    done = take(
      co_await run(
        active_a() + segment_scan_contract::stale_b(8192, 24576),
        partial_wal,
        12288,
        3,
        20480));
    require(
      sealed_at(done, 12288) && done.outcome.blocks == 1
        && done.outcome.footers == 1
        && done.bytes == active_a() + a3 + footer_a3 + a3_root,
      "a lost held run in a recycled file was not reconstructed from the "
      "WAL");

    // Nothing that cannot be proved changes a byte.
    struct unproved_case final {
        std::string segment_bytes, wal_bytes;
        std::uint64_t end;
        std::size_t planned;
        std::uint64_t content_end;
        recovered_seal_gap gap;
        std::uint64_t at;
        const char* message;
    };
    const auto foreign_a3 = block_a(102, 2, 8192, true, 2);
    const std::array cases{
      // An intact block other than the candidate holds its slot.
      unproved_case{
        active_a() + foreign_a3,
        partial_wal,
        12288,
        3,
        20480,
        recovered_seal_gap::conflict,
        8192,
        "a different intact block was overwritten"},
      // A surviving footer that does not name the reconstructed prefix.
      unproved_case{
        active_a() + std::string(a3.size(), '\0')
          + segment_scan_contract::footer_a3(1),
        partial_wal,
        12288,
        3,
        20480,
        recovered_seal_gap::conflict,
        8591,
        "a footer contradicting the reconstruction was kept or replaced"},
      // A gap after the footer that closes the last candidate is not a
      // boundary anyone proved.
      unproved_case{
        active_a() + std::string(8192, '\0'),
        partial_wal,
        16384,
        3,
        20480,
        recovered_seal_gap::unproved,
        8591,
        "a gap past the closing footer was filled"},
      // A4 skips a record, so the gap before it is not a footer's.
      unproved_case{
        active_a() + std::string(4096, '\0'),
        interleaved() + prepare_a3() + prepare_a4(4),
        16384,
        0,
        24576,
        recovered_seal_gap::unproved,
        8591,
        "a gap before a discontinuous candidate became a footer"},
    };
    for (const auto& test : cases) {
        auto plan = test.planned != 0 ? planned_a(test.planned)
                                      : std::vector<planned_prepare>{
                                          planned_a(3)[0],
                                          planned_a(3)[1],
                                          planned_a(3)[2],
                                          {20480, 24576, 12288, prepare_a4(4)}};
        co_await write_bytes(files, data, test.segment_bytes, drive);
        co_await put_wal(files, spec, wal(1), test.wal_bytes, drive);
        const auto boundary = co_await put_publication(
          files, spec, local_object_state::active, active_boundary(), 1, drive);
        const auto decision = co_await put_decision(
          files,
          spec,
          sequence++,
          local_recovery_action::seal_at,
          test.end,
          seal_plan(test.end, active_boundary(), plan),
          test.content_end,
          drive);
        auto outcome = take(
          co_await execute_seal<Clock>(
            files, owner, spec, budget, decision, retry++, drive));
        require(
          outcome.unresolved == test.gap && outcome.at
            && outcome.at->value() == test.at && !outcome.seal.boundary,
          test.message);
        require(
          (co_await read_bytes(files, data, drive)) == test.segment_bytes
            && (co_await read_bytes(files, published, drive)) == boundary
            && (co_await read_bytes(files, wal_path, drive)) == test.wal_bytes,
          test.message);
    }

    // The plan binds the WAL: a decision classified before A4 arrived names
    // another plan.
    co_await write_bytes(
      files, data, active_a() + std::string(4096, '\0'), drive);
    co_await put_wal(files, spec, wal(1), full_wal, drive);
    co_await put_publication(
      files, spec, local_object_state::active, active_boundary(), 1, drive);
    auto earlier = co_await put_decision(
      files,
      spec,
      sequence++,
      local_recovery_action::seal_at,
      12288,
      suffix_identity(segment(), 12288, planned_a(3)),
      20480,
      drive);
    auto stale = co_await execute_seal<Clock>(
      files, owner, spec, budget, earlier, retry++, drive);
    require(
      !stale && stale.error().code() == errc::wrong_context,
      "a decision survived a change of its suffix plan");

    // Damage to the pinned footer is proven corruption: nothing is rebuilt.
    auto damaged = active_a() + std::string(4096, '\0');
    damaged[4894 + 40] ^= 1;
    auto corrupt = co_await run(damaged, full_wal, 16384, 4, 24576);
    require(
      !corrupt && corrupt.error().code() == errc::corrupt_data
        && (co_await read_bytes(files, data, drive)) == damaged,
      "damage below the pin was reconstructed over");
}

// A reconstructed block and its footer at every kind of place in a unit; the
// sealed extent is what the writer would have written.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver>
seastar::future<> reconstruction_residues(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto data = data_path(spec, segment());
    const auto a1 = local_fixture::read("block_a1");
    const auto a2 = local_fixture::read("block_a2");
    const auto footer_a = local_fixture::read("footer_a");
    const std::uint64_t unit = 4096;
    std::uint64_t sequence = 70, retry = 70;
    // A3 begins at 8192 and its footer 401 bytes and its value later.
    constexpr std::array<std::size_t, 10> values{
      121, 1000, 3446, 3447, 3448, 3694, 3695, 3696, 5000, 8000};
    for (const auto value : values) {
        const auto child = valued_child(102, value);
        const auto a3 = block_wire(
          child,
          {segment_write_context::make(
             segment(),
             alignment(unit),
             model::segment_relative_end{2},
             runtime::file_position{8192})
             .value(),
           runtime::file_position{4096},
           batch_expected()},
          32,
          segment_block_stamps{
            runtime::wall_time{2}, runtime::file_position{4096}});
        const auto at = 8192 + a3.size();
        const auto footer = footer_wire(
          {scope(100, 103, 0, 3, 4096, at),
           3,
           scope(102, 103, 2, 3, 8192, at),
           segment_scan_contract::times_a(),
           crc(a1 + a2 + footer_a + a3)},
          {segment_scan_contract::history_a(), runtime::file_position{at}});
        const auto end = at + footer.size();
        auto children = children_a(2);
        children.push_back(child);
        const auto root = sealed_root(
          end,
          a1 + a2 + footer_a + a3 + footer,
          scope(100, 103, 0, 3, 4096, end),
          scope(102, 103, 2, 3, 8192, at),
          children);
        const auto prepare = prepare_at(child, 16384, segment(), 2, 8192, 2);
        auto plan = planned_a(2);
        plan.push_back({16384, 16384 + prepare.size(), 8192, prepare});
        const auto wal_bytes = interleaved() + prepare;
        co_await write_bytes(
          files, data, active_a() + std::string(unit, '\0'), drive);
        co_await put_wal(files, spec, wal(1), wal_bytes, drive);
        co_await put_publication(
          files, spec, local_object_state::active, active_boundary(), 1, drive);
        const auto decision = co_await put_decision(
          files,
          spec,
          sequence++,
          local_recovery_action::seal_at,
          end,
          seal_plan(end, active_boundary(), plan),
          16384 + prepare.size(),
          drive);
        const auto done = take(
          co_await execute_seal<Clock>(
            files, owner, spec, budget, decision, retry++, drive));
        require(
          end % unit == 0 && done.unresolved == recovered_seal_gap::none
            && done.seal.boundary
            && done.seal.boundary->position().value() == end && done.blocks == 1
            && done.footers == 1
            && (co_await read_bytes(files, data, drive))
                 == active_a() + a3 + footer + root,
          "a reconstructed block and its closing footer were not written "
          "exactly at an offset of their unit");
    }
}

inline runtime::file_path parent_of(const runtime::file_path& path) {
    return take(
      runtime::file_path::make(
        path.value().substr(0, path.value().rfind('/'))));
}
inline runtime::file_path temporary_of(
  const runtime::file_path& path,
  std::uint64_t generation,
  std::uint8_t attempt = 0) {
    const auto split = path.value().rfind('/');
    return take(local_child_path(
      parent_of(path),
      take(local_temporary_name(
        take(runtime::file_name::make(path.value().substr(split + 1))),
        take(local_publication_generation::make(generation)),
        attempt))));
}
struct decisions_seen final {
    std::vector<recovery_decision_record>* out;
    seastar::future<runtime::result<bool>>
    operator()(const recovery_decision_record& value) const {
        out->push_back(value);
        return seastar::make_ready_future<runtime::result<bool>>(true);
    }
};
template<typename Backend, typename Owner, typename Driver>
seastar::future<runtime::result<recovery_decision_discovery>> discover(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  const local_shard_control& fields,
  std::span<const local_segment_descriptor> catalog,
  std::vector<recovery_decision_record>& out,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_return co_await drive.lifecycle(discover_recovery_decisions(
      files,
      owner,
      spec,
      0,
      fields,
      catalog,
      budget,
      {limits(), 16},
      work,
      decisions_seen{&out}));
}
template<typename Backend, typename Owner, typename Driver>
seastar::future<runtime::result<recovery_inventory>> inventory(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  std::span<const recovery_catalog_entry> catalog,
  std::span<const recovery_decision_record> decisions,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array specs{spec};
    co_return co_await drive.lifecycle(open_recovery_inventory(
      files,
      owner,
      std::span<const local_device_spec>{specs},
      0,
      catalog,
      decisions,
      budget,
      limits(),
      merge_limits().segment,
      work));
}
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver>
seastar::future<runtime::result<recovered_publications>> publish(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  const recovery_planner& planned,
  const recovery_inventory& found,
  const recovery_tails& tails,
  std::span<const recovery_visibility> visible,
  std::uint64_t retry,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const std::array specs{spec};
    co_return co_await drive.lifecycle(
      publish_recovered_segments<Clock>(
        files,
        owner,
        std::span<const local_device_spec>{specs},
        0,
        planned,
        found,
        tails,
        spec,
        visible,
        budget,
        seal_config(retry),
        {},
        work));
}

// Restart settles interrupted operations from durable records and exact files
// before the merge reads anything; leftovers are recognised by their exact
// names, never read or changed.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver>
seastar::future<> interruptions(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto paths = take(local_paths::make(spec.root));
    const local_segment_name name{segment().segment(), segment().generation()};
    const auto data = data_path(spec, segment());
    const auto published = take(
      paths.segment_file(0, name, local_segment_file::published));
    const auto wal_path = take(paths.wal(0, wal(1)));
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    const auto a1 = local_fixture::read("block_a1");
    const auto a2 = local_fixture::read("block_a2");
    const auto footer_a = local_fixture::read("footer_a");
    co_await put_publication(
      files, spec, local_object_state::active, pin_a3(), 1, drive);
    const auto decision = co_await put_decision(
      files,
      spec,
      65,
      local_recovery_action::seal_at,
      8192,
      seal_plan(8192, pin_a3(), planned_a(2)),
      16384,
      drive);
    const auto root = sealed_root(
      8192,
      a1 + a2 + footer_a,
      scope(100, 102, 0, 2, 4096, 8192),
      scope(101, 102, 1, 2, 4495, 4894),
      children_a(2));
    // The root replaced A3's group; truncation and publication never ran.
    co_await write_bytes(files, data, active_a() + root + block_a4(), drive);
    // A decision's and a publication's temporaries, and a successor header
    // the head chain never reached.
    const auto pending = temporary_of(
      take(paths.sequence_file(0, local_sequence_file::decision, 70)), 70);
    co_await write_bytes(files, pending, std::string(4096, 'x'), drive);
    const auto replacing = temporary_of(published, 2);
    co_await write_bytes(files, replacing, std::string(4096, 'y'), drive);
    const auto orphan = take(paths.wal(0, wal(9)));
    co_await put_wal(
      files, spec, wal(9), local_fixture::read("wal_successor_gap"), drive);
    // An earlier seal attempt's retry bundle that no publication names.
    const auto abandoned = take(
      paths.object(0, name, take(local_object_sequence::make(57))));
    take(
      co_await drive.lifecycle(files.create_directories(parent_of(abandoned))));
    co_await write_bytes(files, abandoned, std::string(4096, 'z'), drive);
    // Segment B is being deleted.
    const auto deleting = co_await put_publication(
      files,
      spec,
      local_object_state::deleting,
      std::nullopt,
      3,
      drive,
      segment_b());
    auto fields = head_control();
    fields.decision_high = local_decision_high{128};
    const std::array descriptors{descriptor(), descriptor_b()};
    const std::array catalog{
      recovery_catalog_entry{descriptor(), segment_head(), origin()},
      recovery_catalog_entry{descriptor_b(), segment_head_b(), origin_b()}};

    {
        const std::array targets{target_a(pin_a3())};
        auto planned = co_await plan(
          files, owner, spec, budget, targets, drive, fields);
        require(
          !planned.ready()
            && planned.segments()[0].action == recovery_plan_action::stop
            && planned.segments()[0].reason == recovery_plan_reason::corruption,
          "the merge alone did not read the replaced footer as damage");
    }

    std::vector<recovery_decision_record> found;
    {
        // A sequence above the decision high mark was never allocated.
        auto low = fields;
        low.decision_high = local_decision_high{64};
        auto refused = co_await discover(
          files, owner, spec, budget, low, descriptors, found, drive);
        require(
          !refused && refused.error().code() == errc::wrong_context,
          "a decision above the high mark was read");
        found.clear();
        // Outside the catalog a decision is retained, never acted on.
        auto outside = take(
          co_await discover(
            files,
            owner,
            spec,
            budget,
            fields,
            std::span<const local_segment_descriptor>{},
            found,
            drive));
        require(
          outside.complete && outside.unmatched == 1 && outside.decisions == 0
            && outside.temporaries == 1 && found.empty(),
          "a decision outside the catalog was visited");
    }
    auto discovered = take(
      co_await discover(
        files, owner, spec, budget, fields, descriptors, found, drive));
    require(
      discovered.complete && discovered.decisions == 1
        && discovered.temporaries == 1 && discovered.unmatched == 0
        && found.size() == 1 && found[0].pin == decision
        && found[0].value.action == local_recovery_action::seal_at
        && found[0].value.target_position.value() == 8192,
      "the durable seal decision was not discovered under its pin");

    // A restarted log holds what discovery found before it takes any
    // resolution: a seal of the same segment at another end conflicts.
    {
        using control_type = local_control_owner<Backend, Owner>;
        using allocator_type = local_id_allocator<Backend, Owner>;
        using log_type = recovery_decision_log<Backend, Owner>;
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        co_await write_bytes(
          files,
          take(paths.control(0)),
          local_fixture::read("control_head"),
          drive);
        auto control = take(
          co_await drive.lifecycle(
            control_type::open(
              files, owner, spec, 0, true, budget, limits(), work)));
        std::unique_ptr<allocator_type> ids;
        std::unique_ptr<log_type> log;
        runtime::first_failure failed;
        try {
            ids = take(allocator_type::make(*control, budget, 4));
            log = take(
              log_type::make(
                files, owner, spec, 0, *ids, budget, {limits(), 8}));
            const auto held = take(
              co_await drive.lifecycle(
                log->adopt(found[0].pin, descriptor(), work)));
            const std::array specs{spec};
            auto other = co_await decide_seal(
              *log,
              files,
              owner,
              spec,
              budget,
              suffix_source(specs, target_a(pin_a3())),
              recovery_seal_resolution{
                segment(), runtime::file_position{12288}, 906},
              drive);
            require(
              held.value == found[0].value
                && other.status == recovery_decision_status::conflict
                && other.record.pin == decision,
              "a restarted log accepted a seal contradicting a durable one");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (log) failed.observe(co_await drive.lifecycle(log->close()));
        log.reset();
        if (ids) failed.observe(co_await drive.lifecycle(ids->close()));
        ids.reset();
        failed.observe(co_await drive.lifecycle(control->close()));
        control.reset();
        take(failed.outcome());
    }

    {
        auto opened = take(
          co_await inventory(
            files, owner, spec, budget, catalog, found, drive));
        require(
          opened.entries.size() == 2
            && opened.entries[0].state == recovery_entry_state::sealing
            && opened.entries[0].pending_seal == decision
            && opened.entries[1].state == recovery_entry_state::deleting
            && opened.targets.empty(),
          "a pending seal or a deleting segment was handed to the merge");
        auto sealed = take(
          co_await execute_seal<Clock>(
            files,
            owner,
            spec,
            budget,
            *opened.entries[0].pending_seal,
            58,
            drive));
        require(
          sealed.seal.boundary
            && sealed.seal.boundary->position().value() == 8192
            && (co_await read_bytes(files, data, drive)) == active_a() + root,
          "the resumed seal did not end at its decision");
    }
    auto opened = take(
      co_await inventory(files, owner, spec, budget, catalog, found, drive));
    require(
      opened.entries.size() == 2
        && opened.entries[0].state == recovery_entry_state::target
        && !opened.entries[0].pending_seal && opened.targets.size() == 1
        && opened.targets[0].state == local_object_state::sealed
        && opened.targets[0].pin
        && opened.targets[0].pin->position().value() == 8192
        && opened.entries[1].state == recovery_entry_state::deleting,
      "the seal decision was not consumed by the sealed publication");
    auto planned = co_await plan(
      files, owner, spec, budget, opened.targets, drive, fields);
    require(
      planned.ready()
        && planned.segments()[0].action == recovery_plan_action::retain
        && planned.wal().action == recovery_plan_action::activate_successor
        && planned.wal().unresolved == 1,
      "the resumed seal did not leave a ready plan");
    require(
      (co_await read_bytes(files, pending, drive)) == std::string(4096, 'x')
        && (co_await read_bytes(files, replacing, drive))
             == std::string(4096, 'y')
        && (co_await read_bytes(files, orphan, drive))
             == local_fixture::read("wal_successor_gap")
        && (co_await read_bytes(files, abandoned, drive))
             == std::string(4096, 'z')
        && (co_await read_bytes(files, wal_path, drive)) == interleaved()
        && (co_await read_bytes(
             files,
             take(paths.segment_file(
               0,
               {segment_b().segment(), segment_b().generation()},
               local_segment_file::published)),
             drive))
             == deleting,
      "restart changed a leftover, the WAL or a deleting segment");

    // What a restart finds of a removal, by where the segment's directory
    // is and what its owner's catalog says of it.
    const auto own = take(paths.segment(0, name));
    const auto marked = take(paths.deleting(0, name));
    const auto asked = [](std::optional<segment_immutable_expectation> sealed) {
        return std::array{
          recovery_catalog_entry{
            descriptor(),
            segment_head(),
            origin(),
            deletion_authorization{segment(), sealed}},
          recovery_catalog_entry{descriptor_b(), segment_head_b(), origin_b()}};
    };
    std::optional<segment_immutable_expectation> identity;
    {
        // Expiring, named as not sealed: nothing changes for it.
        const auto wrong = asked(std::nullopt);
        const auto kept = take(
          co_await inventory(files, owner, spec, budget, wrong, found, drive));
        require(
          kept.entries[0].state == recovery_entry_state::target
            && kept.entries[0].refused == authorization_verdict::sealed_here
            && kept.entries[0].sealed && !kept.entries[0].marked
            && kept.targets.size() == 1,
          "a removal was started for an authorization that does not name "
          "what the device holds");
        identity = kept.entries[0].sealed;
    }
    const auto exact = asked(identity);
    {
        // Named as what it is: its removal starts, and the merge is not given
        // it.
        const auto starts = take(
          co_await inventory(files, owner, spec, budget, exact, found, drive));
        require(
          starts.entries[0].state == recovery_entry_state::deleting
            && !starts.entries[0].marked && !starts.entries[0].refused
            && starts.entries[0].device == spec.owner.device()
            && starts.entries[0].expiring == exact[0].expiring
            && starts.targets.empty(),
          "an expiring segment the device holds as authorized is not "
          "being removed");
    }
    // Under its deleting name it is being removed whatever the catalog
    // says, and nothing inside is read.
    take(
      co_await drive.lifecycle(
        files.rename(own, marked, runtime::file_rename_policy::no_replace)));
    for (const bool expires : {false, true}) {
        const auto listed = expires ? exact : catalog;
        const auto resumed = take(
          co_await inventory(files, owner, spec, budget, listed, found, drive));
        require(
          resumed.entries.size() == 2
            && resumed.entries[0].state == recovery_entry_state::deleting
            && resumed.entries[0].marked
            && resumed.entries[0].device == spec.owner.device()
            && resumed.entries[0].expiring.has_value() == expires
            && resumed.entries[1].state == recovery_entry_state::deleting
            && !resumed.entries[1].marked && resumed.targets.empty(),
          "a directory under its deleting name is not a removal to go on "
          "with");
    }
    // Under neither name: lost when its owner lists it as retained, and a
    // removal that finished when its owner says it expires.
    take(
      co_await drive.lifecycle(files.rename(
        marked,
        take(runtime::file_path::make(spec.root.value() + "/elsewhere")),
        runtime::file_rename_policy::no_replace)));
    {
        const auto lost = co_await inventory(
          files, owner, spec, budget, catalog, found, drive);
        const auto gone = take(
          co_await inventory(files, owner, spec, budget, exact, found, drive));
        require(
          !lost && lost.error().code() == errc::not_found
            && gone.entries.size() == 2
            && gone.entries[0].state == recovery_entry_state::gone
            && gone.entries[0].device == device_store_id{}
            && !gone.entries[0].marked && gone.targets.empty(),
          "a segment no device holds was not lost, or one that expires "
          "was not reported gone");
    }
}

// Before restart changes anything every configured device must be an existing
// store this configuration owns; every device is reported, the set takes the
// most severe, and nothing is written.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> device_gate(
  Backend& files,
  Owner& owner,
  std::span<const local_device_spec> specs,
  workload_budget& budget,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    // The configured set is initialized together: it has one control device.
    const auto initialize = [&] {
        return drive.lifecycle(initialize_local_stores(
          files,
          owner,
          specs,
          {local_store_intent::create_or_resume},
          budget,
          limits(),
          work,
          storage::testing::local_walks_here{}));
    };
    take((co_await initialize()).failure.outcome());
    // Shard `shard`'s restart: each device's root and that shard's own
    // directory there.
    const auto inspect = [&](std::uint32_t shard) {
        return drive.lifecycle(inspect_local_recovery(
          files, owner, specs, shard, budget, limits(), work));
    };
    const auto verdicts = [](
                            const recovery_store_report& report,
                            recovery_store_verdict all,
                            recovery_store_verdict data) {
        return report.inspected == 2 && report.verdict == std::max(all, data)
               && report.devices[0].verdict == all
               && report.devices[1].verdict == data;
    };
    auto report = take(co_await inspect(0));
    require(
      verdicts(
        report, recovery_store_verdict::ready, recovery_store_verdict::ready)
        && report.devices[1].store
        && report.devices[1].store->interrupted_creations == 0,
      "bootstrapped devices were not ready");

    const auto data = specs[1];
    const auto data_paths = take(local_paths::make(data.root));
    const auto marker = take(data_paths.store());
    const auto identity = co_await read_bytes(files, marker, drive);
    const auto other = co_await read_bytes(
      files, take(take(local_paths::make(specs[0].root)).store()), drive);
    for (const auto& [bytes, expected] :
         std::array<std::pair<std::string, recovery_store_verdict>, 3>{
           {{local_fixture::read("future_minimum"),
             recovery_store_verdict::unsupported},
            {local_fixture::read("reserved_common"),
             recovery_store_verdict::corrupt},
            {other, recovery_store_verdict::corrupt}}}) {
        co_await write_bytes(files, marker, bytes, drive);
        report = take(co_await inspect(0));
        require(
          verdicts(report, recovery_store_verdict::ready, expected)
            && report.devices[1].error
            && (co_await read_bytes(files, marker, drive)) == bytes,
          "a device's identity was not refused as it stands");
    }
    co_await write_bytes(files, marker, identity, drive);

    const auto control = take(
      take(local_paths::make(specs[0].root)).control(1));
    const auto fields = co_await read_bytes(files, control, drive);
    take(co_await drive.lifecycle(files.remove_file(control)));
    report = take(co_await inspect(1));
    require(
      verdicts(
        report,
        recovery_store_verdict::incomplete,
        recovery_store_verdict::ready)
        && !take(co_await drive.lifecycle(files.exists(control))),
      "a missing control was not incomplete");
    // Shard 1's control is shard 1's to find: shard 0's restart walks no other
    // shard's directory.
    report = take(co_await inspect(0));
    require(
      verdicts(
        report, recovery_store_verdict::ready, recovery_store_verdict::ready),
      "a restart judged another shard's directory");
    co_await write_bytes(files, control, fields, drive);

    // The data device's disk is replaced by an empty one.
    for (std::uint32_t shard = 0; shard < data.identity.shard_count; ++shard) {
        const auto segments = take(
          data_paths.buckets(shard, local_bucket_kind::segment));
        take(co_await drive.lifecycle(files.remove_directory(segments)));
        take(
          co_await drive.lifecycle(
            files.remove_directory(parent_of(segments))));
    }
    take(
      co_await drive.lifecycle(files.remove_directory(parent_of(
        parent_of(take(data_paths.buckets(0, local_bucket_kind::segment)))))));
    take(co_await drive.lifecycle(files.remove_file(marker)));
    report = take(co_await inspect(0));
    require(
      verdicts(
        report, recovery_store_verdict::ready, recovery_store_verdict::lost)
        && !take(co_await drive.lifecycle(files.exists(marker))),
      "an empty device was not lost, or was started again");
    take((co_await initialize()).failure.outcome());

    // Creation stopped after the descriptor and the data file's temporary.
    take((co_await drive.lifecycle(publish_local_segment_descriptor(
            files,
            owner,
            data,
            0,
            descriptor(),
            segment_head(),
            budget,
            limits(),
            work,
            {})))
           .failure.outcome());
    const auto temporary = temporary_of(
      take(data_paths.segment_file(
        0,
        {segment().segment(), segment().generation()},
        local_segment_file::data)),
      1);
    co_await write_bytes(
      files, temporary, local_fixture::read("data_header_a"), drive);
    report = take(co_await inspect(0));
    require(
      verdicts(
        report, recovery_store_verdict::ready, recovery_store_verdict::ready)
        && report.devices[1].store
        && report.devices[1].store->interrupted_creations == 1
        && (co_await read_bytes(files, temporary, drive))
             == local_fixture::read("data_header_a"),
      "an interrupted segment creation was a gap in the store");
}

// A recovered prefix seeds evidence only after one new flush of its data file;
// only then does a recovering publication pin its recovered boundary.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver>
seastar::future<> recovering_publication(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto paths = take(local_paths::make(spec.root));
    const local_segment_name name{segment().segment(), segment().generation()};
    const auto data = data_path(spec, segment());
    const auto published = take(
      paths.segment_file(0, name, local_segment_file::published));
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    // A3 after footer_a is a suffix no PREPARE names.
    const auto a3 = segment_scan_contract::block_a3();
    const auto bytes = segment_scan_contract::active_a() + a3
                       + std::string(12288 - 8192 - a3.size(), '\0');
    co_await write_bytes(files, data, bytes, drive);
    const auto initial = co_await put_publication(
      files, spec, local_object_state::active, std::nullopt, 1, drive);
    const std::array catalog{
      recovery_catalog_entry{descriptor(), segment_head(), origin()}};
    const std::array beyond{
      recovery_visibility{segment(), model::range_logical_end{103}}};

    auto found = take(
      co_await inventory(
        files,
        owner,
        spec,
        budget,
        catalog,
        std::span<const recovery_decision_record>{},
        drive));
    require(
      found.targets.size() == 1
        && found.targets[0].state == local_object_state::active
        && !found.targets[0].pin,
      "the active segment was not a target");
    {
        // A plan that has not finished authorizes nothing.
        auto unfinished = take(recovery_planner::make(found.targets, budget));
        auto refused = co_await publish<Clock>(
          files,
          owner,
          spec,
          budget,
          unfinished,
          found,
          recovery_tails{},
          beyond,
          70,
          drive);
        require(
          !refused && refused.error().code() == errc::wrong_context
            && (co_await read_bytes(files, published, drive)) == initial,
          "a plan that had not finished published a segment");
    }
    {
        recovery_tails tails;
        auto planned = co_await plan(
          files,
          owner,
          spec,
          budget,
          found.targets,
          drive,
          head_control(),
          &tails);
        require(
          planned.ready()
            && planned.segments()[0].action
                 == recovery_plan_action::publish_recovering
            && planned.segments()[0].boundary == active_boundary()
            && planned.segments()[0].recovered_end.value() == 102
            && planned.segments()[0].suffix == 1,
          "the restart did not plan a recovering publication");
        auto outcome = take(
          co_await publish<Clock>(
            files,
            owner,
            spec,
            budget,
            planned,
            found,
            tails,
            beyond,
            71,
            drive));
        require(
          outcome.complete && outcome.segments.size() == 1
            && outcome.segments[0].published && !outcome.segments[0].failure
            && outcome.segments[0].reads
                 == recovery_read_bound{model::range_logical_end{102}, true},
          "the recovering publication did not complete");
    }
    {
        auto generation = co_await segment_scan_contract::open_generation(
          files, owner, spec, budget, drive);
        require(
          generation.generation.value() == 2
            && generation.publication.state == local_object_state::recovering
            && generation.publication.boundary == active_boundary()
            && generation.publication.roots.empty(),
          "the recovering publication does not pin the recovered boundary");
        co_await segment_scan_contract::close_generation(generation, drive);
    }
    require(
      (co_await read_bytes(files, data, drive)) == bytes
        && (co_await read_bytes(files, take(paths.wal(0, wal(1))), drive))
             == interleaved(),
      "a recovering publication changed the segment or the WAL");
    const auto recovering = co_await read_bytes(files, published, drive);

    // The pin is never lowered, and an unchanged publication not repeated.
    {
        using writer_type = segment_writer<Backend, Owner, Clock>;
        const local_object_publication current{
          segment(), local_object_state::recovering, active_boundary(), {}};
        auto writer = take(
          co_await drive.lifecycle(
            writer_type::open_existing(
              files,
              owner,
              spec,
              0,
              {local_publication_generation::make(2).value(),
               current,
               descriptor(),
               origin(),
               {}},
              budget,
              seal_config(72),
              work)));
        runtime::first_failure failed;
        try {
            // Another footer at the pin's own position.
            const auto other = take(
              local_footer_reference::make(
                active_boundary().position(),
                active_boundary().bytes(),
                6,
                codec::immutable_object_digest{exact_digest("other")}));
            for (const auto& [boundary, code] : std::array<
                   std::pair<std::optional<local_footer_reference>, errc>,
                   3>{
                   {{std::nullopt, errc::wrong_context},
                    {other, errc::wrong_context},
                    {active_boundary(), errc::invalid_argument}}}) {
                auto refused = co_await drive.lifecycle(
                  writer->publish_recovering(boundary, work));
                require(
                  !refused && refused.error().code() == code,
                  "a recovering publication lowered or repeated its pin");
            }
            require(
              take(writer->roll_required()),
              "a recovering segment accepted appends");
        } catch (...) {
            failed.observe(std::current_exception());
        }
        failed.observe(co_await drive.lifecycle(writer->close()));
        take(failed.outcome());
    }
    require(
      (co_await read_bytes(files, published, drive)) == recovering,
      "a refused recovering publication changed the pointer");

    // The next restart finds it recovering at its boundary and keeps it.
    auto again = take(
      co_await inventory(
        files,
        owner,
        spec,
        budget,
        catalog,
        std::span<const recovery_decision_record>{},
        drive));
    require(
      again.targets.size() == 1
        && again.targets[0].state == local_object_state::recovering
        && again.targets[0].pin == active_boundary(),
      "the recovering segment did not resume at its pin");
    recovery_tails tails;
    auto replanned = co_await plan(
      files, owner, spec, budget, again.targets, drive, head_control(), &tails);
    const std::array below{
      recovery_visibility{segment(), model::range_logical_end{101}}};
    auto kept = take(
      co_await publish<Clock>(
        files, owner, spec, budget, replanned, again, tails, below, 73, drive));
    require(
      replanned.ready()
        && replanned.segments()[0].action == recovery_plan_action::retain
        && kept.complete && kept.segments.size() == 1
        && !kept.segments[0].published
        && kept.segments[0].action == recovery_plan_action::retain
        && kept.segments[0].reads
             == recovery_read_bound{model::range_logical_end{101}, false}
        && (co_await read_bytes(files, published, drive)) == recovering,
      "an unchanged recovering segment was flushed or published again");
}

// Damage to one 4-KiB slot of a file image, each a shape a log reader meets.
enum class slot_damage : std::uint8_t {
    // Never written, or written with zeros.
    zeros,
    // Only the header's first bytes are zero.
    zeroed_header,
    // One checksum byte differs.
    checksum,
    // Another family's integrity-valid envelope, its checksums repaired.
    family,
    // A longer body length, its checksums repaired.
    length,
    // Bytes that were never an envelope.
    garbage,
    // A valid PREPARE written for another position.
    stale,
};
inline std::string
damage_slot(std::string image, std::size_t at, slot_damage kind) {
    auto slot = image.substr(at, 4096);
    switch (kind) {
    case slot_damage::zeros:
        slot.assign(4096, '\0');
        break;
    case slot_damage::zeroed_header:
        std::fill_n(slot.begin(), 32, '\0');
        break;
    case slot_damage::checksum:
        slot[24] ^= 1;
        break;
    case slot_damage::family:
        put(slot, 4, 6, 2);
        repair(slot);
        break;
    case slot_damage::length:
        put(slot, 12, get(slot, 12, 4) + 4096, 4);
        repair(slot);
        break;
    case slot_damage::garbage:
        slot.assign(4096, 'x');
        break;
    case slot_damage::stale:
        slot = local_fixture::read("prepare_a1");
        break;
    }
    image.replace(at, 4096, slot);
    return image;
}

// Every damage shape a log reader's own tests construct: the head ends its
// content at its first damage and later records are never resynced to; below a
// rotated file's sealed end it is proven corruption. No damage is truncated,
// repaired or deleted.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> source_cases(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto paths = take(local_paths::make(spec.root));
    const auto a = data_path(spec, segment());
    const auto head_path = take(paths.wal(0, wal(1)));
    const auto successor_path = take(paths.wal(0, wal(9)));
    co_await write_bytes(files, a, active_a(), drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    const std::array targets{target_a(), target_b()};
    const auto contains =
      [](const std::vector<std::string>& out, std::string_view line) {
          return std::find(out.begin(), out.end(), line) != out.end();
      };
    // The head's content ends at `end`; every byte stays.
    const auto head_ends = [&](
                             std::string bytes,
                             std::uint64_t end,
                             std::string region,
                             const char* message) -> seastar::future<> {
        co_await put_wal(files, spec, wal(1), bytes, drive);
        std::vector<std::string> out;
        auto merged = take(
          co_await merge(files, owner, spec, budget, targets, out, drive));
        require(
          merged.wal.content_end
            && merged.wal.content_end->position().value() == end
            && contains(out, region),
          message);
        auto planned = co_await plan(
          files, owner, spec, budget, targets, drive);
        require(
          planned.ready()
            && planned.wal().action == recovery_plan_action::activate_successor
            && planned.wal().predecessor
            && planned.wal().predecessor->position().value() == end
            && planned.segments()[0].boundary == active_boundary()
            && planned.segments()[0].candidates == 0,
          message);
        require(
          (co_await read_bytes(files, head_path, drive)) == bytes
            && (co_await read_bytes(files, a, drive)) == active_a(),
          message);
    };

    // Interior damage to the second PREPARE: the third never becomes evidence.
    for (const auto kind :
         {slot_damage::zeros,
          slot_damage::zeroed_header,
          slot_damage::checksum,
          slot_damage::family,
          slot_damage::length,
          slot_damage::garbage,
          slot_damage::stale}) {
        const auto bytes = damage_slot(interleaved(), 8192, kind);
        co_await head_ends(
          bytes,
          8192,
          "region wal1 8192-16384 @uncertified_tail",
          "interior head damage was read past or accepted");
        std::vector<std::string> out;
        take(co_await merge(files, owner, spec, budget, targets, out, drive));
        require(
          contains(out, "slot A 4495 @footer_only")
            && contains(out, "slot B 4096 @footer_only"),
          "a PREPARE after the head's damage became evidence");
    }
    // A final PREPARE overlong or cut at any depth: the head ends before it.
    {
        auto past = interleaved();
        auto last = past.substr(12288);
        put(last, 12, get(last, 12, 4) + 8192, 4);
        repair(last);
        past.replace(12288, 4096, last);
        co_await head_ends(
          past,
          12288,
          "region wal1 12288-16384 @uncertified_tail",
          "a length past the end of the file was read as an end or data");
    }
    for (const std::size_t kept : {1U, 31U, 32U, 2048U, 4092U}) {
        const auto cut = interleaved().substr(0, 12288 + kept);
        co_await head_ends(
          cut,
          12288,
          "region wal1 12288-" + number(12288 + kept) + " @uncertified_tail",
          "a cut final PREPARE was not ended before");
    }

    // Below a rotated file's sealed end: proven corruption.
    const auto successor = local_fixture::read("wal_successor_gap");
    co_await put_wal(files, spec, wal(9), successor, drive);
    const auto rotated_stops =
      [&](std::string bytes, const char* message) -> seastar::future<> {
        co_await put_wal(files, spec, wal(1), bytes, drive);
        auto planned = co_await plan(
          files, owner, spec, budget, targets, drive, chain_control());
        require(
          !planned.ready() && planned.wal().action == recovery_plan_action::stop
            && planned.wal().reason == recovery_plan_reason::corruption,
          message);
        require(
          (co_await read_bytes(files, head_path, drive)) == bytes
            && (co_await read_bytes(files, successor_path, drive)) == successor,
          message);
    };
    for (const auto kind :
         {slot_damage::zeros,
          slot_damage::zeroed_header,
          slot_damage::checksum,
          slot_damage::family,
          slot_damage::length,
          slot_damage::garbage,
          slot_damage::stale})
        co_await rotated_stops(
          damage_slot(interleaved(), 8192, kind),
          "damage in a sealed prefix did not stop recovery");
    // A rotated file shorter than its sealed end is refused as corrupt.
    {
        const auto cut = interleaved().substr(0, 12288 + 100);
        co_await put_wal(files, spec, wal(1), cut, drive);
        std::vector<std::string> out;
        auto refused = co_await merge(
          files,
          owner,
          spec,
          budget,
          targets,
          out,
          drive,
          2,
          std::nullopt,
          std::numeric_limits<std::size_t>::max(),
          chain_control());
        require(
          !refused
            && recovery_failure_verdict(refused.error().code())
                 == recovery_store_verdict::corrupt
            && out.empty(),
          "a rotated file shorter than its sealed end was not refused");
        require(
          (co_await read_bytes(files, head_path, drive)) == cut
            && (co_await read_bytes(files, successor_path, drive)) == successor,
          "a refused rotated file was changed");
    }
    // A cut record at the end of the head, after an intact rotated file,
    // keeps the rotated content and ends the head before it.
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    {
        const auto torn = successor
                          + local_fixture::read("prepare_a1").substr(0, 2048);
        co_await put_wal(files, spec, wal(9), torn, drive);
        auto planned = co_await plan(
          files, owner, spec, budget, targets, drive, chain_control());
        require(
          planned.ready()
            && planned.wal().action == recovery_plan_action::activate_successor
            && planned.wal().predecessor
            && planned.wal().predecessor->incarnation() == wal(9)
            && planned.wal().predecessor->position().value() == 4096
            && (co_await read_bytes(files, successor_path, drive)) == torn,
          "a torn final record of the head lost the rotated content");
        co_await put_wal(files, spec, wal(9), successor, drive);
    }
    take(co_await drive.lifecycle(files.remove_file(successor_path)));
    co_await put_wal(files, spec, wal(1), interleaved(), drive);

    // Segments: the recovered boundary is the last footer before the first
    // damage. Planning writes none of it.
    const auto a1 = local_fixture::read("block_a1");
    const auto a3 = segment_scan_contract::block_a3();
    const auto segment_plan = [&](std::string bytes, const char* message)
      -> seastar::future<recovery_segment_plan> {
        co_await write_bytes(files, a, bytes, drive);
        auto planned = co_await plan(
          files, owner, spec, budget, targets, drive);
        require(
          planned.ready()
            && planned.segments()[0].action
                 == recovery_plan_action::publish_recovering
            && (co_await read_bytes(files, a, drive)) == bytes,
          message);
        co_return planned.segments()[0];
    };
    // A single block, damaged: both PREPAREs fill their slots, and the
    // footer after them is derived.
    {
        auto bad = a1;
        bad[24] ^= 1;
        const auto planned = co_await segment_plan(
          local_fixture::read("data_header_a") + bad,
          "a single damaged block was truncated away");
        require(
          planned.boundary == active_boundary() && planned.materialized == 2
            && planned.candidates == 0,
          "a single damaged block was not filled from its PREPARE");
    }
    // A damaged last block after an intact group, no PREPARE naming it: the
    // boundary is before it.
    {
        auto bad = a3;
        bad[24] ^= 1;
        const auto planned = co_await segment_plan(
          active_a() + bad, "a damaged last block was not ended before");
        require(
          planned.boundary == active_boundary() && planned.materialized == 0
            && planned.candidates == 0,
          "a damaged last block moved the boundary");
    }
    // Nonsense from inside any object to the end of the file: nothing after it
    // is read.
    const auto tail = active_a() + a3 + segment_scan_contract::footer_a3();
    for (const std::uint64_t object : {4096U, 4495U, 4894U, 8192U})
        for (const std::uint64_t inside : {0U, 7U, 14U}) {
            auto bytes = tail;
            std::fill(
              bytes.begin() + static_cast<std::ptrdiff_t>(object + inside),
              bytes.end(),
              'x');
            const auto planned = co_await segment_plan(
              bytes, "nonsense to the end changed the segment");
            require(
              planned.boundary == active_boundary()
                && planned.materialized == (object >= 8192 ? 0 : 2)
                && planned.candidates == 0 && planned.suffix == 0
                && planned.uncertified_tail,
              "nonsense in the first group was not filled before it");
        }
    // Interior damage to A2 with later intact objects: A2 is filled from its
    // PREPARE, and the boundary is the last intact footer.
    const auto a2_bytes = local_fixture::read("block_a2").size();
    for (const auto& [fill, length] :
         std::array<std::pair<char, std::size_t>, 3>{
           {{'\0', a2_bytes}, {'\0', 32}, {'x', a2_bytes}}}) {
        auto damaged = tail;
        std::fill_n(damaged.begin() + 4495, length, fill);
        const auto planned = co_await segment_plan(
          damaged, "interior segment damage changed the segment");
        require(
          planned.boundary == pin_a3() && planned.materialized == 1
            && planned.candidates == 0 && planned.suffix == 0
            && !planned.uncertified_tail,
          "an intact footer after filled damage was not the boundary");
    }
    // Garbage after the header.
    {
        const auto planned = co_await segment_plan(
          local_fixture::read("data_header_a") + std::string(8192, 'x'),
          "a garbage segment was changed");
        require(
          planned.boundary == active_boundary() && planned.materialized == 2
            && planned.candidates == 0,
          "a garbage segment was not filled from the WAL");
    }
    // Without A1's PREPARE nothing is filled, and A2 stays a candidate.
    co_await put_wal(
      files,
      spec,
      wal(1),
      local_fixture::read("wal_header")
        + prepare_at(
          local_fixture::read("child_a2"), 4096, segment(), 1, 4495, 2)
        + local_fixture::read("prepare_b1"),
      drive);
    {
        auto bad = a1;
        bad[24] ^= 1;
        const auto planned = co_await segment_plan(
          local_fixture::read("data_header_a") + bad,
          "a slot without its PREPARE was changed");
        require(
          !planned.boundary && planned.materialized == 0
            && planned.candidates == 1,
          "a slot without its PREPARE was filled or its successor lost");
    }
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
}

// The worst a crash may do to one 4-KiB page of a write no barrier covered.
enum class page_damage : std::uint8_t { none, drop, corrupt };

// What a crash leaves of `written` over `before` at `offset` when no barrier
// covered the write: each 4-KiB page kept, dropped or torn sector by sector, up
// to `most`.
inline std::string torn(
  std::string_view before,
  std::string_view written,
  std::size_t offset,
  std::uint64_t seed,
  page_damage most = page_damage::corrupt) {
    seeded_stream random{seed};
    std::string image{before};
    if (image.size() < offset + written.size())
        image.resize(offset + written.size(), '\0');
    std::size_t end = before.size();
    const auto keep = [&](std::size_t from, std::size_t to) {
        std::copy(
          written.begin() + static_cast<std::ptrdiff_t>(from),
          written.begin() + static_cast<std::ptrdiff_t>(to),
          image.begin() + static_cast<std::ptrdiff_t>(offset + from));
        end = std::max(end, offset + to);
    };
    for (std::size_t page = 0; page < written.size(); page += 4096) {
        const auto mode = static_cast<page_damage>(
          random.uniform(static_cast<std::uint64_t>(most) + 1));
        const auto page_end = std::min(page + 4096, written.size());
        for (std::size_t sector = page; sector < page_end; sector += 512) {
            const auto length = std::min<std::size_t>(512, page_end - sector);
            if (
              mode == page_damage::none
              || (mode == page_damage::corrupt && random.uniform(4) == 0)) {
                keep(sector, sector + length);
                continue;
            }
            if (mode != page_damage::corrupt || random.uniform(3) == 0)
                continue;
            const auto side = random.uniform(3);
            const bool garbage = side == 2 || random.uniform(2) == 0;
            std::size_t good_start = 0, good_end = length, bad_start = 0,
                        bad_end = length;
            if (side == 0) {
                good_end = random.uniform(length);
                bad_start = good_end;
            } else if (side == 1) {
                bad_end = random.uniform(length);
                good_start = bad_end;
            } else {
                good_end = 0;
            }
            if (garbage && bad_start != bad_end) {
                keep(sector, sector + length);
                for (auto i = bad_start; i < bad_end; ++i)
                    image[offset + sector + i] = std::bit_cast<char>(
                      static_cast<std::uint8_t>(random.uniform(256)));
            } else if (good_start != good_end) {
                keep(sector + good_start, sector + good_end);
            }
        }
    }
    image.resize(end);
    return image;
}

// A seal resumed over whatever a crash kept of its unflushed writes reaches
// exactly the uninterrupted seal's state.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver>
seastar::future<> torn_seals(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto data = data_path(spec, segment());
    const auto a1 = local_fixture::read("block_a1");
    const auto a2 = local_fixture::read("block_a2");
    const auto footer_a = local_fixture::read("footer_a");
    const auto a3 = segment_scan_contract::block_a3();
    const auto footer_a3 = segment_scan_contract::footer_a3();
    const auto a4 = block_a4();
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);

    // The images span every shape: kept, dropped with a reverted end, torn
    // with old bytes, and torn with garbage; one seed replays one image.
    {
        const std::string before(8192, 'o');
        const std::string written(12288, 'n');
        bool whole = false, reverted = false, mixed = false, garbage = false;
        for (std::uint64_t seed = 1; seed <= 256; ++seed) {
            const auto image = torn(before, written, 4096, seed);
            require(
              image == torn(before, written, 4096, seed)
                && image.size() >= before.size()
                && image.size() <= 4096 + written.size()
                && image.substr(0, 4096) == before.substr(0, 4096),
              "a torn image was not reproducible or touched earlier bytes");
            whole = whole || image == before.substr(0, 4096) + written;
            reverted = reverted || image.size() < 4096 + written.size();
            garbage = garbage
                      || std::any_of(image.begin(), image.end(), [](char c) {
                             return c != 'o' && c != 'n' && c != '\0';
                         });
            for (std::size_t sector = 4096; sector + 512 <= image.size();
                 sector += 512) {
                const auto view = std::string_view{image}.substr(sector, 512);
                mixed
                  = mixed
                    || (view.find('n') != std::string_view::npos && view.find_first_not_of('n') != std::string_view::npos);
            }
        }
        require(
          whole && reverted && mixed && garbage,
          "torn images do not cover every damage shape");
    }

    std::uint64_t sequence = 70, retry = 70;
    struct attempt final {
        recovered_seal_outcome outcome;
        std::string bytes;
    };
    // As the reconstruction case, with the publication at `pin`.
    const auto run = [&](
                       std::string segment_bytes,
                       local_footer_reference pin,
                       std::string wal_bytes,
                       std::uint64_t end,
                       std::size_t planned,
                       std::uint64_t content_end)
      -> seastar::future<runtime::result<attempt>> {
        co_await write_bytes(files, data, segment_bytes, drive);
        co_await put_wal(files, spec, wal(1), wal_bytes, drive);
        co_await put_publication(
          files, spec, local_object_state::active, pin, 1, drive);
        const auto decision = co_await put_decision(
          files,
          spec,
          sequence++,
          local_recovery_action::seal_at,
          end,
          seal_plan(end, pin, planned_a(planned)),
          content_end,
          drive);
        auto outcome = co_await execute_seal<Clock>(
          files, owner, spec, budget, decision, retry++, drive);
        if (!outcome) co_return runtime::failure(outcome.error());
        co_return attempt{*outcome, co_await read_bytes(files, data, drive)};
    };

    // A reconstruction torn before the seal's one flush resumes to the same
    // sealed extent.
    {
        const auto root = sealed_root(
          16384,
          a1 + a2 + footer_a + a3 + footer_a3 + a4 + footer_a4(),
          scope(100, 104, 0, 4, 4096, 16384),
          scope(103, 104, 3, 4, 12288, footer_a4_at()),
          children_a(4));
        const auto before = active_a() + std::string(4096, '\0');
        const auto written = a3 + footer_a3 + a4 + footer_a4() + root;
        const auto full_wal = interleaved() + prepare_a3() + prepare_a4();
        for (std::uint64_t seed = 1; seed <= 16; ++seed) {
            auto done = take(
              co_await run(
                torn(before, written, 8192, seed),
                active_boundary(),
                full_wal,
                16384,
                4,
                24576));
            require(
              done.outcome.unresolved == recovered_seal_gap::none
                && done.outcome.seal.boundary
                && done.outcome.seal.boundary->position().value() == 16384
                && done.bytes == active_a() + written,
              "a torn reconstruction did not resume to the sealed extent");
        }
    }
    // A seal below the pinned footer, torn after its root: the same end.
    {
        const auto lower_root = sealed_root(
          8192,
          a1 + a2 + footer_a,
          scope(100, 102, 0, 2, 4096, 8192),
          scope(101, 102, 1, 2, 4495, 4894),
          children_a(2));
        const auto before = active_a() + a3 + footer_a3 + a4;
        for (std::uint64_t seed = 1; seed <= 8; ++seed) {
            auto image = torn(before, lower_root, 8192, seed);
            if (seed % 2 == 0)
                image.resize(std::min(image.size(), 8192 + lower_root.size()));
            auto done = take(
              co_await run(image, pin_a3(), interleaved(), 8192, 2, 16384));
            require(
              done.outcome.seal.boundary
                && done.outcome.seal.boundary->position().value() == 8192
                && done.bytes == active_a() + lower_root,
              "a torn seal below the pin did not end at its decision");
        }
    }
}

// A restart over appends a crash tore never certifies less than the last
// flushed footer and never loses a PREPARE. The store it writes back is byte
// for byte the one the writer leaves with no crash; a plan made without writes
// changes nothing.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver>
seastar::future<> materialization(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto paths = take(local_paths::make(spec.root));
    const auto data = data_path(spec, segment());
    const auto wal_path = take(paths.wal(0, wal(1)));
    const local_segment_name name{segment().segment(), segment().generation()};
    const auto published = take(
      paths.segment_file(0, name, local_segment_file::published));
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    const auto header_a = local_fixture::read("data_header_a");
    const std::array catalog{
      recovery_catalog_entry{descriptor(), segment_head(), origin()}};
    const auto found_now = [&]() -> seastar::future<recovery_inventory> {
        co_return take(
          co_await inventory(
            files,
            owner,
            spec,
            budget,
            catalog,
            std::span<const recovery_decision_record>{},
            drive));
    };

    // A1 and A2 never reached the segment: the restart writes them, flushes,
    // then publishes.
    co_await write_bytes(files, data, header_a, drive);
    co_await put_publication(
      files, spec, local_object_state::active, std::nullopt, 1, drive);
    {
        auto found = co_await found_now();
        recovery_tails tails;
        auto planned = co_await plan(
          files,
          owner,
          spec,
          budget,
          found.targets,
          drive,
          head_control(),
          &tails);
        require(
          planned.ready()
            && planned.segments()[0].action
                 == recovery_plan_action::publish_recovering
            && planned.segments()[0].boundary == active_boundary()
            && planned.segments()[0].materialized == 2
            && planned.segments()[0].rewritten == 0
            && (co_await read_bytes(files, data, drive)) == header_a,
          "the restart did not plan the WAL's suffix, or planning wrote it");
        auto outcome = take(
          co_await publish<Clock>(
            files,
            owner,
            spec,
            budget,
            planned,
            found,
            tails,
            std::span<const recovery_visibility>{},
            80,
            drive));
        require(
          outcome.complete && outcome.segments.size() == 1
            && outcome.segments[0].published,
          "the materialized segment was not published");
    }
    require(
      (co_await read_bytes(files, data, drive)) == active_a()
        && (co_await read_bytes(files, wal_path, drive)) == interleaved(),
      "the written suffix is not what the writer would have written, or the "
      "WAL changed");
    {
        auto again = co_await found_now();
        recovery_tails tails;
        auto planned = co_await plan(
          files,
          owner,
          spec,
          budget,
          again.targets,
          drive,
          head_control(),
          &tails);
        require(
          again.targets[0].pin == active_boundary() && planned.ready()
            && planned.segments()[0].action == recovery_plan_action::retain
            && planned.segments()[0].materialized == 0
            && planned.segments()[0].rewritten == 0 && tails.segments.empty(),
          "the next restart did not find the written suffix published");
    }

    // A crash during that write keeps any part of it: every image converges on
    // the same boundary and bytes.
    for (std::uint64_t seed = 1; seed <= 16; ++seed) {
        const auto image = torn(header_a, active_a().substr(4096), 4096, seed);
        co_await write_bytes(files, data, image, drive);
        const std::array targets{target_a(), target_b()};
        recovery_tails tails;
        auto planned = co_await plan(
          files,
          owner,
          spec,
          budget,
          targets,
          drive,
          head_control(),
          &tails,
          recovery_writes::rewrite);
        const auto* tail = tails.find(0);
        const auto rewritten = planned.segments()[0].rewritten;
        require(
          planned.ready() && planned.segments()[0].boundary == active_boundary()
            && tails.failures.empty()
            && (image == active_a()
                  ? !tail && rewritten == 2
                  : tail && tail->boundary
                      && tail->boundary->footer == active_boundary()
                      && tail->blocks + tail->rewritten == 2
                      && rewritten == tail->rewritten)
            && (co_await read_bytes(files, data, drive)) == image,
          "a torn suffix did not plan the same boundary, or to write every "
          "slot the WAL holds");
        if (!tail) continue;
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        take(
          co_await drive.lifecycle(
            write_tail(files, owner, spec, tails, *tail, budget, work)));
        require(
          (co_await read_bytes(files, data, drive)) == active_a(),
          "a torn suffix was not written back to the writer's bytes");
        // Written again over its own bytes, it changes nothing.
        take(
          co_await drive.lifecycle(
            write_tail(files, owner, spec, tails, *tail, budget, work)));
        require(
          (co_await read_bytes(files, data, drive)) == active_a(),
          "a second write of the suffix changed it");
    }

    // An intact block that differs from its PREPARE stops the scope: nothing
    // is written or published.
    {
        const auto differing = header_a + local_fixture::read("block_a1")
                               + block_a(101, 1, 4495, true, 2)
                               + std::string(4096, '\0');
        co_await write_bytes(files, data, differing, drive);
        const std::array targets{target_a(), target_b()};
        const auto before = co_await read_bytes(files, published, drive);
        auto planned = co_await plan(
          files, owner, spec, budget, targets, drive);
        require(
          !planned.ready()
            && planned.segments()[0].action == recovery_plan_action::stop
            && planned.segments()[0].reason == recovery_plan_reason::conflict
            && planned.segments()[0].at == runtime::file_position{4495}
            && (co_await read_bytes(files, data, drive)) == differing
            && (co_await read_bytes(files, published, drive)) == before,
          "an intact differing block was written over or published, or not "
          "named");
        // So does a PREPARE naming the slot a verified footer occupies.
        const auto taken = active_a();
        co_await write_bytes(files, data, taken, drive);
        co_await put_wal(
          files,
          spec,
          wal(1),
          local_fixture::read("wal_header") + local_fixture::read("prepare_a1")
            + prepare_at(
              local_fixture::read("child_a2"), 8192, segment(), 1, 4894, 2),
          drive);
        planned = co_await plan(files, owner, spec, budget, targets, drive);
        require(
          !planned.ready()
            && planned.segments()[0].reason == recovery_plan_reason::conflict
            && planned.segments()[0].at == runtime::file_position{4894}
            && (co_await read_bytes(files, data, drive)) == taken,
          "a PREPARE naming a footer's slot did not stop the plan there");
        // With one out of the WAL's order before it, the stop names the lower.
        co_await put_wal(
          files,
          spec,
          wal(1),
          local_fixture::read("wal_header")
            + prepare_at(
              local_fixture::read("child_a2"), 4096, segment(), 1, 4495, 2)
            + prepare_at(
              local_fixture::read("child_a1"), 8192, segment(), 0, 4096)
            + prepare_at(
              local_fixture::read("child_a2"), 12288, segment(), 1, 4894, 2),
          drive);
        planned = co_await plan(files, owner, spec, budget, targets, drive);
        require(
          !planned.ready()
            && planned.segments()[0].reason == recovery_plan_reason::conflict
            && planned.segments()[0].at == runtime::file_position{4096},
          "a plan stopped for two slots did not name the lower one");
    }
}

// A write of what the merge writes again is refused for admission: that
// segment's publication is never tried and the restart is incomplete, while the
// other segment is published.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Ready>
seastar::future<> merge_write_refused(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Ready ready) {
    co_await seed_targets(files, owner, spec, budget, drive);
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    const auto paths = take(local_paths::make(spec.root));
    const auto data = data_path(spec, segment());
    co_await write_bytes(files, data, active_a(), drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    co_await put_publication(
      files, spec, local_object_state::active, std::nullopt, 1, drive);
    co_await put_publication(
      files,
      spec,
      local_object_state::active,
      std::nullopt,
      1,
      drive,
      segment_b());
    const auto published = take(paths.segment_file(
      0,
      {segment().segment(), segment().generation()},
      local_segment_file::published));
    const auto before = co_await read_bytes(files, published, drive);
    // Segment B is listed before segment A, whose publication would then
    // run beside the other.
    const std::array catalog{
      recovery_catalog_entry{descriptor_b(), segment_head_b(), origin_b()},
      recovery_catalog_entry{descriptor(), segment_head(), origin()}};
    auto found = take(
      co_await inventory(
        files,
        owner,
        spec,
        budget,
        catalog,
        std::span<const recovery_decision_record>{},
        drive));
    const bool armed = ready(data);
    recovery_tails tails;
    auto planned = co_await plan(
      files,
      owner,
      spec,
      budget,
      found.targets,
      drive,
      head_control(),
      &tails,
      recovery_writes::rewrite);
    // A run whose write was refused is not counted as written again.
    const auto segments = planned.segments();
    require(
      planned.ready() && segments.size() == 2
        && segments[0].action == recovery_plan_action::publish_recovering
        && segments[1].action == recovery_plan_action::publish_recovering
        && segments[0].rewritten != 0 && (segments[1].rewritten == 0) == armed,
      "the restart did not plan to write both segments' runs again, or "
      "counted a refused one as written");
    const auto* refused = tails.failure(1);
    require(
      armed == (refused != nullptr)
        && (!refused || detail::recovery_admission_refused(*refused)),
      "the merge's refused write was not kept as its segment's failure");
    const auto outcome = take(
      co_await publish<Clock>(
        files,
        owner,
        spec,
        budget,
        planned,
        found,
        tails,
        std::span<const recovery_visibility>{},
        80,
        drive));
    require(
      outcome.segments.size() == 2 && outcome.segments[0].published,
      "the segment before was not published");
    if (!armed) {
        require(
          outcome.complete && outcome.segments[1].published,
          "an unrefused merge left a segment unpublished");
        co_return;
    }
    // Only the first segment's publication runs, alone: none is refused
    // beside another, so none is tried again.
    const auto& failed = outcome.segments[1];
    require(
      outcome.retried == 0,
      "a segment whose merge write was refused was tried beside another, "
      "and again");
    require(
      !outcome.complete && !failed.published && failed.failure
        && failed.failure->code() == refused->code()
        && runtime::file_detail(*failed.failure)
             == runtime::file_detail(*refused)
        && (co_await read_bytes(files, published, drive)) == before,
      "a segment whose merge write was refused was published, or its "
      "failure is not the merge's");
}

// A write or flush of what restart writes back fails: the shard stays out of
// ready and nothing changes; the next restart writes the same suffix and
// publishes it.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Ready>
seastar::future<> materialization_failure(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Ready ready) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto paths = take(local_paths::make(spec.root));
    const auto data = data_path(spec, segment());
    const auto wal_path = take(paths.wal(0, wal(1)));
    const local_segment_name name{segment().segment(), segment().generation()};
    const auto published = take(
      paths.segment_file(0, name, local_segment_file::published));
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    // A1 and A2 never reached the segment: restart writes them back.
    co_await write_bytes(
      files, data, local_fixture::read("data_header_a"), drive);
    const auto initial = co_await put_publication(
      files, spec, local_object_state::active, std::nullopt, 1, drive);
    const std::array catalog{
      recovery_catalog_entry{descriptor(), segment_head(), origin()}};
    for (std::uint64_t attempt = 0;; ++attempt) {
        require(attempt != 2, "a restart with nothing failing did not publish");
        auto found = take(
          co_await inventory(
            files,
            owner,
            spec,
            budget,
            catalog,
            std::span<const recovery_decision_record>{},
            drive));
        recovery_tails tails;
        auto planned = co_await plan(
          files,
          owner,
          spec,
          budget,
          found.targets,
          drive,
          head_control(),
          &tails,
          recovery_writes::rewrite);
        // Lost, both are filled after the recovered boundary; found under
        // the footer an earlier attempt wrote, the merge writes them again.
        const auto* tail = tails.find(0);
        require(
          planned.ready()
            && planned.segments()[0].action
                 == recovery_plan_action::publish_recovering
            && planned.segments()[0].boundary == active_boundary()
            && (attempt != 0 || planned.segments()[0].materialized == 2)
            && tails.failures.empty()
            && (tail ? tail->blocks + tail->rewritten == 2
                     : planned.segments()[0].rewritten == 2),
          "the restart did not plan the WAL's suffix, found or not");
        const bool armed = attempt == 0 && ready(data);
        auto outcome = take(
          co_await publish<Clock>(
            files,
            owner,
            spec,
            budget,
            planned,
            found,
            tails,
            std::span<const recovery_visibility>{},
            80 + attempt,
            drive));
        const auto wal_now = co_await read_bytes(files, wal_path, drive);
        if (armed) {
            require(
              !outcome.complete && outcome.segments.size() == 1
                && !outcome.segments[0].published && outcome.segments[0].failure
                && (co_await read_bytes(files, published, drive)) == initial
                && wal_now == interleaved(),
              "a failed write-back left the shard ready, or changed the WAL "
              "or the publication");
            continue;
        }
        require(
          outcome.complete && outcome.segments.size() == 1
            && outcome.segments[0].published
            && (co_await read_bytes(files, data, drive)) == active_a()
            && wal_now == interleaved(),
          "the written suffix was not published as the writer wrote it, or "
          "the WAL changed");
        break;
    }
}

template<typename Backend, typename Owner, typename Driver>
seastar::future<> torn_tails(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto data = data_path(spec, segment());
    const auto wal_path = take(
      take(local_paths::make(spec.root)).wal(0, wal(1)));
    const auto a3 = segment_scan_contract::block_a3();
    const auto footer_a3 = segment_scan_contract::footer_a3();
    const auto a4 = block_a4();
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    const std::array targets{target_a(), target_b()};
    const auto label = [](
                         const std::vector<std::string>& out,
                         std::string_view slot) -> std::string {
        std::string found;
        std::size_t matches = 0;
        for (const auto& line : out)
            if (line.starts_with(slot)) {
                ++matches;
                const auto at = line.find('@');
                found = line.substr(at, line.find(' ', at) - at);
            }
        return matches == 1 ? found : std::string{};
    };
    const auto footer_a3_ref = pin_a3();
    const auto footer_a4_ref = segment_scan_contract::footer_reference(
      footer_a4(), footer_a4_at());
    // Two group writes torn after the last flushed footer: what survives is
    // taken, the rest filled from the PREPAREs.
    co_await put_wal(
      files, spec, wal(1), interleaved() + prepare_a3() + prepare_a4(), drive);
    bool fourth_read = false;
    for (std::uint64_t seed = 1; seed <= 16; ++seed) {
        const auto image = torn(
          active_a(), a3 + footer_a3 + a4 + footer_a4(), 8192, seed);
        co_await write_bytes(files, data, image, drive);
        std::vector<std::string> out;
        take(co_await merge(files, owner, spec, budget, targets, out, drive));
        auto planned = co_await plan(
          files, owner, spec, budget, targets, drive);
        const auto& a_plan = planned.segments()[0];
        const auto third = label(out, "slot A 8192 ");
        const auto fourth = label(out, "slot A 12288 ");
        const auto taken = [](const std::string& found) {
            return found == "@satisfied" || found == "@adopt"
                   || found == "@materialize";
        };
        require(
          planned.ready()
            && a_plan.action == recovery_plan_action::publish_recovering
            && a_plan.boundary == footer_a4_ref && a_plan.candidates == 0
            && taken(third) && taken(fourth)
            && (co_await read_bytes(files, data, drive)) == image,
          "torn appends lowered the boundary or lost a PREPARE");
        fourth_read = fourth_read || fourth != "@materialize";
    }
    require(fourth_read, "A4 was never taken where it survived");
    // A WAL tail torn after its certified prefix: the head ends no earlier.
    // A4's write tore after A4.
    co_await write_bytes(
      files,
      data,
      active_a() + a3 + footer_a3 + a4
        + std::string(16384 - 12288 - a4.size(), '\0'),
      drive);
    for (std::uint64_t seed = 1; seed <= 16; ++seed) {
        const auto image = torn(
          interleaved(), prepare_a3() + prepare_a4(), 16384, seed);
        co_await put_wal(files, spec, wal(1), image, drive);
        std::vector<std::string> out;
        take(co_await merge(files, owner, spec, budget, targets, out, drive));
        auto planned = co_await plan(
          files, owner, spec, budget, targets, drive);
        const auto end = planned.wal().predecessor;
        const auto third = label(out, "slot A 8192 ");
        const auto fourth = label(out, "slot A 12288 ");
        // A4 with its PREPARE is taken under the footer derived after it;
        // without it A4 is a suffix no footer is derived over.
        const bool sourced = end && end->position().value() >= 24576;
        require(
          planned.ready() && end && end->position().value() >= 16384
            && planned.segments()[0].boundary
                 == (sourced ? footer_a4_ref : footer_a3_ref)
            && third
                 == (end->position().value() >= 20480 ? "@satisfied" : "@footer_only")
            && fourth == (sourced ? "@adopt" : "@suffix_unsourced")
            && (co_await read_bytes(files, wal_path, drive)) == image,
          "a torn WAL tail ended the head before its certified prefix");
    }
}

// Records every item, and cancels its merge's work once `after` items were
// delivered.
struct observed_merge final {
    std::vector<std::string>* out;
    workload_budget* budget;
    std::uint64_t* handles;
    seastar::abort_source* abort{nullptr};
    std::size_t after{0};
    seastar::promise<>* first{nullptr};
    seastar::future<>* acted{nullptr};
    seastar::future<runtime::result<bool>>
    operator()(const recovery_item& item) const {
        out->push_back(describe(item));
        *handles = std::max(*handles, budget->snapshot().handles);
        if (abort && out->size() == after) abort->request_abort();
        if (first && out->size() == 1) {
            first->set_value();
            return std::move(*acted).then(
              [] { return runtime::result<bool>{true}; });
        }
        return seastar::make_ready_future<runtime::result<bool>>(true);
    }
};

// A walk another suspends writes what it assembled through its last whole unit
// only, never the unit the object after it may share.
template<typename Backend, typename Owner, typename Driver, typename Watch>
seastar::future<> suspension_pieces(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Watch watch) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto a = data_path(spec, segment());
    co_await write_bytes(files, a, active_a(), drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    co_await put_wal(
      files,
      spec,
      wal(1),
      local_fixture::read("wal_header") + local_fixture::read("prepare_a1")
        + local_fixture::read("prepare_b1")
        + prepare_at(data_child(102), 12288, segment(), 2, 8192, 2),
      drive);
    const std::array specs{spec};
    const std::array targets{target_b(), target_a()};
    auto limits = merge_limits(1);
    limits.pending = 1;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    std::vector<std::string> out;
    std::size_t seen = 0;
    recovery_tails tails;
    const auto reached = watch(a);
    const auto merged = take(
      co_await drive.lifecycle(reconcile_local_recovery(
        files,
        owner,
        std::span<const local_device_spec>{specs},
        spec,
        0,
        head_control(),
        std::nullopt,
        targets,
        budget,
        limits,
        work,
        record{&out, nullptr, std::numeric_limits<std::size_t>::max(), &seen},
        recovery_writes::rewrite,
        std::nullopt,
        &tails)));
    const auto a2 = segment_scan_contract::a2_at();
    const auto touched = reached(a2, segment_scan_contract::footer_a_at());
    require(
      merged.reloads == 1 && (!touched || !*touched)
        && std::ranges::find(out, "slot A 4096 @satisfied w4096") != out.end()
        && std::ranges::find(out, "slot A 4495 @footer_only") != out.end(),
      "a suspended walk wrote a unit a block no PREPARE names shares");
    require(
      (co_await read_bytes(files, a, drive)) == active_a(),
      "a suspended walk changed its segment");
}

// How many slots of each case each segment's items cover.
inline std::map<std::string, std::uint64_t>
classified_slots(const std::vector<std::string>& lines) {
    std::map<std::string, std::uint64_t> counts;
    const auto classified = [](recovery_classification value) {
        return std::to_string(static_cast<unsigned>(value));
    };
    for (const auto& line : lines) {
        std::istringstream in{line};
        std::string kind, segment, at;
        in >> kind >> segment >> at;
        if (kind == "slot") {
            std::string label;
            in >> label;
            for (const auto& known : recovery_cases())
                if (known.label == label)
                    ++counts[segment + " " + classified(known.classification)];
            continue;
        }
        if (kind != "run") {
            ++counts[line];
            continue;
        }
        const std::array named{
          std::pair{"sat=", recovery_classification::satisfied},
          std::pair{"mat=", recovery_classification::materialize},
          std::pair{"cand=", recovery_classification::candidate},
          std::pair{"conf=", recovery_classification::conflict},
          std::pair{"fo=", recovery_classification::footer_only},
          std::pair{"suf=", recovery_classification::suffix}};
        for (std::string field; in >> field;)
            for (const auto& [prefix, value] : named)
                if (field.starts_with(prefix))
                    counts[segment + " " + classified(value)] += std::stoul(
                      field.substr(std::string_view{prefix}.size()));
    }
    std::erase_if(counts, [](const auto& entry) { return entry.second == 0; });
    return counts;
}

// Scans stay bounded and give way to other work: cancellation ends a merge as
// aborted with nothing written and every charge returned, and any shortage
// gives the unconstrained enumeration or a clean resource error.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> bounded_scanning(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto a = data_path(spec, segment());
    const auto wal_path = take(
      take(local_paths::make(spec.root)).wal(0, wal(1)));
    co_await write_bytes(files, a, active_a(), drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    const std::array specs{spec};
    const std::array targets{target_a(), target_b()};
    // Borrowed by every merge until it completes.
    const auto control = head_control();
    const auto baseline = budget.snapshot();
    const auto unchanged = [&](const char* message) -> seastar::future<> {
        const auto now = budget.snapshot();
        require(
          now.tasks == baseline.tasks && now.bytes == baseline.bytes
            && now.handles == baseline.handles
            && (co_await read_bytes(files, wal_path, drive)) == interleaved()
            && (co_await read_bytes(files, a, drive)) == active_a(),
          message);
    };
    const auto run = [&](
                       codec::cooperative_work& work,
                       recovery_merge_limits limits,
                       observed_merge visit) {
        return drive.lifecycle(reconcile_local_recovery(
          files,
          owner,
          std::span<const local_device_spec>{specs},
          spec,
          0,
          control,
          std::nullopt,
          targets,
          budget,
          limits,
          work,
          visit,
          recovery_writes::none));
    };
    const auto prefix = [](
                          const std::vector<std::string>& part,
                          const std::vector<std::string>& whole) {
        return part.size() <= whole.size()
               && std::equal(part.begin(), part.end(), whole.begin());
    };

    std::vector<std::string> expected;
    std::uint64_t handles = 0;
    {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        take(
          co_await run(
            work,
            merge_limits(),
            observed_merge{&expected, &budget, &handles}));
    }
    co_await unchanged("an unconstrained merge kept a charge");

    // Cancelled after each delivered item.
    for (std::size_t after = 1; after <= expected.size(); ++after) {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        std::vector<std::string> out;
        auto merged = co_await run(
          work,
          merge_limits(),
          observed_merge{&out, &budget, &handles, &abort, after});
        require(
          prefix(out, expected)
            && (merged ? out == expected
                       : merged.error().code() == errc::aborted
                           && out.size() < expected.size())
            && (after != 1 || !merged),
          "a cancelled merge went on, failed otherwise or delivered other "
          "items");
        co_await unchanged("a cancelled merge kept a charge or wrote");
    }
    // Cancelled from another task while the merge is suspended in its
    // visitor; the visitor resumes only once that task has cancelled.
    {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        std::vector<std::string> out;
        seastar::promise<> first;
        auto cancelled = first.get_future().then(
          [&abort] { abort.request_abort(); });
        auto merged = co_await run(
          work,
          merge_limits(),
          observed_merge{
            &out, &budget, &handles, nullptr, 0, &first, &cancelled});
        require(
          !merged && merged.error().code() == errc::aborted
            && prefix(out, expected) && out.size() < expected.size(),
          "a merge did not give way to a task cancelling it");
        co_await unchanged("a merge cancelled from elsewhere kept a charge");
    }

    // Shortages: the same enumeration, or a clean resource error.
    const auto limits = budget.limits();
    const auto squeezed =
      [&](std::uint32_t tasks, byte_count bytes, std::uint32_t free_handles)
      -> seastar::future<bool> {
        std::vector<workload_reservation> held;
        held.reserve(limits.tasks);
        for (std::uint32_t i = 0; i + tasks < limits.tasks; ++i)
            held.push_back(take(budget.try_reserve(byte_count{1})));
        if (bytes < limits.bytes) {
            auto room = budget.try_reserve(
              byte_count{limits.bytes.value() - bytes.value()});
            if (room) held.push_back(std::move(*room));
        }
        if (free_handles < limits.handles) {
            if (held.empty())
                held.push_back(take(budget.try_reserve(byte_count{1})));
            take(
              held.back().try_acquire_handles(limits.handles - free_handles));
        }
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        std::vector<std::string> out;
        std::uint64_t peak = 0;
        auto merged = co_await run(
          work, merge_limits(), observed_merge{&out, &budget, &peak});
        held.clear();
        require(
          merged ? out == expected
                 : merged.error().code() == errc::resource_exhausted
                     || merged.error().code() == errc::queue_full,
          "a merge under a shortage failed otherwise or delivered a part");
        co_await unchanged("a merge under a shortage kept a charge");
        co_return merged.has_value();
    };
    bool refused = false, completed = false;
    for (std::uint32_t tasks = 1; tasks <= limits.tasks; tasks += 3) {
        const bool done = co_await squeezed(
          tasks, limits.bytes, limits.handles);
        refused = refused || !done;
        completed = completed || done;
    }
    require(refused && completed, "the task shortages did not span the merge");
    refused = completed = false;
    for (const auto bytes : {64_KiB, 512_KiB, 2_MiB, 8_MiB}) {
        const bool done = co_await squeezed(
          limits.tasks - 2, byte_count{bytes}, limits.handles);
        refused = refused || !done;
        completed = completed || done;
    }
    require(refused && completed, "the byte shortages did not span the merge");
    refused = completed = false;
    for (std::uint32_t free_handles = 0; free_handles <= 8; free_handles += 2) {
        const bool done = co_await squeezed(
          limits.tasks - 1, limits.bytes, free_handles);
        refused = refused || !done;
        completed = completed || done;
    }
    require(
      refused && completed, "the handle shortages did not span the merge");

    // One walk open at a time: the same enumeration, each segment read in one
    // run, and never more handles than open walks plus the WAL file.
    for (const std::uint32_t cursors : {1U, 2U}) {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        std::vector<std::string> out;
        std::uint64_t peak = 0;
        auto merged = take(
          co_await run(
            work, merge_limits(cursors), observed_merge{&out, &budget, &peak}));
        require(
          out == expected && peak <= cursors + 1U && merged.reloads == 0,
          "bounded walks changed the enumeration or held more handles");
    }
    co_await unchanged("bounded walks kept a charge");
    // Obligation rows stop at their bound. A queue of one runs each walk at
    // once: the same items, in another order.
    for (const bool rows : {false, true}) {
        auto bounded = merge_limits();
        if (rows)
            bounded.obligations = 1;
        else
            bounded.pending = 1;
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        std::vector<std::string> out;
        std::uint64_t peak = 0;
        auto merged = co_await run(
          work, bounded, observed_merge{&out, &budget, &peak});
        if (rows)
            require(
              !merged && store_contract::refused_at(merged.error(), 1),
              "a merge grew past its obligation bound");
        else {
            auto sorted = out;
            auto whole = expected;
            std::ranges::sort(sorted);
            std::ranges::sort(whole);
            require(
              merged && sorted == whole,
              "a queue of one changed what the merge classifies");
        }
        co_await unchanged("a bounded merge kept a charge");
    }
    // A record pool of every size up to one that never fills: each covers as
    // many slots of each case as the unconstrained merge reports.
    bool counted = false;
    for (std::uint32_t records = 1; records <= 8; ++records) {
        auto pooled = merge_limits();
        pooled.records = records;
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        std::vector<std::string> out;
        std::uint64_t peak = 0;
        take(co_await run(work, pooled, observed_merge{&out, &budget, &peak}));
        const bool runs = std::ranges::any_of(
          out, [](const auto& line) { return line.starts_with("run "); });
        counted = counted || runs;
        require(
          (records < 3 || out == expected)
            && classified_slots(out) == classified_slots(expected),
          "a record pool changed what the merge classifies, or one that "
          "never fills its enumeration");
        co_await unchanged("a merge on a small record pool kept a charge");
    }
    require(counted, "no record pool counted a run");
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION) && !defined(SEASTAR_DEBUG)
    // Planning failing at its at-th allocation: it throws, nothing stays
    // charged.
    {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        std::vector<recovery_item> items;
        auto merged = take(
          co_await drive.lifecycle(reconcile_local_recovery(
            files,
            owner,
            std::span<const local_device_spec>{specs},
            spec,
            0,
            control,
            std::nullopt,
            targets,
            budget,
            merge_limits(),
            work,
            kept_items{&items},
            recovery_writes::none)));
        auto& injector = seastar::memory::local_failure_injector();
        bool reached = false;
        for (std::size_t at = 0; at != 1024; ++at) {
            bool injected = false, ready = false;
            try {
                injector.fail_after(at);
                auto planner = take(recovery_planner::make(targets, budget));
                for (const auto& item : items)
                    take(planner.observe(item));
                take(planner.finish(merged));
                ready = planner.ready();
            } catch (const std::bad_alloc&) {
            }
            injected = injector.failed();
            injector.cancel();
            co_await unchanged(
              "planning that failed to allocate kept a charge");
            if (!injected) {
                require(ready, "planning did not recover after the cuts");
                reached = true;
                break;
            }
        }
        require(reached, "planning allocations were never all passed");
    }
#endif
}

// A run a full record pool counts, then a stop: each run item names the slots
// it counts, and no slot item lies inside that range.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> folded_stop(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto third_at = segment_scan_contract::footer_a_at();
    co_await write_bytes(
      files,
      data_path(spec, segment()),
      local_fixture::read("data_header_a") + local_fixture::read("block_a1")
        + local_fixture::read("block_a2")
        + segment_scan_contract::block_a(102, 2, third_at, false, 2)
        + std::string(
          8192 - third_at
            - segment_scan_contract::block_a(102, 2, third_at, false, 2).size(),
          '\0'),
      drive);
    co_await put_wal(
      files,
      spec,
      wal(1),
      local_fixture::read("wal_header")
        + prepare_at(
          local_fixture::read("child_a2"),
          4096,
          segment(),
          1,
          segment_scan_contract::a2_at(),
          2),
      drive);
    const std::array specs{spec};
    const std::array targets{target_a()};
    const auto enumerated =
      [&](std::uint32_t records) -> seastar::future<std::vector<std::string>> {
        auto limits = merge_limits();
        limits.records = records;
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        std::vector<std::string> out;
        std::size_t seen = 0;
        take(
          co_await drive.lifecycle(reconcile_local_recovery(
            files,
            owner,
            std::span<const local_device_spec>{specs},
            spec,
            0,
            head_control(),
            std::nullopt,
            targets,
            budget,
            limits,
            work,
            record{
              &out, nullptr, std::numeric_limits<std::size_t>::max(), &seen},
            recovery_writes::none)));
        co_return out;
    };
    const auto whole = co_await enumerated(256);
    bool counted = false;
    for (std::uint32_t records = 1; records <= 4; ++records) {
        const auto out = co_await enumerated(records);
        for (const auto& line : out) {
            std::istringstream run{line};
            std::string kind, segment, range;
            run >> kind >> segment >> range;
            if (kind != "run") continue;
            counted = true;
            const auto dash = range.find('-');
            const auto begin = std::stoull(range.substr(0, dash));
            const auto end = std::stoull(range.substr(dash + 1));
            for (const auto& other : out) {
                std::istringstream slot{other};
                std::string named, of, at;
                slot >> named >> of >> at;
                require(
                  named != "slot" || of != segment || std::stoull(at) < begin
                    || std::stoull(at) > end,
                  "a run item named a range that holds a slot delivered "
                  "apart");
            }
        }
        require(
          classified_slots(out) == classified_slots(whole),
          "a record pool that counted a run before a stop changed what the "
          "merge classifies");
    }
    require(counted, "no record pool counted a run");
}

// A tail walk suspended between serves of its pass resumes where it stood,
// reading nothing again.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> tail_pass_serves(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    co_await seed_targets(files, owner, spec, budget, drive);
    const auto a = data_path(spec, segment());
    auto damaged = active_a();
    std::fill(
      damaged.begin() + 4096,
      damaged.begin()
        + static_cast<std::ptrdiff_t>(segment_scan_contract::a2_at()),
      '\0');
    co_await write_bytes(files, a, damaged, drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    const std::array specs{spec};
    const std::array targets{target_a(), target_b()};
    const auto passed = [&](byte_count window)
      -> seastar::future<std::pair<std::vector<std::string>, std::uint32_t>> {
        auto limits = merge_limits();
        limits.tail_window = window;
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        std::vector<std::string> out;
        std::size_t seen = 0;
        const auto merged = take(
          co_await drive.lifecycle(reconcile_local_recovery(
            files,
            owner,
            std::span<const local_device_spec>{specs},
            spec,
            0,
            head_control(),
            std::nullopt,
            targets,
            budget,
            limits,
            work,
            record{
              &out, nullptr, std::numeric_limits<std::size_t>::max(), &seen},
            recovery_writes::none)));
        co_return std::pair{std::move(out), merged.tail_resumptions};
    };
    const std::vector<std::string> expected{
      "region wal1 4096-16384 @content",
      "slot B 4096 @satisfied w8192",
      "region B 4096-8192 @content",
      "segment B boundary=4535 end clean sat=1 fo=0 mat=0 cand=0 suf=0 "
      "conf=0 unres=0",
      "region A 4096-4495 @materialized",
      "slot A 4096 @materialize w4096",
      "slot A 4495 @satisfied w12288",
      "segment A boundary=4894 end clean sat=1 fo=0 mat=1 cand=0 suf=0 "
      "conf=0 unres=0",
      "obligation B sat=1 pinned=0",
      "obligation A sat=2 pinned=0"};
    const auto [whole, once] = co_await passed(byte_count{1_MiB});
    const auto [served, resumed] = co_await passed(
      minimum_recovery_tail_window);
    require(
      whole == expected && once == 0 && served == expected && resumed == 1,
      "a tail walk resumed by a later serve of its pass changed the merge, or "
      "was not suspended");
    require(
      (co_await read_bytes(files, a, drive)) == damaged,
      "a proving tail pass changed its segment");
}

inline recovery_target sealed_target(std::uint32_t index) {
    std::array<std::uint8_t, 16> bytes{};
    bytes.fill(0x40);
    bytes[14] = static_cast<std::uint8_t>(index >> 8U);
    bytes[15] = static_cast<std::uint8_t>(index);
    const auto context = take(
      segment_context::make(
        id<model::cluster_id>(0x11),
        id<model::topic_id>(0x10),
        id<model::range_id>(0x22),
        take(model::segment_id::make(bytes)),
        take(model::segment_generation::make(1))));
    auto described = descriptor();
    described.segment = context;
    return {
      described,
      take(segment_header::make(context, alignment(4096))),
      origin(),
      local_object_state::sealed,
      take(local_publication_generation::make(1)),
      sealed_boundary()};
}
// A merge over `sealed` sealed segments the WAL never names keeps cursors only
// for its open walks, not one per target.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> sealed_catalog(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  std::uint32_t sealed = 1022,
  byte_count room = byte_count{4_MiB + 912_KiB}) {
    co_await seed_targets(files, owner, spec, budget, drive);
    co_await write_bytes(files, data_path(spec, segment()), active_a(), drive);
    co_await write_bytes(
      files, data_path(spec, segment_b()), segment_b_bytes(), drive);
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    std::vector<recovery_target> targets{target_a(), target_b()};
    std::vector<std::string> alone;
    take(co_await merge(files, owner, spec, budget, targets, alone, drive));
    targets.reserve(targets.size() + sealed);
    for (std::uint32_t i = 0; i < sealed; ++i)
        targets.push_back(sealed_target(i));
    const auto limit = budget.limits().bytes;
    std::optional<workload_reservation> held;
    if (room < limit)
        held = take(
          budget.try_reserve(byte_count{limit.value() - room.value()}));
    std::vector<std::string> out;
    const auto merged = co_await merge(
      files, owner, spec, budget, targets, out, drive);
    held.reset();
    if (!merged)
        throw std::runtime_error(
          "a merge over " + std::to_string(sealed)
          + " sealed targets beside two it walks was refused with "
          + std::to_string(room.value())
          + " bytes free: " + merged.error().render());
    const std::string cold{
      "segment ? boundary=- cold clean sat=0 fo=0 mat=0 cand=0 suf=0 conf=0 "
      "unres=0"};
    std::vector<std::string> walked;
    std::uint32_t reported = 0;
    for (const auto& line : out)
        if (line == cold)
            ++reported;
        else
            walked.push_back(line);
    require(
      walked == alone && reported == sealed,
      "a merge over sealed targets beside two it walks delivered other items "
      "for those two, or not one report for each sealed target");
}

// What watched_owner throws when it is told to.
struct thrown_find final : std::runtime_error {
    thrown_find()
      : std::runtime_error{"a find threw"} {}
};
// Notes what `budget` holds the first time it is asked, then answers as
// `owner`, or throws thrown_find when `throws`.
template<typename Owner>
struct watched_owner final {
    Owner& owner;
    const workload_budget& budget;
    bool throws{false};
    std::optional<workload_budget_snapshot> seen{};

    seastar::future<runtime::result<void>>
    validate(const local_device_spec& spec) {
        if (!seen) seen = budget.snapshot();
        if (throws)
            return seastar::make_exception_future<runtime::result<void>>(
              thrown_find{});
        return owner.validate(spec);
    }
};
// While it lives an inventory holds only the charge of its entries, its targets
// and their order; its table of finds is charged apart and released when it
// returns, also when a find fails or throws.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> inventory_charge(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  std::uint32_t gone = 1023) {
    co_await seed_targets(files, owner, spec, budget, drive);
    co_await write_bytes(files, data_path(spec, segment()), active_a(), drive);
    co_await put_publication(
      files, spec, local_object_state::active, std::nullopt, 1, drive);
    // What an inventory over `count` catalog segments keeps of the budget.
    const auto kept = [&budget](std::size_t count) {
        const auto entries = take(
          chunked_allocation_charge(budget, count, sizeof(recovery_entry)));
        const auto targets = take(
          chunked_allocation_charge(budget, count, sizeof(recovery_target)));
        const auto order = take(
          chunked_allocation_charge(budget, count, sizeof(std::uint32_t)));
        return take(budget.reservation_charge(
                      byte_count{
                        entries.value() + targets.value() + order.value()}))
          .value();
    };
    // The catalog entry of sealed_target(index), which no device holds.
    const auto nowhere = [](std::uint32_t index) {
        const auto other = sealed_target(index);
        return recovery_catalog_entry{other.descriptor, other.header, origin()};
    };
    std::vector<recovery_catalog_entry> catalog{
      recovery_catalog_entry{descriptor(), segment_head(), origin()}};
    catalog.reserve(std::size_t{1} + gone);
    const auto base = budget.snapshot();
    const auto unchanged = [&budget, &base] {
        const auto now = budget.snapshot();
        return now.bytes == base.bytes && now.tasks == base.tasks;
    };
    for (const std::size_t listed : {std::size_t{1}, std::size_t{1} + gone}) {
        while (catalog.size() < listed) {
            auto expiring = nowhere(
              static_cast<std::uint32_t>(catalog.size() - 1));
            expiring.expiring = deletion_authorization{
              expiring.descriptor.segment, std::nullopt};
            catalog.push_back(std::move(expiring));
        }
        watched_owner<Owner> watched{owner, budget};
        workload_budget_snapshot held;
        {
            const auto found = take(
              co_await inventory(
                files,
                watched,
                spec,
                budget,
                catalog,
                std::span<const recovery_decision_record>{},
                drive));
            held = budget.snapshot();
            const auto last = listed == 1 ? recovery_entry_state::target
                                          : recovery_entry_state::gone;
            require(
              found.entries.size() == listed && found.targets.size() == 1
                && found.entries.front().state == recovery_entry_state::target
                && found.entries.back().state == last
                && found.held.bytes().value() == held.bytes - base.bytes,
              "an inventory did not find A, or a segment no device holds "
              "that its owner says expires was not gone");
        }
        if (
          held.bytes - base.bytes != kept(listed)
          || held.tasks != base.tasks + 1)
            throw std::runtime_error(
              "an inventory over a catalog of " + std::to_string(listed)
              + " kept " + std::to_string(held.bytes - base.bytes)
              + " bytes of the budget, where its entries, its targets and "
                "their order are charged "
              + std::to_string(kept(listed)));
        require(
          watched.seen && watched.seen->bytes > held.bytes
            && watched.seen->tasks == held.tasks + 1,
          "an inventory's table of finds was not charged apart while its "
          "finds ran");
        require(unchanged(), "an inventory left the budget charged when gone");
    }
    // A find that fails: the segment is lost, and the table's charge goes too.
    {
        auto listed = catalog;
        listed.back() = nowhere(gone - 1);
        const auto refused = co_await inventory(
          files,
          owner,
          spec,
          budget,
          listed,
          std::span<const recovery_decision_record>{},
          drive);
        require(
          !refused && refused.error().code() == errc::not_found && unchanged(),
          "an inventory whose find failed left the budget charged");
    }
    // A find that throws: the one that reaches A's directory.
    {
        watched_owner<Owner> watched{owner, budget, true};
        bool thrown = false;
        try {
            static_cast<void>(co_await inventory(
              files,
              watched,
              spec,
              budget,
              catalog,
              std::span<const recovery_decision_record>{},
              drive));
        } catch (const thrown_find&) {
            thrown = true;
        }
        require(
          thrown && watched.seen && unchanged(),
          "an inventory whose find threw left the budget charged");
    }
}

// What a walk's run writer reserves over a file of this device, for each size
// its write may take, is within what the writer is charged: a device that
// takes chunks smaller than the allocations they are staged in has more of
// them in flight than the write has allocations.
template<typename Backend, typename Owner, typename Driver>
seastar::future<> run_writer_charge(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive) {
    using writer_type = storage::detail::recovery_run_writer;
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    co_await seed_targets(files, owner, spec, budget, drive);
    auto handle = take(budget.try_reserve(limits().execution_bytes));
    auto file = take(
      co_await drive.lifecycle(
        storage::detail::open_local_segment_data(
          files,
          owner,
          spec,
          0,
          segment_scan_contract::history_a(),
          handle,
          work,
          runtime::file_access::read_write)));
    runtime::first_failure failed;
    try {
        const auto unit = alignment(4096);
        for (byte_count bytes = maximum_segment_alignment_bytes;
             bytes <= byte_count{storage::detail::recovery_write_bytes};
             bytes = byte_count{2 * bytes.value()}) {
            const auto before = budget.snapshot().bytes;
            const auto staging = take(
              writer_type::file_staging(budget, file, unit, bytes));
            const auto writer = take(
              writer_type::make(budget, unit, bytes, staging));
            const auto held = budget.snapshot().bytes - before;
            const auto most = take(writer_type::charge(budget, bytes));
            std::printf(
              "a run writer of %llu bytes: staging %llu, %llu of %llu bytes\n",
              static_cast<unsigned long long>(bytes.value()),
              static_cast<unsigned long long>(staging.value()),
              static_cast<unsigned long long>(held),
              static_cast<unsigned long long>(most.bytes.value()));
            require(
              held <= most.bytes.value(),
              "a run writer held more than it is charged");
        }
    } catch (...) {
        failed.observe(std::current_exception());
    }
    failed.observe(co_await drive.lifecycle(file.close()));
    take(failed.outcome());
}

// Each step of a restart runs on a budget of exactly what it is charged, which
// `cut` makes of that charge, so a reservation its charge leaves out is
// refused. A charge adds the most each of its parts holds, and of parts never
// held together takes the most of each unit; `spare` is how many of its tasks
// and handles the step never holds in this store, so one the charge drops, or
// counts and no step makes, is seen as well. The store is segment A with a
// suffix the WAL holds and segment B whole. What a step is given is held on
// `budget`.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Cut,
  typename Driver>
seastar::future<> step_charges(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Cut cut,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    // No object of this store is larger, and its chain is one file.
    constexpr byte_count objects{4_KiB};
    struct unused final {
        std::uint64_t tasks{0}, handles{0};
    };
    // The steps that held something else.
    std::string wrong;
    const auto step = [&cut, &wrong](
                        std::string_view name,
                        runtime::result<workload_charge> charged,
                        unused spare,
                        auto run) -> seastar::future<> {
        const auto most = take(std::move(charged));
        const auto exact = cut(most);
        co_await run(*exact);
        const auto held = exact->snapshot();
        std::printf(
          "%.*s: %llu of %llu bytes, %llu of %llu tasks, %llu of %llu "
          "handles\n",
          static_cast<int>(name.size()),
          name.data(),
          static_cast<unsigned long long>(held.peak_bytes),
          static_cast<unsigned long long>(most.bytes.value()),
          static_cast<unsigned long long>(held.peak_tasks),
          static_cast<unsigned long long>(most.tasks),
          static_cast<unsigned long long>(held.peak_handles),
          static_cast<unsigned long long>(most.handles));
        require(
          held.rejected == 0 && held.tasks == 0 && held.bytes == 0
            && held.handles == 0,
          "a restart's step was refused within its charge, or kept some of it");
        if (
          held.peak_tasks + spare.tasks != most.tasks
          || held.peak_handles + spare.handles != most.handles)
            wrong += std::string{name} + "; ";
    };

    // A window holds no whole object, each PREPARE runs its segment's walk
    // through the one before it, and a tail pass holds one at a time.
    auto merging = merge_limits();
    merging.wal.reader.window_bytes = byte_count{256};
    merging.segment.reader.window_bytes = byte_count{256};
    merging.pending = 1;
    merging.tail_window = minimum_recovery_tail_window;
    // Both segments' files are longer than the most a walk joins into a write.
    merging.write_bytes = byte_count{64_KiB};
    const std::string unwritten(2 * merging.write_bytes.value(), '\0');

    const auto bound = [&merging](recovery_tails& tails) {
        bound_tails(tails, merging);
    };

    co_await seed_targets(files, owner, spec, budget, drive);
    const auto data = data_path(spec, segment());
    const auto header_a = local_fixture::read("data_header_a");
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    co_await write_bytes(files, data, active_a() + unwritten, drive);
    co_await write_bytes(
      files,
      data_path(spec, segment_b()),
      segment_b_bytes() + unwritten,
      drive);
    const std::array specs{spec};
    const std::array targets{target_a(), target_b()};

    co_await step(
      "a WAL scan",
      wal_scan_charge(budget, merging.wal, objects, 1),
      {},
      [&](workload_budget& exact) -> seastar::future<> {
          using catalog_type = local_wal_target_catalog<Backend, Owner>;
          const std::array<typename catalog_type::entry, 2> entries{
            {{descriptor(), segment_head()},
             {descriptor_b(), segment_head_b()}}};
          auto catalog = take(
            catalog_type::make(
              files,
              owner,
              std::span<const local_device_spec>{specs},
              0,
              std::span<const typename catalog_type::entry>{entries},
              budget,
              limits(),
              work));
          scan_contract::observed out;
          take(
            co_await scan_contract::scan(
              files,
              owner,
              spec,
              exact,
              head_control(),
              *catalog,
              out,
              drive,
              std::nullopt,
              merging.wal));
      });
    co_await step(
      "a segment's walk",
      segment_walk_charge(budget, merging.segment, objects),
      {},
      [&](workload_budget& exact) -> seastar::future<> {
          std::vector<segment_scan_contract::scanned> out;
          take(
            co_await drive.lifecycle(scan_local_segment(
              files,
              owner,
              spec,
              0,
              segment_scan_contract::history_a(),
              std::nullopt,
              exact,
              merging.segment,
              work,
              segment_scan_contract::observe_objects{&out})));
      });
    const auto merged =
      [&](std::string_view name, recovery_writes writes, unused spare) {
          return step(
            name,
            recovery_merge_charge(
              budget, merging, objects, {2, 2, 1, merging.obligations}, writes),
            spare,
            [&, writes](workload_budget& exact) -> seastar::future<> {
                std::vector<std::string> out;
                recovery_tails kept;
                std::size_t seen = 0;
                take(
                  co_await drive.lifecycle(reconcile_local_recovery(
                    files,
                    owner,
                    std::span<const local_device_spec>{specs},
                    spec,
                    0,
                    head_control(),
                    std::nullopt,
                    table_view<recovery_target>{targets},
                    exact,
                    merging,
                    work,
                    record{
                      &out,
                      nullptr,
                      std::numeric_limits<std::size_t>::max(),
                      &seen},
                    writes,
                    std::nullopt,
                    &kept)));
            });
      };
    // A block of segment A that differs from its PREPARE, which the merge reads
    // again to name the difference while the scan, its PREPARE and both walks
    // are open.
    const auto b1 = local_fixture::read("child_b1");
    co_await put_wal(
      files,
      spec,
      wal(1),
      local_fixture::read("wal_header")
        + prepare_at(b1, 4096, segment_b(), 0, 4096)
        + prepare_at(b1, 8192, segment_b(), 0, 4096)
        + prepare_at(local_fixture::read("child_a1"), 12288, segment(), 0, 4096)
        + prepare_at(
          local_fixture::read("child_a2"), 16384, segment(), 1, 4495, 2)
        + prepare_at(data_child(102), 20480, segment(), 2, 8192, 2),
      drive);
    co_await write_bytes(
      files,
      data,
      header_a + local_fixture::read("block_a1")
        + block_a(101, 1, 4495, true, 2) + unwritten,
      drive);
    co_await merged(
      "a merge that writes and names a difference",
      recovery_writes::rewrite,
      {.tasks = 2, .handles = 2});
    co_await put_wal(files, spec, wal(1), interleaved(), drive);
    // Segment A short of its second block, which the WAL holds: a tail the
    // merge proves and the start writes.
    const auto short_a = header_a + local_fixture::read("block_a1") + unwritten;
    co_await write_bytes(files, data, short_a, drive);
    co_await merged(
      "a merge that proves a tail",
      recovery_writes::none,
      {.tasks = 5, .handles = 3});
    {
        recovery_tails tails;
        const auto planned = co_await plan(
          files, owner, spec, budget, targets, drive, head_control(), &tails);
        require(planned.ready() && tails.find(0), "segment A had no tail");
        bound(tails);
        co_await step(
          "a tail pass that writes",
          detail::recovery_tail_pass_charge(
            budget, tails, objects, 1, 1, recovery_writes::rewrite),
          {},
          [&](workload_budget& exact) -> seastar::future<> {
              take(
                co_await drive.lifecycle(write_tail(
                  files, owner, spec, tails, *tails.find(0), exact, work)));
          });
        co_await write_bytes(files, data, short_a, drive);
    }

    co_await put_publication(
      files, spec, local_object_state::active, std::nullopt, 1, drive);
    const std::array catalog{
      recovery_catalog_entry{descriptor(), segment_head(), origin()}};
    const auto inventoried = [&](std::string_view name, unused spare) {
        return step(
          name,
          [&]() -> runtime::result<workload_charge> {
              const auto find = detail::recovery_find_charge(
                budget, limits(), {.metadata = limits()}, objects);
              if (!find) return runtime::failure(find.error());
              return recovery_inventory_charge(budget, 1, 1, *find);
          }(),
          spare,
          [&](workload_budget& exact) -> seastar::future<> {
              take(
                co_await inventory(
                  files,
                  owner,
                  spec,
                  exact,
                  catalog,
                  std::span<const recovery_decision_record>{},
                  drive));
          });
    };
    co_await inventoried(
      "an inventory of a written segment", {.tasks = 2, .handles = 2});
    {
        auto found = take(
          co_await inventory(
            files,
            owner,
            spec,
            budget,
            catalog,
            std::span<const recovery_decision_record>{},
            drive));
        recovery_tails tails;
        const auto planned = co_await plan(
          files,
          owner,
          spec,
          budget,
          found.targets,
          drive,
          head_control(),
          &tails);
        bound(tails);
        co_await step(
          "a planner",
          recovery_planner::charge(budget, found.targets.size()),
          {},
          [&](workload_budget& exact) -> seastar::future<> {
              take(recovery_planner::make(found.targets, exact));
              co_return;
          });
        const auto job = take(
          recovered_publication_job_charge<Clock, Backend, Owner>(
            budget, seal_config(80)));
        co_await step(
          "a recovered segment's tail written and published",
          recovered_publications_charge(
            budget, tails, objects, {}, 1, 1, 1, job),
          {.handles = 2},
          [&](workload_budget& exact) -> seastar::future<> {
              const auto outcome = take(
                co_await publish<Clock>(
                  files,
                  owner,
                  spec,
                  exact,
                  planned,
                  found,
                  tails,
                  std::span<const recovery_visibility>{},
                  80,
                  drive));
              require(
                outcome.complete, "the recovered segment was not published");
          });
    }

    // Sealed under a decision at A3's closing footer, which the seal writes
    // again from the WAL.
    co_await put_publication(
      files, spec, local_object_state::active, active_boundary(), 1, drive);
    co_await write_bytes(files, data, active_a() + unwritten, drive);
    co_await put_wal(files, spec, wal(1), interleaved() + prepare_a3(), drive);
    const auto decision = co_await put_decision(
      files,
      spec,
      64,
      local_recovery_action::seal_at,
      12288,
      seal_plan(12288, active_boundary(), planned_a(3)),
      20480,
      drive);
    const auto sealing = seal_config(50);
    co_await step(
      "a recovered seal",
      recovered_seal_charge<Clock, Backend, Owner>(
        budget,
        sealing,
        segment_scan_contract::scan_limits(),
        scan_contract::scan_limits(),
        recovery_tails{}.write_bytes,
        objects,
        1,
        false),
      {.tasks = 9, .handles = 4},
      [&](workload_budget& exact) -> seastar::future<> {
          auto index = take(
            active_sparse_index::make(
              {byte_count{0}},
              std::min(
                sealing.admission.maximum_blocks, maximum_object_entries),
              exact));
          take(
            co_await execute_seal<Clock>(
              files,
              owner,
              spec,
              exact,
              decision,
              50,
              drive,
              local_object_state::active,
              sparse_index_seal{
                &index, take(local_object_sequence::make(90))}));
      });
    co_await inventoried(
      "an inventory of a sealed segment", {.tasks = 1, .handles = 1});
    if (!wrong.empty())
        throw std::runtime_error("held other than their charges: " + wrong);
}

} // namespace kwaque::storage::testing::recovery_contract
