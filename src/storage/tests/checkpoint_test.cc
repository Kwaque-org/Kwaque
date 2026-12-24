#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/resource/resource_registry.h"
#include "src/storage/checkpoint.h"
#include "src/storage/tests/checkpoint_coverage_oracle.h"
#include "src/storage/tests/local_store_contract.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/memory.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <exception>
#include <limits>
#include <optional>
#include <span>
#include <vector>

namespace {
using namespace kwaque;
using namespace kwaque::storage;

template<typename Func>
seastar::future<> with_budget(Func body) {
    auto config = resource::resource_config::from_total_memory(
      byte_count{seastar::memory::stats().total_memory()});
    BOOST_REQUIRE(config.has_value());
    resource::resource_registry registry;
    co_await registry.start(*config);
    resource::resource_manager manager{registry.handles()};
    std::exception_ptr failure;
    try {
        co_await manager.start();
        workload_budget budget{
          manager.acquire_workload(resource::workload_class::metadata),
          {.tasks = 8, .bytes = byte_count{4_MiB}, .handles = 2},
          bytes::charge};
        co_await seastar::futurize_invoke(body, budget);
        BOOST_CHECK_EQUAL(budget.snapshot().bytes, 0U);
    } catch (...) {
        failure = std::current_exception();
    }
    co_await manager.stop();
    co_await registry.stop();
    if (failure) std::rethrow_exception(failure);
}

template<typename Id>
Id identity(std::uint8_t byte) {
    std::array<std::uint8_t, 16> bytes{};
    bytes.fill(byte);
    return Id::make(bytes).value();
}
local_store_context owner(std::uint32_t shard = 0) {
    return local_store_context::make(
             identity<model::cluster_id>(1),
             identity<model::broker_id>(2),
             identity<device_store_id>(3),
             shard)
      .value();
}
model::wal_incarnation_id wal(std::uint8_t file) {
    return identity<model::wal_incarnation_id>(file);
}
local_wal_cursor at(std::uint8_t file, std::uint64_t position) {
    return local_wal_cursor::make(wal(file), runtime::file_position{position})
      .value();
}
segment_context segment(std::uint64_t generation, std::uint8_t id = 6) {
    return segment_context::make(
             identity<model::cluster_id>(1),
             identity<model::topic_id>(4),
             identity<model::range_id>(5),
             identity<model::segment_id>(id),
             model::segment_generation::make(generation).value())
      .value();
}
device_store_id device(std::uint8_t byte = 9) {
    return identity<device_store_id>(byte);
}
codec::immutable_object_digest digest(unsigned char byte) {
    codec::content_digest bytes{};
    bytes.fill(byte);
    return codec::immutable_object_digest{bytes};
}
// A segment's durable footer at `footer`, covering everything before it.
local_durable_boundary boundary(
  std::uint64_t generation,
  std::uint64_t footer,
  device_store_id on = device()) {
    const model::range_logical_end logical{100};
    const model::segment_relative_end physical{0};
    const runtime::file_position start{4096};
    return local_durable_boundary{
      on,
      segment_history_context{
        segment(generation),
        storage_alignment::make(byte_count{4096}).value(),
        start,
        logical,
        physical},
      storage::coverage{
        model::range_logical_span::make(logical, logical).value(),
        model::segment_relative_span::make(physical, physical).value(),
        model::file_byte_span::make(start, runtime::file_position{footer})
          .value()},
      model::file_byte_span::from_size(
        runtime::file_position{footer}, byte_count{4096})
        .value()};
}
local_footer_reference
reference(const local_durable_boundary& value, unsigned char content) {
    return local_footer_reference::make(
             value.footer.begin(), value.footer.size(), 6, digest(content))
      .value();
}
local_checkpoint_entry
pinned(const local_durable_boundary& value, unsigned char c) {
    return local_checkpoint_entry{
      value.history.segment,
      local_checkpoint_disposition::segment_boundary,
      value.device,
      value.footer.begin().value(),
      value.footer.size(),
      6,
      digest(c)};
}
recovery_decision_record discard(
  std::uint64_t sequence, std::uint64_t generation, local_wal_cursor prepare) {
    return recovery_decision_record{
      {local_decision_sequence::make(sequence).value(),
       digest(static_cast<unsigned char>(sequence)),
       byte_count{4096}},
      {prepare,
       digest(0x70),
       segment(generation),
       runtime::file_position{8192},
       local_recovery_action::discard,
       7}};
}
local_checkpoint_entry discarded(const recovery_decision_record& record) {
    return local_checkpoint_entry{
      record.value.segment,
      local_checkpoint_disposition::authorized_discard,
      device_store_id{},
      record.pin.sequence.value(),
      record.pin.bytes,
      0,
      record.pin.digest};
}
local_object_publication published(
  std::uint64_t generation,
  local_object_state state,
  std::optional<local_footer_reference> pin = std::nullopt) {
    return local_object_publication{segment(generation), state, pin, {}};
}
template<typename Result>
void ok(const Result& done) {
    BOOST_REQUIRE(done.has_value());
}
template<typename Result>
errc code(const Result& failed) {
    BOOST_REQUIRE(!failed.has_value());
    return failed.error().code();
}
// Reads every footer of a cut as if the device held `content`.
void install_all(checkpoint_capture& cut, unsigned char content) {
    while (!cut.complete())
        ok(cut.install(reference(cut.refresh()[cut.installed()], content)));
}
} // namespace

// The cutoff is the lowest bound under the checked WAL order.
SEASTAR_TEST_CASE(checkpoint_cutoff_is_the_lowest_bound) {
    const auto shard = owner();
    const auto cut =
      [&shard](
        local_wal_cursor durable,
        local_wal_cursor discharged,
        std::optional<local_wal_cursor> held = std::nullopt,
        std::optional<local_wal_cursor> previous = std::nullopt) {
          return checkpoint_cutoff(
            shard,
            local_obligation_snapshot{durable, discharged, 0},
            held,
            previous);
      };
    BOOST_CHECK(cut(at(1, 65536), at(1, 8192)).value() == at(1, 8192));
    BOOST_CHECK(cut(at(1, 16384), at(1, 32768)).value() == at(1, 16384));
    // A file's order comes before its positions.
    BOOST_CHECK(cut(at(2, 4096), at(1, 65536)).value() == at(1, 65536));
    BOOST_CHECK(cut(at(1, 65536), at(2, 4096)).value() == at(1, 65536));
    BOOST_CHECK(
      cut(at(2, 8192), at(2, 8192), at(1, 12288)).value() == at(1, 12288));
    BOOST_CHECK(
      cut(at(2, 8192), at(2, 8192), at(2, 16384)).value() == at(2, 8192));
    BOOST_CHECK(
      cut(at(2, 8192), at(2, 8192), std::nullopt, at(2, 8192)).value()
      == at(2, 8192));
    BOOST_CHECK(
      code(cut(at(2, 8192), at(2, 4096), std::nullopt, at(2, 8192)))
      == errc::invariant_violation);
    BOOST_CHECK(
      code(cut(at(2, 8192), at(2, 8192), at(1, 4096), at(2, 4096)))
      == errc::invariant_violation);
    // Positions without one shard owner have no order.
    const auto store = owner(local_store_shard);
    BOOST_CHECK(
      code(checkpoint_cutoff(
        store,
        local_obligation_snapshot{at(1, 8192), at(1, 8192), 0},
        std::nullopt,
        std::nullopt))
      == errc::wrong_context);
    co_return;
}

namespace {
// Folds the rows in turn, as a restart folds each one its merge delivers.
runtime::result<seastar::chunked_vector<local_pinned_obligation>> fold_all(
  std::span<const recovery_obligation> rows, const local_store_context& owner) {
    seastar::chunked_vector<local_pinned_obligation> pins;
    for (const auto& row : rows)
        if (auto folded = fold_pinned_obligation(pins, row, owner); !folded)
            return runtime::failure(folded.error());
    return pins;
}
} // namespace

SEASTAR_TEST_CASE(checkpoint_folds_rebuilt_rows_per_segment) {
    const auto shard = owner();
    const auto row = [](
                       std::uint8_t file,
                       std::uint64_t generation,
                       std::uint32_t count,
                       std::optional<local_wal_cursor> first) {
        return recovery_obligation{
          wal(file), segment(generation), 3, count, first};
    };
    const std::array rows{
      row(2, 1, 1, at(2, 4096)),
      row(1, 1, 2, at(1, 8192)),
      row(1, 2, 0, std::nullopt),
      row(2, 2, 1, at(2, 8192))};
    const auto folded = fold_all(rows, shard).value();
    BOOST_REQUIRE_EQUAL(folded.size(), 2U);
    BOOST_CHECK(
      folded[0].wal == wal(1) && folded[0].segment == segment(1)
      && folded[0].pinned == 3 && folded[0].first == at(1, 8192));
    BOOST_CHECK(
      folded[1].wal == wal(2) && folded[1].segment == segment(2)
      && folded[1].pinned == 1 && folded[1].first == at(2, 8192));
    BOOST_CHECK(fold_all({}, shard).value().empty());

    const std::array unplaced{row(1, 1, 1, std::nullopt)};
    BOOST_CHECK(code(fold_all(unplaced, shard)) == errc::invalid_argument);
    const std::array misfiled{row(1, 1, 1, at(2, 4096))};
    BOOST_CHECK(code(fold_all(misfiled, shard)) == errc::invalid_argument);
    const std::array overflow{
      row(1, 1, UINT32_MAX, at(1, 4096)), row(2, 1, 1, at(2, 4096))};
    BOOST_CHECK(code(fold_all(overflow, shard)) == errc::out_of_range);
    const std::array pair{row(1, 1, 1, at(1, 4096)), row(2, 1, 1, at(2, 4096))};
    BOOST_CHECK(
      code(fold_all(pair, owner(local_store_shard))) == errc::wrong_context);
    co_return;
}

SEASTAR_TEST_CASE(checkpoint_pins_refresh_and_carry_forward) {
    co_await with_budget([](workload_budget& budget) {
        const auto shard = owner();
        auto pins = checkpoint_pins::make(budget, {}).value();
        const auto first = boundary(1, 8192);
        ok(pins.observe(first));
        BOOST_CHECK(pins.entries().empty() && pins.stale() == 1);

        auto cut = pins.capture(shard, at(1, 8192)).value();
        BOOST_CHECK(
          cut.end() == at(1, 8192) && cut.entries().empty()
          && cut.refresh().size() == 1 && cut.refresh()[0] == first
          && !cut.complete());
        const auto other = boundary(1, 12288);
        BOOST_CHECK(
          code(cut.install(reference(other, 1))) == errc::wrong_context);
        BOOST_CHECK(
          code(cut.install(
            local_footer_reference::make(
              first.footer.begin(), first.footer.size(), 7, digest(1))
              .value()))
          == errc::wrong_context);
        const auto incomplete = pins.adopt(std::move(cut));
        BOOST_CHECK(code(incomplete) == errc::wrong_context);

        cut = pins.capture(shard, at(1, 8192)).value();
        install_all(cut, 1);
        BOOST_CHECK(cut.complete() && cut.installed() == 1);
        BOOST_CHECK(
          code(cut.install(reference(first, 1))) == errc::invalid_argument);
        BOOST_REQUIRE_EQUAL(cut.entries().size(), 1U);
        BOOST_CHECK(cut.entries()[0] == pinned(first, 1));
        ok(pins.adopt(std::move(cut)));
        BOOST_REQUIRE_EQUAL(pins.entries().size(), 1U);
        BOOST_CHECK(pins.entries()[0] == pinned(first, 1) && pins.stale() == 0);

        ok(pins.observe(first));
        BOOST_CHECK(pins.stale() == 0);
        auto carried = pins.capture(shard, at(1, 16384)).value();
        BOOST_CHECK(
          carried.complete() && carried.refresh().empty()
          && carried.entries().size() == 1
          && carried.entries()[0] == pinned(first, 1));
        ok(pins.adopt(std::move(carried)));
        BOOST_CHECK(pins.entries()[0] == pinned(first, 1));

        // A footer observed while the cut is in flight waits for the next cut.
        const auto second = boundary(1, 16384), third = boundary(1, 24576);
        ok(pins.observe(second));
        auto advanced = pins.capture(shard, at(1, 16384)).value();
        BOOST_CHECK(
          advanced.entries().size() == 1
          && advanced.entries()[0] == pinned(first, 1)
          && advanced.refresh().size() == 1);
        ok(pins.observe(third));
        install_all(advanced, 2);
        BOOST_CHECK(
          advanced.entries().size() == 1
          && advanced.entries()[0] == pinned(second, 2));
        ok(pins.adopt(std::move(advanced)));
        BOOST_CHECK(
          pins.entries().size() == 1 && pins.entries()[0] == pinned(second, 2)
          && pins.stale() == 1);

        // A segment's footers only advance, on one device.
        BOOST_CHECK(code(pins.observe(second)) == errc::wrong_context);
        BOOST_CHECK(code(pins.observe(first)) == errc::wrong_context);
        BOOST_CHECK(
          code(pins.observe(boundary(1, 32768, device(10))))
          == errc::wrong_context);
        BOOST_CHECK(
          code(pins.observe(boundary(1, 32768, device_store_id{})))
          == errc::invalid_argument);
    });
}

SEASTAR_TEST_CASE(checkpoint_pins_adopt_only_the_latest_complete_cut) {
    co_await with_budget([](workload_budget& budget) {
        const auto shard = owner();
        auto pins = checkpoint_pins::make(budget, {}).value();
        ok(pins.observe(boundary(1, 8192)));
        auto stale = pins.capture(shard, at(1, 8192)).value();
        auto latest = pins.capture(shard, at(1, 8192)).value();
        install_all(stale, 1);
        const auto superseded = pins.adopt(std::move(stale));
        BOOST_CHECK(code(superseded) == errc::wrong_context);
        BOOST_CHECK(pins.entries().empty() && pins.stale() == 1);
        install_all(latest, 2);
        ok(pins.adopt(std::move(latest)));
        BOOST_CHECK(pins.entries()[0] == pinned(boundary(1, 8192), 2));
        auto again = pins.capture(shard, at(1, 8192)).value();
        auto copy = pins.capture(shard, at(1, 8192)).value();
        ok(pins.adopt(std::move(copy)));
        const auto twice = pins.adopt(std::move(again));
        BOOST_CHECK(code(twice) == errc::wrong_context);
    });
}

// An entry leaves only when the segment's own publication covers it.
SEASTAR_TEST_CASE(checkpoint_pins_leave_with_the_segments_publication) {
    co_await with_budget([](workload_budget& budget) {
        const auto shard = owner();
        auto pins = checkpoint_pins::make(budget, {}).value();
        const auto one = boundary(1, 8192), two = boundary(2, 8192),
                   three = boundary(3, 8192);
        for (const auto& value : {one, two, three})
            ok(pins.observe(value));
        auto cut = pins.capture(shard, at(1, 8192)).value();
        install_all(cut, 1);
        ok(pins.adopt(std::move(cut)));
        BOOST_REQUIRE_EQUAL(pins.entries().size(), 3U);
        BOOST_CHECK(
          pins.entries()[0] == pinned(one, 1)
          && pins.entries()[1] == pinned(two, 1)
          && pins.entries()[2] == pinned(three, 1));

        BOOST_CHECK(
          code(pins.cover(published(1, local_object_state::active)))
          == errc::invalid_argument);
        ok(pins.cover(published(1, local_object_state::recovering)));
        const auto below
          = local_footer_reference::make(
              runtime::file_position{4096}, byte_count{4096}, 6, digest(1))
              .value();
        ok(pins.cover(published(1, local_object_state::recovering, below)));
        BOOST_CHECK(pins.entries().size() == 3);
        const auto newer = boundary(1, 16384);
        ok(pins.observe(newer));
        ok(pins.cover(
          published(1, local_object_state::recovering, reference(one, 1))));
        BOOST_CHECK(pins.entries().size() == 3 && pins.stale() == 1);
        ok(pins.cover(
          published(1, local_object_state::recovering, reference(newer, 1))));
        BOOST_CHECK(
          pins.entries().size() == 2 && pins.entries()[0] == pinned(two, 1)
          && pins.stale() == 0);

        ok(pins.cover(published(2, local_object_state::sealed)));
        BOOST_CHECK(
          pins.entries().size() == 1 && pins.entries()[0] == pinned(three, 1));
        ok(pins.cover(published(2, local_object_state::deleting)));
        BOOST_CHECK(pins.entries().size() == 1);

        // Sealed while its refreshed pin is being cut: it does not return.
        const auto later = boundary(3, 16384);
        ok(pins.observe(later));
        auto racing = pins.capture(shard, at(1, 8192)).value();
        ok(pins.cover(published(3, local_object_state::deleting)));
        install_all(racing, 2);
        BOOST_CHECK(
          racing.entries().size() == 1
          && racing.entries()[0] == pinned(later, 2));
        ok(pins.adopt(std::move(racing)));
        BOOST_CHECK(pins.entries().empty() && pins.stale() == 0);
    });
}

// The durable checkpoint carries a segment's entries until a cut taken after
// its publication covered them is adopted.
SEASTAR_TEST_CASE(checkpoint_pins_name_a_segment_until_a_later_cut) {
    co_await with_budget([](workload_budget& budget) {
        const auto shard = owner();
        auto pins = checkpoint_pins::make(budget, {}).value();
        ok(pins.observe(boundary(1, 8192)));
        ok(pins.observe(boundary(2, 8192)));
        BOOST_CHECK(!pins.names(segment(1)) && !pins.names(segment(2)));
        auto cut = pins.capture(shard, at(1, 8192)).value();
        install_all(cut, 1);
        ok(pins.adopt(std::move(cut)));
        BOOST_CHECK(
          pins.names(segment(1)) && pins.names(segment(2))
          && !pins.names(segment(3)));

        BOOST_CHECK(!pins.lingering());
        ok(pins.cover(published(1, local_object_state::deleting)));
        BOOST_CHECK(
          pins.entries().size() == 1 && pins.names(segment(1))
          && pins.lingering());
        ok(pins.cover(published(1, local_object_state::deleting)));
        auto later = pins.capture(shard, at(1, 8192)).value();
        BOOST_CHECK(pins.names(segment(1)));
        install_all(later, 1);
        ok(pins.adopt(std::move(later)));
        BOOST_CHECK(
          !pins.names(segment(1)) && pins.names(segment(2))
          && !pins.lingering());

        auto racing = pins.capture(shard, at(1, 8192)).value();
        ok(pins.cover(published(2, local_object_state::sealed)));
        install_all(racing, 1);
        ok(pins.adopt(std::move(racing)));
        BOOST_CHECK(pins.entries().empty() && pins.names(segment(2)));
        auto last = pins.capture(shard, at(1, 8192)).value();
        install_all(last, 1);
        ok(pins.adopt(std::move(last)));
        BOOST_CHECK(!pins.names(segment(2)));

        ok(pins.observe(boundary(3, 8192)));
        ok(pins.cover(published(3, local_object_state::sealed)));
        BOOST_CHECK(!pins.names(segment(3)));
        ok(pins.observe(boundary(4, 8192)));
        auto open = pins.capture(shard, at(1, 8192)).value();
        ok(pins.cover(published(4, local_object_state::deleting)));
        BOOST_CHECK(pins.names(segment(4)));
        install_all(open, 1);
        ok(pins.adopt(std::move(open)));
        BOOST_CHECK(pins.entries().empty() && pins.names(segment(4)));
        auto empty = pins.capture(shard, at(1, 8192)).value();
        install_all(empty, 1);
        ok(pins.adopt(std::move(empty)));
        BOOST_CHECK(!pins.names(segment(4)));

        // More covered segments than are counted: every segment is taken
        // to be named until the next cut is adopted.
        auto few = checkpoint_pins::make(
                     budget, {.segments = 1, .decisions = 1})
                     .value();
        ok(few.observe(boundary(1, 8192)));
        ok(few.hold(discard(1, 3, at(1, 8192))));
        auto both = few.capture(shard, at(1, 16384)).value();
        install_all(both, 1);
        ok(few.adopt(std::move(both)));
        BOOST_REQUIRE_EQUAL(few.entries().size(), 2U);
        ok(few.cover(published(1, local_object_state::sealed)));
        BOOST_CHECK(few.names(segment(1)) && !few.names(segment(9)));
        ok(few.cover(published(3, local_object_state::sealed)));
        BOOST_CHECK(few.names(segment(3)) && few.names(segment(9)));
        auto none = few.capture(shard, at(1, 16384)).value();
        install_all(none, 1);
        ok(few.adopt(std::move(none)));
        BOOST_CHECK(
          !few.names(segment(1)) && !few.names(segment(3))
          && !few.names(segment(9)));
    });
}

// A discard its segment's sealed or deleting publication covered is retired
// once no durable checkpoint can carry it.
SEASTAR_TEST_CASE(checkpoint_pins_retire_covered_discards) {
    co_await with_budget([](workload_budget& budget) {
        const auto shard = owner();
        const auto none = [](const checkpoint_pins& pins) {
            return !pins.next_retirable(0).has_value();
        };
        auto pins = checkpoint_pins::make(budget, {}).value();
        const auto live = boundary(2, 8192);
        ok(pins.observe(live));

        ok(pins.hold(discard(5, 3, at(1, 8192))));
        ok(pins.cover(published(3, local_object_state::sealed)));
        BOOST_CHECK(pins.next_retirable(0) == std::optional<std::uint64_t>{5});
        pins.retired(5);
        BOOST_CHECK(none(pins) && pins.retiring() == 0);

        const auto carried = discard(6, 1, at(1, 8192));
        ok(pins.hold(carried));
        auto first = pins.capture(shard, at(1, 16384)).value();
        install_all(first, 1);
        BOOST_REQUIRE(first.entries()[0] == discarded(carried));
        ok(pins.adopt(std::move(first)));
        ok(pins.cover(published(1, local_object_state::sealed)));
        BOOST_CHECK(none(pins) && pins.retiring() == 1);
        auto second = pins.capture(shard, at(1, 16384)).value();
        install_all(second, 1);
        BOOST_CHECK(none(pins));
        ok(pins.adopt(std::move(second)));
        BOOST_CHECK(pins.next_retirable(0) == std::optional<std::uint64_t>{6});

        const auto racing = discard(7, 4, at(1, 8192));
        ok(pins.hold(racing));
        auto open = pins.capture(shard, at(1, 16384)).value();
        install_all(open, 1);
        BOOST_REQUIRE(
          std::ranges::count(open.entries(), discarded(racing)) == 1);
        ok(pins.cover(published(4, local_object_state::deleting)));
        BOOST_CHECK(pins.next_retirable(6) == std::nullopt);
        ok(pins.adopt(std::move(open)));
        BOOST_CHECK(pins.next_retirable(6) == std::nullopt);
        auto after = pins.capture(shard, at(1, 16384)).value();
        install_all(after, 1);
        ok(pins.adopt(std::move(after)));
        BOOST_CHECK(pins.next_retirable(0) == std::optional<std::uint64_t>{6});
        BOOST_CHECK(pins.next_retirable(6) == std::optional<std::uint64_t>{7});
        pins.retired(6);
        pins.retired(7);
        BOOST_CHECK(none(pins) && pins.retiring() == 0);

        // A table of one decision keeps one waiting: the oldest is let go,
        // for the next start to retire.
        auto few = checkpoint_pins::make(
                     budget, {.segments = 1, .decisions = 1})
                     .value();
        ok(few.hold(discard(8, 5, at(1, 8192))));
        ok(few.cover(published(5, local_object_state::sealed)));
        ok(few.hold(discard(9, 6, at(1, 8192))));
        ok(few.cover(published(6, local_object_state::sealed)));
        BOOST_CHECK(
          few.retiring() == 1
          && few.next_retirable(0) == std::optional<std::uint64_t>{9});
    });
}

// A discard decision is carried once the cutoff has passed the PREPARE it
// names, and until its segment's sealed or deleting publication.
SEASTAR_TEST_CASE(checkpoint_pins_carry_passed_discards) {
    co_await with_budget([](workload_budget& budget) {
        const auto shard = owner();
        auto pins = checkpoint_pins::make(budget, {}).value();
        const auto live = boundary(2, 8192);
        ok(pins.observe(live));
        const auto early = discard(4, 1, at(1, 8192));
        const auto late = discard(3, 1, at(1, 16384));
        ok(pins.hold(late));
        ok(pins.hold(early));
        ok(pins.hold(early));
        auto forged = early;
        forged.pin.digest = digest(0x55);
        BOOST_CHECK(code(pins.hold(forged)) == errc::wrong_context);
        auto moved = early;
        moved.value.prepare = at(1, 12288);
        BOOST_CHECK(code(pins.hold(moved)) == errc::wrong_context);
        auto kept = early;
        kept.value.action = local_recovery_action::preserve;
        BOOST_CHECK(code(pins.hold(kept)) == errc::invalid_argument);

        auto none = pins.capture(shard, at(1, 8192)).value();
        install_all(none, 1);
        BOOST_CHECK(
          none.entries().size() == 1 && none.entries()[0] == pinned(live, 1));
        ok(pins.adopt(std::move(none)));

        auto one = pins.capture(shard, at(1, 16384)).value();
        BOOST_REQUIRE_EQUAL(one.entries().size(), 2U);
        BOOST_CHECK(
          one.entries()[0] == discarded(early)
          && one.entries()[1] == pinned(live, 1) && one.complete());
        ok(pins.adopt(std::move(one)));
        BOOST_CHECK(pins.entries().size() == 2);
        ok(pins.hold(early));
        BOOST_CHECK(code(pins.hold(forged)) == errc::wrong_context);

        auto both = pins.capture(shard, at(2, 4096)).value();
        BOOST_REQUIRE_EQUAL(both.entries().size(), 3U);
        BOOST_CHECK(
          both.entries()[0] == discarded(late)
          && both.entries()[1] == discarded(early)
          && both.entries()[2] == pinned(live, 1));
        ok(pins.adopt(std::move(both)));
        BOOST_CHECK(pins.entries().size() == 3);

        // A recovering publication releases no discard; the seal does.
        ok(pins.cover(
          published(1, local_object_state::recovering, reference(live, 1))));
        BOOST_CHECK(pins.entries().size() == 3);
        ok(pins.cover(published(1, local_object_state::sealed)));
        BOOST_CHECK(
          pins.entries().size() == 1 && pins.entries()[0] == pinned(live, 1));

        ok(pins.hold(discard(5, 3, at(1, 8192))));
        ok(pins.cover(published(3, local_object_state::deleting)));
        auto after = pins.capture(shard, at(2, 4096)).value();
        BOOST_CHECK(after.entries().size() == 1);
        ok(pins.adopt(std::move(after)));
    });
}

// No table is one large allocation.
SEASTAR_TEST_CASE(checkpoint_pins_span_fragments) {
    co_await with_budget([](workload_budget& budget) {
        const auto shard = owner();
        auto pins = checkpoint_pins::make(
                      budget,
                      {.segments = maximum_checkpoint_segments,
                       .decisions = maximum_checkpoint_decisions})
                      .value();
        constexpr std::uint64_t count = 700;
        for (std::uint64_t generation = 1; generation <= count; ++generation)
            ok(pins.observe(boundary(generation, 8192)));
        BOOST_CHECK(pins.stale() == count);
        auto cut = pins.capture(shard, at(1, 8192)).value();
        BOOST_CHECK(cut.refresh().size() == count && cut.entries().empty());
        install_all(cut, 1);
        BOOST_REQUIRE_EQUAL(cut.entries().size(), count);
        ok(pins.adopt(std::move(cut)));
        BOOST_REQUIRE_EQUAL(pins.entries().size(), count);
        bool ordered = true;
        for (std::uint64_t i = 0; i != count; ++i)
            ordered = ordered
                      && pins.entries()[i] == pinned(boundary(i + 1, 8192), 1);
        BOOST_CHECK(ordered && pins.stale() == 0);

        ok(pins.cover(published(100, local_object_state::sealed)));
        BOOST_REQUIRE_EQUAL(pins.entries().size(), count - 1);
        BOOST_CHECK(
          pins.entries()[98] == pinned(boundary(99, 8192), 1)
          && pins.entries()[99] == pinned(boundary(101, 8192), 1)
          && pins.entries()[count - 2] == pinned(boundary(count, 8192), 1));
        auto carried = pins.capture(shard, at(1, 8192)).value();
        BOOST_CHECK(
          carried.complete() && carried.entries().size() == count - 1
          && carried.entries()[count - 2] == pinned(boundary(count, 8192), 1));
        ok(pins.adopt(std::move(carried)));
        BOOST_CHECK(pins.entries().size() == count - 1);
    });
}

// A page carries what a reader held to the same limits can decode, never
// just what the format can express.
SEASTAR_TEST_CASE(checkpoint_pages_are_cut_by_the_readers_budget) {
    const auto policy = codec::limits::defaults();
    const auto alignment = storage_alignment::make(byte_count{4096}).value();
    const auto encoded = local_metadata_page_capacity(
                           local_metadata_kind::checkpoint_page,
                           byte_count{32},
                           alignment,
                           policy)
                           .value();
    BOOST_REQUIRE_EQUAL(encoded, 467U);
    local_store_io_limits limits{.charge = bytes::charge};
    const auto usual = checkpoint_page_entries(limits, alignment, policy);
    BOOST_REQUIRE(usual.has_value());
    // The entries of one page, as an array, within half the metadata budget.
    BOOST_CHECK(
      *usual < encoded
      && limits.charge(byte_count{*usual * sizeof(local_checkpoint_entry)})
             .value()
           <= limits.metadata_bytes.value() / 2
      && limits
             .charge(byte_count{(*usual + 1) * sizeof(local_checkpoint_entry)})
             .value()
           > limits.metadata_bytes.value() / 2);
    limits.operation_bytes = byte_count{512_KiB};
    limits.metadata_bytes = byte_count{256_KiB};
    BOOST_CHECK(
      checkpoint_page_entries(limits, alignment, policy).value() == encoded);
    limits.metadata_bytes = byte_count{64};
    BOOST_CHECK(
      code(checkpoint_page_entries(limits, alignment, policy))
      == errc::resource_exhausted);
    co_return;
}

// A cut's table is encoded as pages in table order under one root.
SEASTAR_TEST_CASE(checkpoint_bundle_pages_follow_the_table) {
    co_await with_budget([](workload_budget& budget) -> seastar::future<> {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        const auto alignment
          = storage_alignment::make(byte_count{4096}).value();
        constexpr std::uint32_t count = 1000;
        seastar::chunked_vector<local_checkpoint_entry> table;
        for (std::uint64_t generation = 1; generation <= count; ++generation)
            table.push_back(pinned(boundary(generation, 8192), 1));
        local_store_io_limits wide{.charge = bytes::charge};
        wide.operation_bytes = byte_count{512_KiB};
        wide.metadata_bytes = byte_count{256_KiB};
        const std::array budgets{
          local_store_io_limits{.charge = bytes::charge}, wide};
        for (const auto& limits : budgets) {
            const auto capacity = checkpoint_page_entries(
                                    limits, alignment, work.policy())
                                    .value();
            const auto expected = (count + capacity - 1) / capacity;
            storage::detail::checkpoint_pages pages{
              &table,
              owner(),
              alignment,
              local_object_sequence::make(70).value(),
              capacity,
              limits};
            auto root = (co_await storage::detail::encode_checkpoint_root(
                           pages, at(1, 4096), at(2, 8192), work))
                          .value();
            BOOST_CHECK(
              root.reference.kind() == local_root_kind::checkpoint
              && root.reference.sequence().value() == 70
              && root.reference.pages().value() == expected
              && root.reference.position().value() == 0 && pages.first == 0
              && pages.ordinal == 0);
            const auto bundle = (co_await local_bundle::make(
                                   root.reference,
                                   std::move(root.expected),
                                   std::move(root.bytes),
                                   budget,
                                   limits,
                                   work))
                                  .value();
            const auto& pinned_root = std::get<local_checkpoint_root>(
              std::get<local_metadata_record>(bundle.root()).payload());
            BOOST_CHECK(
              pinned_root.begin == at(1, 4096) && pinned_root.end == at(2, 8192)
              && pinned_root.entry_count == count);
            const auto references = bundle.pages();
            BOOST_REQUIRE_EQUAL(references.size(), expected);
            std::uint32_t first = 0;
            bool placed = true;
            for (const auto& reference : references) {
                placed = placed && reference.first_entry() == first
                         && reference.entry_count()
                              == std::min(capacity, count - first);
                first += reference.entry_count();
            }
            BOOST_CHECK(placed && first == count);
            {
                local_bundle_verifier verifier{bundle, work.policy()};
                for (;;) {
                    auto page = (co_await pages.next(work)).value();
                    if (!page) break;
                    ok(co_await verifier.next(*page, work));
                }
                ok(verifier.finish(work));
            }
            pages.first = pages.ordinal = 0;
            static_cast<void>((co_await pages.next(work)).value());
            auto second = (co_await pages.next(work)).value();
            local_bundle_verifier verifier{bundle, work.policy()};
            const auto misplaced = co_await verifier.next(*second, work);
            BOOST_CHECK(!misplaced.has_value());
        }

        const local_store_io_limits limits{.charge = bytes::charge};
        const seastar::chunked_vector<local_checkpoint_entry> none;
        storage::detail::checkpoint_pages empty{
          &none,
          owner(),
          alignment,
          local_object_sequence::make(71).value(),
          checkpoint_page_entries(limits, alignment, work.policy()).value(),
          limits};
        const auto bare = (co_await storage::detail::encode_checkpoint_root(
                             empty, at(1, 4096), at(1, 8192), work))
                            .value();
        BOOST_CHECK(bare.reference.pages().value() == 0);
        BOOST_CHECK(!(co_await empty.next(work)).value().has_value());
    });
}

SEASTAR_TEST_CASE(checkpoint_pins_are_bounded) {
    co_await with_budget([](workload_budget& budget) {
        BOOST_CHECK(
          code(checkpoint_pins::make(budget, {.segments = 0}))
          == errc::invalid_argument);
        BOOST_CHECK(
          code(
            checkpoint_pins::make(
              budget, {.segments = maximum_checkpoint_segments + 1}))
          == errc::invalid_argument);
        BOOST_CHECK(
          code(
            checkpoint_pins::make(
              budget, {.decisions = maximum_checkpoint_decisions + 1}))
          == errc::invalid_argument);

        const auto shard = owner();
        auto pins = checkpoint_pins::make(
                      budget, {.segments = 1, .decisions = 1})
                      .value();
        ok(pins.observe(boundary(1, 8192)));
        BOOST_CHECK(
          code(pins.observe(boundary(2, 8192))) == errc::resource_exhausted);
        ok(pins.observe(boundary(1, 16384)));
        ok(pins.hold(discard(1, 3, at(1, 8192))));
        BOOST_CHECK(
          code(pins.hold(discard(2, 3, at(1, 12288))))
          == errc::resource_exhausted);
        auto cut = pins.capture(shard, at(1, 16384)).value();
        install_all(cut, 1);
        ok(pins.adopt(std::move(cut)));
        BOOST_CHECK(pins.entries().size() == 2);
        BOOST_CHECK(
          code(pins.observe(boundary(2, 8192))) == errc::resource_exhausted);
        BOOST_CHECK(
          code(pins.hold(discard(2, 3, at(1, 12288))))
          == errc::resource_exhausted);

        ok(pins.cover(published(1, local_object_state::sealed)));
        ok(pins.cover(published(3, local_object_state::sealed)));
        BOOST_CHECK(pins.entries().empty());
        ok(pins.observe(boundary(2, 8192)));
        ok(pins.hold(discard(2, 3, at(1, 12288))));
    });
}

namespace {
// A durable checkpoint as a reopen loads it, holding `entries`.
loaded_checkpoint loaded_table(
  workload_budget& budget, std::vector<local_checkpoint_entry> entries) {
    const auto reference = local_root_reference::make(
                             local_root_kind::checkpoint,
                             local_object_sequence::make(9).value(),
                             runtime::file_position{},
                             byte_count{4096},
                             page_count::make(1).value(),
                             digest(0x55))
                             .value();
    const local_checkpoint_root root{
      at(1, 4096), at(2, 4096), static_cast<std::uint32_t>(entries.size()), {}};
    auto loaded = storage::detail::admit_checkpoint_table(
                    budget, reference, root)
                    .value();
    for (const auto& entry : entries)
        loaded.entries.push_back(entry);
    return loaded;
}
// One catalog segment as a restart's inventory holds it.
recovery_entry found(
  std::uint64_t generation,
  recovery_entry_state state,
  local_object_state as,
  std::optional<local_footer_reference> pin = std::nullopt,
  device_store_id on = device()) {
    return recovery_entry{
      state,
      on,
      boundary(generation, 8192, on).history,
      local_publication_generation::make(1).value(),
      published(generation, as, pin),
      {},
      {}};
}
recovery_target reconciled(
  std::uint64_t generation,
  local_object_state state,
  std::optional<local_footer_reference> pin = std::nullopt) {
    const auto alignment = storage_alignment::make(byte_count{4096}).value();
    return recovery_target{
      local_segment_descriptor{
        segment(generation),
        model::segment_relative_end{},
        alignment,
        storage_profile::v1,
        1,
        local_layout_kind::initial,
        default_retry_depth,
        byte_count{64_MiB},
        runtime::monotonic_duration{3600000000000ULL}},
      segment_header::make(segment(generation), alignment).value(),
      model::range_logical_end{100},
      state,
      local_publication_generation::make(1).value(),
      pin,
      {}};
}
// An inventory as its opening leaves it: its entries in their canonical order,
// and each target entry's place among `targets`.
recovery_inventory inventory_of(
  workload_budget& budget,
  std::span<const recovery_entry> entries,
  std::span<const recovery_target> targets) {
    recovery_inventory made{
      budget.try_reserve(byte_count{1}).value(), {}, {}, {}};
    std::uint32_t target = 0;
    for (const auto& entry : entries) {
        made.order.push_back(static_cast<std::uint32_t>(made.entries.size()));
        made.entries.push_back(entry);
        if (entry.state == recovery_entry_state::target)
            made.entries.back().target = target++;
    }
    for (const auto& each : targets)
        made.targets.push_back(each);
    BOOST_REQUIRE_EQUAL(made.targets.size(), target);
    std::sort(
      made.order.begin(),
      made.order.end(),
      [&made](std::uint32_t a, std::uint32_t b) {
          return made.entries[a].history.segment.canonical_less(
            made.entries[b].history.segment);
      });
    return made;
}
seastar::chunked_vector<local_checkpoint_entry>
table_of(std::vector<local_checkpoint_entry> entries) {
    seastar::chunked_vector<local_checkpoint_entry> table;
    for (const auto& entry : entries)
        table.push_back(entry);
    return table;
}
} // namespace

// Only files before the one the cutoff lies in are below it.
SEASTAR_TEST_CASE(retained_wal_names_the_chain_oldest_first) {
    retained_wal chain;
    BOOST_CHECK(
      chain.empty() && !chain.oldest() && !chain.newest()
      && chain.below(at(9, 4096)) == 0);
    BOOST_CHECK(
      code(chain.extend(model::wal_incarnation_id{}))
      == errc::invalid_argument);
    for (const std::uint8_t file : std::array<std::uint8_t, 3>{2, 4, 5})
        ok(chain.extend(wal(file)));
    BOOST_CHECK(code(chain.extend(wal(5))) == errc::wrong_context);
    BOOST_CHECK(code(chain.extend(wal(3))) == errc::wrong_context);
    BOOST_CHECK(
      chain.files() == 3 && chain.oldest() == wal(2) && chain.newest() == wal(5)
      && !chain.full());
    BOOST_CHECK(chain.below(at(2, 4096)) == 0);
    BOOST_CHECK(chain.below(at(3, 4096)) == 1);
    BOOST_CHECK(chain.below(at(4, 8192)) == 1);
    BOOST_CHECK(chain.below(at(5, 4096)) == 2);
    BOOST_CHECK(chain.below(at(9, 4096)) == 2);
    chain.drop_oldest();
    BOOST_CHECK(
      chain.files() == 2 && chain.oldest() == wal(4)
      && chain.below(at(5, 4096)) == 1);
    chain.drop_oldest();
    chain.drop_oldest();
    BOOST_CHECK(chain.files() == 1 && chain.oldest() == wal(5));

    retained_wal full;
    for (std::uint32_t i = 0; i != maximum_retained_wal_files; ++i)
        ok(full.extend(wal(static_cast<std::uint8_t>(i + 1))));
    BOOST_CHECK(
      full.full() && code(full.extend(wal(200))) == errc::resource_exhausted);
    full.drop_oldest();
    ok(full.extend(wal(200)));
    BOOST_CHECK(
      full.files() == maximum_retained_wal_files && full.oldest() == wal(2)
      && full.newest() == wal(200));
    return seastar::make_ready_future<>();
}

// After a restart the durable checkpoint's table is the table.
SEASTAR_TEST_CASE(checkpoint_pins_continue_from_the_durable_table) {
    return with_budget([](workload_budget& budget) {
        const auto shard = owner();
        const auto one = boundary(1, 8192), two = boundary(2, 8192);
        const auto held = discard(1, 2, at(1, 8192));
        {
            auto pins = checkpoint_pins::make(budget, {}).value();
            ok(pins.restore(loaded_table(
              budget, {pinned(one, 1), pinned(two, 2), discarded(held)})));
            BOOST_REQUIRE(pins.entries().size() == 3);
            auto cut = pins.capture(shard, at(2, 8192)).value();
            BOOST_CHECK(
              cut.complete() && cut.refresh().empty()
              && cut.entries().size() == 3 && cut.entries()[0] == pinned(one, 1)
              && cut.entries()[1] == pinned(two, 2)
              && cut.entries()[2] == discarded(held));
            ok(pins.adopt(std::move(cut)));
            ok(pins.cover(
              published(1, local_object_state::recovering, reference(one, 1))));
            BOOST_CHECK(
              pins.entries().size() == 2
              && pins.entries()[0] == pinned(two, 2));
            ok(pins.cover(published(2, local_object_state::sealed)));
            BOOST_CHECK(pins.entries().empty());
            // A table is restored before anything else is recorded.
            const auto late = pins.restore(
              loaded_table(budget, {pinned(one, 1)}));
            BOOST_CHECK(code(late) == errc::wrong_context);
        }
        {
            auto pins = checkpoint_pins::make(budget, {}).value();
            const auto unordered = pins.restore(
              loaded_table(budget, {pinned(two, 2), pinned(one, 1)}));
            BOOST_CHECK(code(unordered) == errc::malformed_data);
            const auto twice = pins.restore(
              loaded_table(budget, {pinned(one, 1), pinned(one, 1)}));
            BOOST_CHECK(code(twice) == errc::malformed_data);
        }
        {
            auto pins = checkpoint_pins::make(
                          budget, {.segments = 1, .decisions = 1})
                          .value();
            const auto wide = pins.restore(
              loaded_table(budget, {pinned(one, 1), pinned(two, 2)}));
            BOOST_CHECK(
              !wide
              && storage::testing::store_contract::refused_at(wide.error(), 1));
            ok(pins.observe(one));
            BOOST_CHECK(pins.entries().empty() && pins.stale() == 1);
        }
    });
}

// A restart resumes each active or recovering segment at the higher of its
// publication's pin and its checkpoint entry.
SEASTAR_TEST_CASE(checkpoint_resume_takes_the_higher_pin) {
    return with_budget([](workload_budget& budget) {
        const auto pin = [](std::uint64_t generation, std::uint64_t footer) {
            return boundary(generation, footer);
        };
        const auto held = discard(1, 2, at(1, 8192));
        const auto table = table_of(
          {pinned(pin(1, 16384), 1),
           pinned(pin(2, 16384), 2),
           discarded(held),
           pinned(pin(3, 16384), 3),
           pinned(pin(4, 16384), 4),
           pinned(pin(5, 16384), 5)});
        const std::array decisions{held};
        const auto inventory = [&budget] {
            // In catalog order, which is not segment order.
            const std::array entries{
              found(
                3,
                recovery_entry_state::target,
                local_object_state::recovering,
                reference(boundary(3, 24576), 9)),
              found(
                4, recovery_entry_state::sealing, local_object_state::active),
              found(
                1, recovery_entry_state::target, local_object_state::active),
              found(
                5, recovery_entry_state::target, local_object_state::sealed),
              found(
                2,
                recovery_entry_state::target,
                local_object_state::recovering,
                reference(boundary(2, 8192), 7))};
            const std::array targets{
              reconciled(
                3,
                local_object_state::recovering,
                reference(boundary(3, 24576), 9)),
              reconciled(1, local_object_state::active),
              reconciled(5, local_object_state::sealed),
              reconciled(
                2,
                local_object_state::recovering,
                reference(boundary(2, 8192), 7))};
            return inventory_of(budget, entries, targets);
        };
        {
            auto restart = inventory();
            std::optional<segment_context> reading;
            const auto resumed = resume_from_checkpoint(
                                   table, restart, decisions, reading)
                                   .value();
            BOOST_CHECK(!reading);
            BOOST_CHECK(
              resumed.raised == 2 && resumed.superseded == 2
              && resumed.discards == 1);
            BOOST_CHECK(
              restart.targets[0].pin == reference(boundary(3, 24576), 9));
            BOOST_CHECK(restart.targets[1].pin == reference(pin(1, 16384), 1));
            BOOST_CHECK(!restart.targets[2].pin);
            BOOST_CHECK(restart.targets[3].pin == reference(pin(2, 16384), 2));
        }
        const auto refused =
          [&](
            std::vector<local_checkpoint_entry> entries,
            std::span<const recovery_decision_record> known) {
              auto restart = inventory();
              std::optional<segment_context> reading;
              const auto last = entries.back().segment;
              const auto resumed = resume_from_checkpoint(
                table_of(std::move(entries)), restart, known, reading);
              BOOST_CHECK(reading == last);
              return code(resumed);
          };
        BOOST_CHECK(
          refused({pinned(pin(1, 16384), 1), pinned(pin(8, 16384), 1)}, {})
          == errc::not_found);
        BOOST_CHECK(
          refused({pinned(boundary(1, 16384, device(0x21)), 1)}, {})
          == errc::wrong_context);
        BOOST_CHECK(
          refused({pinned(pin(2, 8192), 1)}, {}) == errc::corrupt_data);
        BOOST_CHECK(refused({discarded(held)}, {}) == errc::not_found);
        // Nor is the decision after it the one it names.
        const std::array later{discard(9, 2, at(1, 8192))};
        BOOST_CHECK(refused({discarded(held)}, later) == errc::not_found);
        auto other = held;
        other.pin.digest = digest(0x66);
        const std::array differing{other};
        BOOST_CHECK(
          refused({discarded(held)}, differing) == errc::wrong_context);
    });
}

SEASTAR_TEST_CASE(checkpoint_refuses_the_relocation_disposition) {
    return with_budget([](workload_budget& budget) {
        auto relocated = pinned(boundary(2, 8192), 2);
        relocated.disposition
          = local_checkpoint_disposition::preserved_candidate;
        {
            auto pins = checkpoint_pins::make(budget, {}).value();
            const auto restored = pins.restore(
              loaded_table(budget, {pinned(boundary(1, 8192), 1), relocated}));
            BOOST_CHECK(code(restored) == errc::unsupported_format);
            BOOST_CHECK(pins.entries().empty());
            ok(pins.observe(boundary(1, 8192)));
        }
        const std::array entries{
          found(1, recovery_entry_state::target, local_object_state::active),
          found(2, recovery_entry_state::target, local_object_state::active)};
        const std::array targets{
          reconciled(1, local_object_state::active),
          reconciled(2, local_object_state::active)};
        auto restart = inventory_of(budget, entries, targets);
        std::optional<segment_context> reading;
        const auto resumed = resume_from_checkpoint(
          table_of({pinned(boundary(1, 16384), 1), relocated}),
          restart,
          {},
          reading);
        BOOST_CHECK(code(resumed) == errc::unsupported_format);
    });
}

// Every PREPARE below the cutoff needs a pin at or after its block, its
// segment's own publication, or the discard that names it.
SEASTAR_TEST_CASE(checkpoint_coverage_oracle_names_what_nothing_covers) {
    using storage::testing::checkpoint_coverage_oracle;
    const auto shard = owner();
    const runtime::file_position first{8192}, second{16384};
    checkpoint_coverage_oracle seen;
    seen.appended(at(1, 8192), segment(1), first);
    seen.appended(at(1, 16384), segment(1), second);
    seen.appended(at(1, 24576), segment(2), first, at(1, 16384));
    seen.appended(at(2, 8192), segment(3), first);
    seen.discarded(at(1, 16384), 7);
    const auto cutoff = at(1, 24576);
    const auto check =
      [&](
        std::vector<local_checkpoint_entry> entries,
        std::vector<local_object_publication> publications = {}) {
          return seen.uncovered(shard, cutoff, entries, publications);
      };
    const auto held = recovery_decision_record{
      {local_decision_sequence::make(7).value(), digest(7), byte_count{4096}},
      {at(1, 16384),
       digest(0x70),
       segment(2),
       runtime::file_position{8192},
       local_recovery_action::discard,
       7}};
    BOOST_CHECK(check({}) == 0U);
    BOOST_CHECK(check({pinned(boundary(1, 8192), 1)}) == 1U);
    BOOST_CHECK(check({pinned(boundary(1, 16384), 1)}) == 2U);
    auto other = discarded(held);
    other.locator = 8;
    BOOST_CHECK(check({pinned(boundary(1, 16384), 1), other}) == 2U);
    BOOST_CHECK(!check({pinned(boundary(1, 16384), 1), discarded(held)}));
    BOOST_CHECK(
      !check({discarded(held)}, {published(1, local_object_state::sealed)}));
    BOOST_CHECK(
      check(
        {discarded(held)},
        {published(
          1, local_object_state::recovering, reference(boundary(1, 8192), 1))})
      == 1U);
    BOOST_CHECK(!check(
      {discarded(held)},
      {published(
        1, local_object_state::recovering, reference(boundary(1, 16384), 1))}));
    BOOST_CHECK(!seen.uncovered(
      shard,
      at(1, 8192),
      std::vector{pinned(boundary(1, 8192), 1)},
      std::span<const local_object_publication>{}));
    co_return;
}

// A process's cuts are numbered above the floor its start was given.
SEASTAR_TEST_CASE(checkpoint_cuts_follow_their_floor) {
    co_await with_budget([](workload_budget& budget) {
        const auto shard = owner();
        auto pins = checkpoint_pins::make(budget, {}).value();
        BOOST_CHECK(
          code(pins.number_above(std::numeric_limits<std::uint64_t>::max()))
          == errc::invalid_argument);
        ok(pins.number_above(41));
        // Not a cut yet: it may be given again.
        ok(pins.number_above(6));
        ok(pins.number_above(41));
        auto first = pins.capture(shard, at(1, 8192)).value();
        BOOST_CHECK_EQUAL(first.cut(), 42U);
        BOOST_CHECK(code(pins.number_above(100)) == errc::invalid_argument);
        install_all(first, 1);
        ok(pins.adopt(std::move(first)));
        auto second = pins.capture(shard, at(1, 12288)).value();
        BOOST_CHECK_EQUAL(second.cut(), 43U);
        install_all(second, 1);
        ok(pins.adopt(std::move(second)));
    });
}

// A sealed publication's cover names the cut its restart mark waits for.
SEASTAR_TEST_CASE(checkpoint_cover_names_the_mark_cut) {
    co_await with_budget([](workload_budget& budget) {
        const auto shard = owner();
        auto pins = checkpoint_pins::make(budget, {}).value();
        ok(pins.number_above(9));
        const auto one = boundary(1, 8192);
        ok(pins.observe(one));
        auto cut = pins.capture(shard, at(1, 8192)).value();
        install_all(cut, 1);
        ok(pins.adopt(std::move(cut)));
        BOOST_REQUIRE(pins.entries().size() == 1);
        BOOST_CHECK_EQUAL(
          pins.cover(published(1, local_object_state::sealed)).value(), 11U);
        BOOST_CHECK(pins.names(segment(1)));
        const auto two = boundary(2, 8192);
        ok(pins.observe(two));
        BOOST_CHECK_EQUAL(
          pins.cover(published(2, local_object_state::sealed)).value(), 0U);
        const auto three = boundary(3, 8192);
        ok(pins.observe(three));
        auto racing = pins.capture(shard, at(1, 12288)).value();
        BOOST_CHECK_EQUAL(racing.cut(), 11U);
        BOOST_CHECK_EQUAL(
          pins.cover(published(3, local_object_state::sealed)).value(), 12U);
        install_all(racing, 2);
        ok(pins.adopt(std::move(racing)));
        BOOST_CHECK(!pins.names(segment(1)) && pins.names(segment(3)));
        auto next = pins.capture(shard, at(1, 16384)).value();
        BOOST_CHECK_EQUAL(next.cut(), 12U);
        install_all(next, 2);
        ok(pins.adopt(std::move(next)));
        BOOST_CHECK(!pins.names(segment(3)));
    });
}

// A told checkpoint passes a restart mark when its cut and its cutoff are
// both at least the mark's.
SEASTAR_TEST_CASE(checkpoint_mark_passes_restart_marks) {
    const auto shard = owner();
    const auto told =
      [&shard](
        std::uint64_t cut, local_wal_cursor cutoff, const restart_mark& mark) {
          return checkpoint_mark{cut, cutoff}.passes(mark, shard);
      };
    const restart_mark mark{5, at(2, 8192)};
    BOOST_CHECK(mark.cut() == 5 && mark.quiet() == std::optional{at(2, 8192)});
    BOOST_CHECK(told(5, at(2, 8192), mark));
    BOOST_CHECK(told(9, at(3, 4096), mark));
    BOOST_CHECK(!told(4, at(3, 4096), mark));
    BOOST_CHECK(!told(9, at(2, 4096), mark));
    BOOST_CHECK(!told(9, at(1, 65536), mark));
    const restart_mark unknown{0, std::nullopt};
    BOOST_CHECK(!unknown.quiet());
    BOOST_CHECK(!told(9, at(3, 4096), unknown));
    const checkpoint_mark later{9, at(3, 4096)};
    BOOST_CHECK(!later.passes(mark, owner(local_store_shard)));
    BOOST_CHECK_EQUAL(sizeof(restart_mark), 32U);
    co_return;
}

namespace {
// The resume's oracle: for each entry whose segment differs from the last
// one's, the inventory is scanned from its start, and for each discard the
// decisions.
runtime::result<checkpoint_resume> scanned_resume(
  const seastar::chunked_vector<local_checkpoint_entry>& table,
  recovery_inventory& inventory,
  table_view<recovery_decision_record> decisions) {
    checkpoint_resume output;
    recovery_entry* found = nullptr;
    std::size_t target = 0;
    for (const auto& entry : table) {
        // A relocated candidate is recognized and unsupported: a restart
        // cannot resume past WAL that only such an entry would replace.
        if (
          entry.disposition
          == local_checkpoint_disposition::preserved_candidate)
            return runtime::failure(
              storage::detail::path_error(errc::unsupported_format));
        if (!found || found->history.segment != entry.segment) {
            found = nullptr;
            target = 0;
            for (auto& candidate : inventory.entries) {
                if (candidate.history.segment == entry.segment) {
                    found = &candidate;
                    break;
                }
                if (candidate.state == recovery_entry_state::target) ++target;
            }
        }
        // What replaced the reclaimed WAL is gone, and nothing here explains
        // it.
        if (!found)
            return runtime::failure(
              storage::detail::path_error(errc::not_found));
        // A prepared segment was never written: nothing durable names it.
        if (found->state == recovery_entry_state::prepared) {
            found->conflict = true;
            ++output.conflicts;
            continue;
        }
        // Its own sealed or deleting publication, or a pending seal decision,
        // decides the segment; the entry leaves with the next checkpoint.
        if (
          found->state != recovery_entry_state::target
          || found->publication.state == local_object_state::sealed
          || found->publication.state == local_object_state::deleting) {
            ++output.superseded;
            continue;
        }
        if (
          entry.disposition == local_checkpoint_disposition::segment_boundary) {
            const auto reference = local_footer_reference::make(
              runtime::file_position{entry.locator},
              entry.bytes,
              entry.family,
              entry.digest);
            if (
              !reference
              || !reference->validate_alignment(found->history.alignment))
                return runtime::failure(
                  storage::detail::path_error(errc::malformed_data));
            if (entry.device != found->device)
                return runtime::failure(
                  storage::detail::path_error(errc::wrong_context));
            // The target is found by counting; it must be this segment's.
            if (
              target >= inventory.targets.size()
              || inventory.targets[target].descriptor.segment != entry.segment)
                return runtime::failure(
                  storage::detail::path_error(errc::wrong_context));
            auto& pin = inventory.targets[target].pin;
            if (!pin || pin->position() < reference->position()) {
                pin = *reference;
                ++output.raised;
            } else if (
              pin->position() == reference->position() && *pin != *reference)
                return runtime::failure(
                  storage::detail::path_error(errc::corrupt_data));
            continue;
        }
        const auto decided = std::find_if(
          decisions.begin(), decisions.end(), [&entry](const auto& record) {
              return record.pin.sequence.value() == entry.locator;
          });
        if (decided == decisions.end())
            return runtime::failure(
              storage::detail::path_error(errc::not_found));
        if (
          decided->pin.digest != entry.digest
          || decided->pin.bytes != entry.bytes
          || decided->value.segment != entry.segment
          || decided->value.action != local_recovery_action::discard)
            return runtime::failure(
              storage::detail::path_error(errc::wrong_context));
        ++output.discards;
    }
    return output;
}

// A deterministic sequence for the oracle's tables and inventories.
struct oracle_random final {
    std::uint64_t state;
    std::uint64_t next() noexcept {
        state += 0x9e3779b97f4a7c15ULL;
        auto z = state;
        z = (z ^ (z >> 30U)) * 0xbf58476d1ce4e5b9ULL;
        z = (z ^ (z >> 27U)) * 0x94d049bb133111ebULL;
        return z ^ (z >> 31U);
    }
    std::uint64_t below(std::uint64_t bound) noexcept { return next() % bound; }
};

// One restart's inventory over `size` catalog segments in an order that is
// not segment order, and a checkpoint table naming most of them, some absent,
// some on another device, in either order.
struct oracle_case final {
    recovery_inventory inventory;
    seastar::chunked_vector<local_checkpoint_entry> table;
    // In sequence order, with gaps.
    std::vector<recovery_decision_record> decisions;
};
// A clean case resumes: every segment listed once, every entry naming one of
// them on its device, at a footer above every pin the inventory carries and
// with the content its generation and footer give.
oracle_case make_oracle_case(
  workload_budget& budget, std::uint64_t seed, std::size_t size, bool clean) {
    oracle_random random{seed};
    std::vector<recovery_entry> entries;
    std::vector<recovery_target> targets;
    const std::array states{
      recovery_entry_state::target,
      recovery_entry_state::target,
      recovery_entry_state::target,
      recovery_entry_state::sealing,
      recovery_entry_state::deleting,
      recovery_entry_state::prepared};
    const std::array published{
      local_object_state::active,
      local_object_state::recovering,
      local_object_state::recovering,
      local_object_state::sealed,
      local_object_state::deleting};
    std::vector<std::uint64_t> generations;
    for (std::size_t i = 0; i != size; ++i) {
        // Each generation once, in a shuffled order.
        const auto place = (i * 7919) % (size + 1);
        const auto generation = clean ? 1 + place
                                      : 1 + 4 * place + random.below(4);
        generations.push_back(generation);
        const auto state = states[random.below(states.size())];
        const auto as = published[random.below(published.size())];
        std::optional<local_footer_reference> pin;
        if (random.below(2) == 0)
            pin = reference(
              boundary(generation, 4096 * (2 + random.below(6))),
              static_cast<unsigned char>(random.below(3)));
        entries.push_back(found(generation, state, as, pin));
        if (state == recovery_entry_state::target)
            targets.push_back(reconciled(generation, as, pin));
    }
    oracle_case made{inventory_of(budget, entries, targets), {}, {}};
    // Discards of listed segments, most of them durable decisions.
    const auto discards = generations.empty() ? 0 : random.below(size + 1);
    for (std::size_t i = 0; i != discards; ++i) {
        const auto decided = discard(
          1 + 3 * i + random.below(3),
          generations[random.below(generations.size())],
          at(1, 8192));
        made.table.push_back(discarded(decided));
        if (clean || random.below(256) != 0) made.decisions.push_back(decided);
    }
    const auto rows = size == 0 ? 3 : random.below(size + 4);
    for (std::size_t i = 0; i != rows; ++i) {
        if (clean && generations.empty()) break;
        const auto generation
          = !generations.empty() && (clean || random.below(16) != 0)
              ? generations[random.below(generations.size())]
              : 1 + random.below(4 * size + 8);
        const auto on = !clean && random.below(64) == 0 ? device(0x21)
                                                        : device();
        const auto footer = clean ? 4096 * (10 + random.below(6))
                                  : 4096 * (2 + random.below(6));
        const auto content = clean
                               ? static_cast<unsigned char>(
                                   (generation + footer / 4096) % 3)
                               : static_cast<unsigned char>(random.below(3));
        made.table.push_back(pinned(boundary(generation, footer, on), content));
    }
    if (random.below(2) == 0)
        std::sort(
          made.table.begin(),
          made.table.end(),
          [](const local_checkpoint_entry& a, const local_checkpoint_entry& b) {
              return a.canonical_less(b);
          });
    return made;
}
} // namespace

// A resume's lookups give what a scan of the inventory gives, over random
// tables and inventories up to the most segments a catalog lists: the same
// counts or the same refusal, and the same pins and conflicts left in the
// inventory.
SEASTAR_TEST_CASE(checkpoint_resume_matches_a_scan) {
    return with_budget([](workload_budget& budget) {
        std::uint64_t seed = 0x6b77617175650001ULL;
        for (const std::size_t size :
             {std::size_t{0},
              std::size_t{1},
              std::size_t{2},
              std::size_t{7},
              std::size_t{64},
              std::size_t{1000},
              maximum_recovery_catalog}) {
            // The scan is quadratic: few rounds at the bound.
            const int rounds = size == maximum_recovery_catalog ? 2
                               : size >= 1000                   ? 4
                                                                : 40;
            for (int round = 0; round != rounds; ++round) {
                ++seed;
                // Every other round is clean, so the resume succeeds at
                // every size.
                const bool clean = round % 2 == 1;
                auto scanned = make_oracle_case(budget, seed, size, clean);
                auto indexed = make_oracle_case(budget, seed, size, clean);
                const auto expected = scanned_resume(
                  scanned.table, scanned.inventory, scanned.decisions);
                std::optional<segment_context> reading;
                const auto actual = resume_from_checkpoint(
                  indexed.table, indexed.inventory, indexed.decisions, reading);
                BOOST_CHECK_EQUAL(reading.has_value(), !actual.has_value());
                if (clean) BOOST_REQUIRE(expected.has_value());
                BOOST_REQUIRE_EQUAL(expected.has_value(), actual.has_value());
                if (!expected) {
                    BOOST_CHECK(
                      expected.error().code() == actual.error().code());
                    continue;
                }
                BOOST_CHECK_EQUAL(expected->raised, actual->raised);
                BOOST_CHECK_EQUAL(expected->superseded, actual->superseded);
                BOOST_CHECK_EQUAL(expected->discards, actual->discards);
                BOOST_CHECK_EQUAL(expected->conflicts, actual->conflicts);
                for (std::size_t i = 0; i != scanned.inventory.targets.size();
                     ++i)
                    BOOST_CHECK(
                      scanned.inventory.targets[i].pin
                      == indexed.inventory.targets[i].pin);
                for (std::size_t i = 0; i != scanned.inventory.entries.size();
                     ++i)
                    BOOST_CHECK_EQUAL(
                      scanned.inventory.entries[i].conflict,
                      indexed.inventory.entries[i].conflict);
            }
        }
    });
}
