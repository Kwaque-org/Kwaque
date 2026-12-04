#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/test_allocation_profile.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/model/position.h"
#include "src/runtime/file.h"
#include "src/runtime/file_error.h"
#include "src/runtime/file_flight.h"
#include "src/runtime/file_position.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/time.h"
#include "src/runtime/waiting.h"
#include "src/storage/device_placement.h"
#include "src/storage/footer_format.h"
#include "src/storage/format_context.h"
#include "src/storage/local_append.h"
#include "src/storage/local_generation.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"
#include "src/storage/page_cache.h"
#include "src/storage/recovery_decision.h"
#include "src/storage/retry_lookup.h"
#include "src/storage/sealed_expectation.h"
#include "src/storage/sealed_format.h"
#include "src/storage/segment_leaf.h"
#include "src/storage/segment_lifecycle.h"
#include "src/storage/segment_reader.h"
#include "src/storage/segment_scan.h"
#include "src/storage/segment_seal.h"
#include "src/storage/segment_writer.h"
#include "src/storage/segment_writer_state.h"
#include "src/storage/sparse_index.h"
#include "src/storage/sparse_index_owner.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_append_test_access.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/segment_reader_contract.h"
#include "src/storage/tests/segment_scan_contract.h"
#include "src/storage/tests/segment_table_test_access.h"
#include "src/storage/tests/segment_writer_contract.h"
#include "src/storage/tests/sparse_index_contract.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/when_all.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/later.hh>

#include <algorithm>
#include <array>
#include <atomic>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <initializer_list>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::storage::testing::segment_lifecycle_contract {
using store_contract::require;
using store_contract::take;
namespace appends = local_append_contract;
namespace segments = segment_writer_contract;

// What may begin in each state, written out: one row a state, in the order
// seal, index publication, deletion, close.
namespace rule {
struct row final {
    segment_life life;
    bool appends, readers;
    std::array<bool, 4> begins;
};
inline constexpr std::array<row, 7> table{{
  {segment_life::creating, false, false, {false, false, false, true}},
  {segment_life::writable, true, true, {true, false, false, true}},
  {segment_life::sealing, false, true, {false, false, false, true}},
  {segment_life::sealed, false, true, {false, true, true, true}},
  {segment_life::recovering, false, false, {false, false, true, true}},
  {segment_life::failed, false, false, {false, false, true, true}},
  {segment_life::deleting, false, false, {false, false, false, true}},
}};
inline constexpr std::array<segment_transition, 4> changes{
  segment_transition::seal,
  segment_transition::index_publication,
  segment_transition::deletion,
  segment_transition::close};
constexpr bool holds() noexcept {
    for (const auto& expected : table) {
        if (
          segment_appends(expected.life) != expected.appends
          || segment_admits_readers(expected.life) != expected.readers)
            return false;
        for (std::size_t change = 0; change != changes.size(); ++change)
            if (
              segment_admits(expected.life, changes[change])
              != expected.begins[change])
                return false;
    }
    return true;
}
static_assert(holds(), "the segment owner's rule is not the one written here");
} // namespace rule

// A table's limits under the tests' allocation profile.
inline segment_table_config configuration() {
    segment_table_config config;
    config.runs = segment_reader_contract::run_limits();
    config.metadata = store_contract::limits();
    config.scan = sparse_index_contract::scan_limits();
    // The bounds these contracts were written for; the defaults are a
    // shard's of 1,024 segments. Two seal slots, which the table reserves
    // when it is made, leave the fixtures' budgets what their segments
    // need.
    config.maximum_writable = 64;
    config.maximum_prepared = 64;
    config.maximum_seals = 2;
    // The WAL read as the segments are: in windows the fixtures' objects
    // fit, with the working allowance their decodes need.
    config.wal_scan = {
      config.scan.metadata,
      config.scan.reader,
      config.scan.working_bytes,
      config.scan.decode_metadata_bytes};
    return config;
}
inline segment_creation
creation(const local_device_spec& spec, std::uint64_t generation) {
    auto described = segments::descriptor();
    described.segment = appends::context(generation);
    auto writer = segments::configuration();
    writer.admission.working_bytes = byte_count{1_MiB};
    return {described, segments::logical_origin(), spec.owner.device(), writer};
}
// What a start hands the table of a segment it found unsealed, for a
// segment of `generation` on `spec` that nothing is read of: it is taken in
// and removed, never sealed.
inline segment_recovery
recovered_segment(const local_device_spec& spec, std::uint64_t generation) {
    auto described = segments::descriptor();
    described.segment = appends::context(generation);
    return {
      recovery_target{
        described,
        segment_header::make(
          described.segment, described.alignment, described.profile)
          .value(),
        segments::logical_origin(),
        local_object_state::recovering,
        local_publication_generation::make(1).value(),
        std::nullopt,
        wal_target{
          described.segment,
          described.alignment,
          runtime::file_position{described.alignment.bytes().value()},
          described.profile,
          spec.owner.device()}},
      spec.owner.device(),
      segments::logical_origin(),
      std::nullopt,
      creation(spec, generation).writer,
      false};
}
// A request whose block is exactly `bytes` long.
inline std::string
sized_wire(std::uint64_t logical, std::size_t bytes, std::uint64_t generation) {
    for (std::size_t value = bytes - 420; value <= bytes - 390; ++value) {
        auto wire = appends::valued_wire(logical, value, generation);
        if (176 + wire.size() == bytes) return wire;
    }
    throw std::runtime_error("no request makes a block of that size");
}
inline segment_session_request sight(std::uint64_t visible) {
    return {.visible = model::range_logical_end{visible}};
}
inline bool
begins(const segment_read& read, std::initializer_list<std::uint64_t> at) {
    if (read.batches.size() != at.size()) return false;
    std::size_t i = 0;
    for (const auto expected : at)
        if (read.batches[i++].logical.begin().value() != expected) return false;
    return true;
}
inline bool ended(const segment_read& read) {
    return read.batches.empty() && read.stop == segment_read_stop::failed
           && read.error && read.error->code() == errc::closed;
}
template<typename Driver>
seastar::future<segment_read> read_from(
  segment_reader& session,
  segment_read_position from,
  byte_count limit,
  Driver drive) {
    seastar::abort_source asking;
    co_return co_await drive.lifecycle(
      session.read({from, limit, true}, asking));
}
template<typename Driver>
seastar::future<segment_read>
read_all(segment_reader& session, std::uint64_t from, Driver drive) {
    return read_from(
      session,
      {model::range_logical_end{from}, std::nullopt},
      byte_count{1_MiB},
      drive);
}
// The times the sealed root carries that a generation opened against
// `expected` pins, as a reader's open would find it; its open's failure
// otherwise.
template<typename Backend, typename Owner, typename Driver>
seastar::future<runtime::result<boundary_times>> opened_times(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  const sealed_segment_expectation& expected) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    const local_generation_expectation against{
      expected.generation,
      expected.publication,
      expected.descriptor,
      expected.history.logical_origin,
      expected.roots};
    auto opened = co_await drive.lifecycle(
      local_generation_owner::open(
        files,
        owner,
        spec,
        0,
        against,
        budget,
        store_contract::limits(),
        work));
    if (!opened) co_return runtime::failure(opened.error());
    auto generation = std::move(*opened);
    std::optional<boundary_times> times;
    {
        auto pin = generation->pin();
        if (pin && pin->boundary())
            if (
              const auto* root = std::get_if<sealed_footer>(&*pin->boundary()))
                times = root->times();
    }
    take(co_await drive.lifecycle(generation->close()));
    require(times.has_value(), "a sealed generation pins no sealed root");
    co_return *times;
}
// The content leaf of the blocks a walk of the extent below `end` verifies,
// each folded as it is found: what the blocks on the device hold, from
// nothing a seal reported.
template<typename Backend, typename Owner, typename Driver>
seastar::future<segment_content_leaf> walked_leaf(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  const segment_history_context& history,
  runtime::file_position end) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto limits = sparse_index_contract::scan_limits();
    limits.metadata = store_contract::limits();
    segment_content_leaf leaf;
    take(
      co_await drive.lifecycle(verify_local_segment_extent(
        files,
        owner,
        spec,
        0,
        history,
        end,
        budget,
        limits,
        work,
        [&leaf](const segment_scanned_object& object) {
            if (object.block) {
                const auto batch = object.block->descriptor().batch();
                leaf.fold(batch.context.logical_span(), batch.fingerprint);
            }
            return seastar::make_ready_future<runtime::result<bool>>(true);
        })));
    co_return leaf;
}
inline bool same_expectation(
  const sealed_segment_expectation& left,
  const sealed_segment_expectation& right) {
    if (
      left.device != right.device || left.generation != right.generation
      || left.publication != right.publication
      || left.descriptor != right.descriptor || left.history != right.history
      || left.extent != right.extent || left.roots.size() != right.roots.size())
        return false;
    for (std::size_t i = 0; i != left.roots.size(); ++i) {
        const auto& one = left.roots[i];
        const auto& other = right.roots[i];
        if (one.index() != other.index()) return false;
        if (const auto* scope = std::get_if<sparse_index_context>(&one)) {
            if (*scope != std::get<sparse_index_context>(other)) return false;
        } else if (const auto* at = std::get_if<footer_expectation>(&one)) {
            const auto& there = std::get<footer_expectation>(other);
            if (at->history != there.history || at->position != there.position)
                return false;
        } else {
            return false;
        }
    }
    return true;
}
// `expected` encoded and decoded again: field for field what it was, and
// encoded again to the same bytes.
inline sealed_segment_expectation
recoded(const sealed_segment_expectation& expected) {
    const auto encoded = encode_sealed_expectation(expected);
    require(encoded.has_value(), "a seal's expectation did not encode");
    auto decoded = decode_sealed_expectation(encoded->bytes());
    require(decoded.has_value(), "an encoded expectation did not decode");
    const auto again = encode_sealed_expectation(*decoded);
    require(
      same_expectation(*decoded, expected) && again
        && std::ranges::equal(again->bytes(), encoded->bytes()),
      "an encoded expectation did not come back as it was");
    return std::move(*decoded);
}
// What a table told of the expectations it replaced, in the order it told,
// and whether any was told of an owner the table could have let go by then:
// brought back from the row it replaced, that owner would open nothing.
struct replaced_expectations final {
    replaced_expectations() { reports.reserve(8); }
    template<typename Table>
    [[nodiscard]] segment_expectation_sink sink(const Table& table) {
        return
          [this, &table](const segment_expectation_report& report) noexcept {
              if (segment_table_test_access::inside(table, report.segment) == 0)
                  unheld = true;
              // Reserved, so that nothing here throws.
              if (reports.size() != reports.capacity())
                  reports.push_back(report);
          };
    }
    std::vector<segment_expectation_report> reports;
    bool unheld{false};
};
// One request, durable; it returns once every barrier owed has run, so its
// group is readable and its footer is the newest durable one.
template<
  runtime::monotonic_clock Clock,
  typename Append,
  typename Driver,
  typename Timer>
seastar::future<> append_one(
  Append& append,
  local_append_target target,
  std::uint64_t logical,
  std::uint64_t generation,
  workload_budget& budget,
  codec::cooperative_work& work,
  Driver drive,
  Timer& timer) {
    static_cast<void>(appends::durable(
      co_await appends::settle(
        append.append(
          target,
          co_await appends::request(
            appends::child_wire(logical, generation), budget, work),
          work),
        drive)));
    co_await appends::covered<Clock>(append, drive, timer);
}

// A request its segment takes no more: decided before any effect.
template<typename Append, typename Driver>
seastar::future<local_append_acceptance> refused_one(
  Append& append,
  local_append_target target,
  std::uint64_t logical,
  std::uint64_t generation,
  workload_budget& budget,
  codec::cooperative_work& work,
  Driver drive) {
    auto stages = append.append(
      target,
      co_await appends::request(
        appends::child_wire(logical, generation), budget, work),
      work);
    const auto decided = co_await drive.lifecycle(std::move(stages.accepted));
    const auto outcome = co_await drive.lifecycle(std::move(stages.result));
    require(
      !decided.accepted() && outcome.status == local_append_status::not_written
        && !outcome.receipt,
      "a refused request had an effect");
    co_return decided;
}

// What a table told, in the order it told it.
struct told final {
    told() { reports.reserve(16); }
    [[nodiscard]] segment_roll_sink sink() {
        return [this](const segment_roll_report& report) noexcept {
            // Reserved, so that nothing here throws.
            if (reports.size() != reports.capacity()) reports.push_back(report);
        };
    }
    [[nodiscard]] std::size_t
    count(const segment_context& of, segment_roll_reason why) const noexcept {
        std::size_t found = 0;
        for (const auto& report : reports)
            if (report.segment == of && report.reasons.has(why)) ++found;
        return found;
    }
    std::vector<segment_roll_report> reports;
};
// Runs the environment in short steps until `done` holds, for a bounded
// while; and for a fixed number of steps, for what must not come.
template<
  runtime::monotonic_clock Clock,
  typename Driver,
  typename Timer,
  typename Done>
seastar::future<bool> eventually(Driver drive, Timer& timer, Done done) {
    constexpr runtime::monotonic_duration step{10'000'000};
    for (unsigned steps = 0; steps != 300 && !done(); ++steps)
        co_await appends::probe(
          drive, timer, Clock::now().checked_add(step).value());
    co_return done();
}
template<runtime::monotonic_clock Clock, typename Driver, typename Timer>
seastar::future<> pass(Driver drive, Timer& timer, unsigned steps) {
    constexpr runtime::monotonic_duration step{10'000'000};
    for (unsigned done = 0; done != steps; ++done)
        co_await appends::probe(
          drive, timer, Clock::now().checked_add(step).value());
}

// Requests the append owner admits together under a placed table whose
// admission is bounded.
inline constexpr std::uint32_t placed_admitted_requests = 4;
// What a placed table's shard is made with beside the table's limits.
struct placed_table_options final {
    // The shard's device table, when the case places by one.
    device_table* placement{nullptr};
    // The append owner's placement threshold, hold and admission bytes (none
    // unbounded, and then it admits 64 requests together).
    byte_count placed_below{std::numeric_limits<std::uint64_t>::max()};
    byte_count hold{};
    byte_count admission{};
    std::uint32_t load_slots{default_cache_load_slots};
    // Decisions the shard's decision log has room for.
    std::uint32_t decided{16};
    appends::tolerated_close tolerate_close{appends::tolerated_close::none};
};

// The append path of one shard with no segment yet, a cache, and a table of
// segment owners over them, closed while the append owner still runs.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Func>
seastar::future<> with_placed_table(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  segment_table_config config,
  Func body,
  placed_table_options options = {}) {
    using table_type = segment_table<Backend, Owner, Clock>;
    auto* const placement = options.placement;
    co_await appends::with_local_append<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      {.outstanding = 2,
       .segments = 0,
       .tolerate_close = options.tolerate_close,
       .placement = options.placed_below,
       .hold = options.hold,
       .requests = options.admission.value() == 0 ? 64U
                                                  : placed_admitted_requests,
       .admission = options.admission},
      [&](
        auto& append, auto&, auto&, auto&, auto& work, auto& control, auto& ids)
        -> seastar::future<> {
          const std::array devices{spec};
          // Two places for each open sealed segment's index, as a shard
          // has them.
          sparse_index_residency residency{
            2 * config.maximum_open_sealed, config.readers};
          sparse_index_rebuild_limit rebuilds;
          auto cache = take(
            page_cache::make(
              budget,
              {.capacity = byte_count{2_MiB},
               .load_slots = options.load_slots}));
          // The decisions a seal of a failed segment makes durable while
          // the shard runs, as an engine's table has them.
          auto decisions = take(
            recovery_decision_log<Backend, Owner>::make(
              files,
              owner,
              spec,
              0,
              ids,
              budget,
              {store_contract::limits(), options.decided}));
          std::unique_ptr<table_type> table;
          runtime::first_failure failed;
          try {
              table = take(
                table_type::make(
                  {files,
                   owner,
                   devices,
                   0,
                   append,
                   nullptr,
                   ids,
                   *cache,
                   residency,
                   rebuilds,
                   budget,
                   budget,
                   budget,
                   placement,
                   &control,
                   decisions.get()},
                  config));
              co_await body(*table, append, work);
          } catch (...) {
              failed.observe(std::current_exception());
          }
          if (table) {
              try {
                  failed.observe(co_await drive.lifecycle(table->close()));
              } catch (...) {
                  failed.observe(std::current_exception());
              }
              table.reset();
          }
          try {
              failed.observe(co_await drive.lifecycle(decisions->close()));
          } catch (...) {
              failed.observe(std::current_exception());
          }
          decisions.reset();
          try {
              co_await drive.lifecycle(cache->stop());
          } catch (...) {
              failed.observe(std::current_exception());
          }
          cache.reset();
          take(failed.outcome());
      });
}

template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Func>
seastar::future<> with_segment_table(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  segment_table_config config,
  Func body) {
    return with_placed_table<Clock>(
      files, owner, spec, budget, drive, timer, config, std::move(body));
}

// One segment's life under its owner. It is created and found by its
// context alone, fed from its first group for the reader it was created
// with; a second creation of it is refused. Its seal is one attempt: a
// second request joins it and a later one is given its outcome. While it
// seals its successor takes appends. The seal abandons nothing that was
// accepted, moves the session that was open, which reads on to the
// segment's sealed end, and leaves the segment sealed with no attachment:
// its old target takes nothing, and a new session reads the sealed segment
// to its end. Closing the owner ends its sessions and takes it out of the
// table; what a session returned stays its holder's.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> sealed_under_readers(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto first = segments::logical_origin().value();
          require(first == 100, "the fixture's segments do not begin at 100");
          // Created with the reader its owner of segments counts on it: fed
          // before its first group.
          auto counted = creation(spec, 1);
          counted.readers = 1;
          const auto target = take(
            co_await drive.lifecycle(table.create(counted, work)));
          require(
            table.fed(a) && table.establish(a, 2) && !table.establish(b, 1)
              && !table.fed(b),
            "a segment created with a reader was not fed, or one the table "
            "holds no owner for was told of readers");
          {
              const auto twice = co_await drive.lifecycle(
                table.create(creation(spec, 1), work));
              require(
                table.life(a) == segment_life::writable
                  && table.target(a) == std::optional{target}
                  && table.size() == 1 && !twice
                  && twice.error().code() == errc::already_exists
                  && !table.life(b) && !table.target(b),
                "a created segment is not its context's one writable owner");
          }
          for (const std::uint64_t logical : {100U, 101U, 102U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          std::optional<segment_reader> tailing, late;
          std::optional<segment_read> early;
          runtime::first_failure failed;
          try {
              tailing.emplace(take(
                co_await drive.lifecycle(
                  table.open_session(a, sight(first + 64), budget, work))));
              early.emplace(
                co_await read_from(
                  *tailing,
                  {model::range_logical_end{first}, std::nullopt},
                  byte_count{1},
                  drive));
              require(
                begins(*early, {100}) && table.sessions(a) == 1,
                "a writable segment's session was not given its first batch");

              // Its successor exists and takes appends while it seals.
              const auto next = take(
                co_await drive.lifecycle(
                  table.create(creation(spec, 2), work)));
              auto sealing = table.seal(a);
              auto joined = table.seal(a);
              co_await append_one<Clock>(
                append, next, 100, 2, budget, work, drive, timer);
              const auto sealed = co_await drive.lifecycle(std::move(sealing));
              const auto same = co_await drive.lifecycle(std::move(joined));
              take(sealed.failure.outcome());
              const auto again = co_await drive.lifecycle(table.seal(a));
              require(
                sealed.extent && sealed.boundary && sealed.retry && sealed.index
                  && sealed.retry->pages().value() == 1
                  && same.boundary == sealed.boundary
                  && same.extent == sealed.extent && !again.failure.failed()
                  && again.boundary == sealed.boundary,
                "a seal did not publish the segment whole, or a repeated "
                "request was not given its outcome");
              require(
                table.life(a) == segment_life::sealed && !table.target(a)
                  && table.life(b) == segment_life::writable
                  && table.sessions(a) == 1 && !tailing->revoked()
                  && !table.failure(a).failed() && !table.debt(a).failed(),
                "a sealed segment kept its attachment, lost its session or "
                "owes something");
              {
                  // Its old place in the append owner names nothing.
                  auto stale = append.append(
                    target,
                    co_await appends::request(
                      appends::child_wire(103), budget, work),
                    work);
                  const auto refused = co_await drive.lifecycle(
                    std::move(stale.accepted));
                  static_cast<void>(
                    co_await drive.lifecycle(std::move(stale.result)));
                  require(
                    !refused.accepted() && refused.failure.error()
                      && refused.failure.error()->code() == errc::wrong_context,
                    "a sealed segment's old attachment took a request");
              }
              const auto rest = co_await read_from(
                *tailing, early->next, byte_count{1_MiB}, drive);
              late.emplace(take(
                co_await drive.lifecycle(
                  table.open_session(a, sight(first + 64), budget, work))));
              const auto whole = co_await read_all(*late, first, drive);
              require(
                begins(rest, {101, 102})
                  && rest.stop == segment_read_stop::end_of_segment
                  && begins(whole, {100, 101, 102})
                  && whole.stop == segment_read_stop::end_of_segment
                  && table.sessions(a) == 2,
                "a session did not read across its segment's seal, or a new "
                "one did not read the sealed segment to its end");

              take(co_await drive.lifecycle(table.close_segment(a)));
              const auto after = co_await read_all(*tailing, first, drive);
              const auto unknown = co_await drive.lifecycle(table.seal(a));
              require(
                !table.life(a) && table.size() == 1 && tailing->revoked()
                  && late->revoked() && ended(after) && unknown.failure.error()
                  && unknown.failure.error()->code() == errc::not_found
                  && begins(*early, {100}),
                "a closed owner stayed in the table or left a session "
                "reading, or what was read changed");
          } catch (...) {
              failed.observe(std::current_exception());
          }
          early.reset();
          late.reset();
          tailing.reset();
          take(failed.outcome());
      });
}

// A sealed segment nothing reads has no owner, and one is made for a reader
// from what the segment's owner of segments supplies, which is what the
// seal left. Sealed owners are bounded: one more closes the one nobody is
// in and none of whose sessions is in a read, ending its idle sessions, so
// no client that stops reading holds a place; while every one of them is
// in a read the open waits, and is granted once the read ends. Without
// what its caller holds the segment to be it is not found, and with
// something else it is refused and leaves no owner behind.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> sealed_on_demand(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_open_sealed = 1;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto first = segments::logical_origin().value();
          std::optional<sealed_segment_expectation> kept_a, kept_b;
          {
              const auto target = take(
                co_await drive.lifecycle(
                  table.create(creation(spec, 1), work)));
              for (const std::uint64_t logical : {100U, 101U})
                  co_await append_one<Clock>(
                    append, target, logical, 1, budget, work, drive, timer);
              const auto sealed = co_await drive.lifecycle(table.seal(a));
              take(sealed.failure.outcome());
              kept_a = table.expectation(a);
              require(
                table.life(a) == segment_life::sealed && kept_a
                  && kept_a->extent == *sealed.extent
                  && kept_a->publication.boundary == sealed.boundary
                  && table.sessions(a) == 0 && table.open_sealed() == 1,
                "a sealed segment does not say what it was published as");
          }
          {
              const auto target = take(
                co_await drive.lifecycle(
                  table.create(creation(spec, 2), work)));
              co_await append_one<Clock>(
                append, target, 100, 2, budget, work, drive, timer);
              const auto sealed = co_await drive.lifecycle(table.seal(b));
              take(sealed.failure.outcome());
              kept_b = table.expectation(b);
              // The one nothing used made room for it.
              require(
                kept_b && !table.life(a)
                  && table.life(b) == segment_life::sealed
                  && table.open_sealed() == 1 && table.size() == 1,
                "the sealed owners were not kept to their bound");
          }
          std::optional<segment_reader> reader;
          runtime::first_failure failed;
          try {
              const auto unknown = co_await drive.lifecycle(
                table.open_session(a, sight(first + 64), budget, work));
              auto other = *kept_a;
              other.extent = kept_b->extent;
              const auto refused = co_await drive.lifecycle(
                table.open_session(a, sight(first + 64), budget, work, &other));
              require(
                !unknown && unknown.error().code() == errc::not_found
                  && !refused && refused.error().code() == errc::wrong_context
                  && !table.life(a) && table.size() == 0,
                "a sealed segment was opened without what its caller holds "
                "it to be, or a refused open left an owner");

              reader.emplace(take(
                co_await drive.lifecycle(table.open_session(
                  a, sight(first + 64), budget, work, &*kept_a))));
              const auto whole = co_await read_all(*reader, first, drive);
              require(
                begins(whole, {100, 101})
                  && whole.stop == segment_read_stop::end_of_segment
                  && table.life(a) == segment_life::sealed
                  && table.sessions(a) == 1 && table.open_sealed() == 1,
                "a sealed segment was not read through an owner made for "
                "its reader");
              // Its only session is idle: one more open takes its place at
              // once, and the idle session's next read is closed.
              std::optional<segment_reader> on_b{take(
                co_await drive.lifecycle(table.open_session(
                  b, sight(first + 64), budget, work, &*kept_b)))};
              const auto revoked = co_await read_all(*reader, first, drive);
              require(
                !table.life(a) && table.life(b) == segment_life::sealed
                  && table.open_sealed() == 1 && reader->revoked()
                  && ended(revoked),
                "an owner whose sessions were idle was not let go for an "
                "open, or its session read on");
              reader.reset();
              // Its session is in a read: the next open waits, nothing is
              // let go meanwhile, and the open is granted by letting it go
              // once the read has ended.
              seastar::abort_source asking;
              auto pending = on_b->read(
                {{model::range_logical_end{first}, std::nullopt},
                 byte_count{1_MiB},
                 true},
                asking);
              auto waiting = table.open_session(
                a, sight(first + 64), budget, work, &*kept_a);
              using access = segment_table_test_access;
              // Checked once the read and the open are done: what they use
              // is held until then.
              const bool held = access::room_waiters(table) == 1
                                && !waiting.available()
                                && table.life(b) == segment_life::sealed
                                && !table.life(a);
              auto granted = co_await drive.lifecycle(std::move(waiting));
              const bool read_first = pending.available();
              const auto single = co_await drive.lifecycle(std::move(pending));
              require(
                held,
                "an open took the place of an owner whose session was in a "
                "read");
              reader.emplace(take(std::move(granted)));
              require(
                read_first,
                "an open was granted before the read that held its place "
                "ended");
              const auto whole_again = co_await read_all(*reader, first, drive);
              require(
                begins(single, {100})
                  && single.stop == segment_read_stop::end_of_segment
                  && on_b->revoked() && !table.life(b)
                  && table.life(a) == segment_life::sealed
                  && begins(whole_again, {100, 101})
                  && access::room_waiters(table) == 0
                  && table.open_sealed() == 1,
                "a read in flight was cut short, or the waiting open did not "
                "take the place it ended");
              on_b.reset();
          } catch (...) {
              failed.observe(std::current_exception());
          }
          reader.reset();
          take(failed.outcome());
      });
}

// The transitions of one segment run one at a time and each asks again when
// its turn comes. A seal publishes the completed facts of the batches the
// segment's appends published, which nobody supplied. A segment that is told
// failed takes no seal and no new session, the session it had reads on, and
// its owner closes while the append owner still runs. No more writable
// segments are created than may be: one more waits, and is created once a
// seal closes a writer. A table that closes refuses everything.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> one_transition_at_a_time(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_writable = 2;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto first = segments::logical_origin().value();
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          const auto other = take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work)));
          // A creation that runs beside appends has its own work account.
          seastar::abort_source never;
          codec::cooperative_work apart{codec::limits::defaults(), never};
          auto third = table.create(creation(spec, 3), apart);
          using access = segment_table_test_access;
          // Checked once the creation is done: it uses `apart` until then.
          const bool bounded_now = !third.available() && table.size() == 2
                                   && access::waiters(
                                        table, access::bound::writable)
                                        == 1;
          // Two appends, then sealed: its summary has their facts, one page
          // of them, with nothing supplied.
          static_cast<void>(appends::durable(
            co_await appends::settle(
              append.append(
                target,
                co_await appends::request(
                  appends::child_wire(100), budget, work),
                work),
              drive)));
          co_await append_one<Clock>(
            append, target, 101, 1, budget, work, drive, timer);
          const auto sealed = co_await drive.lifecycle(table.seal(a));
          const bool published = sealed.retry
                                 && sealed.retry->pages().value() == 1
                                 && table.life(a) == segment_life::sealed;
          // The seal closed its writer: the creation that waited goes on.
          static_cast<void>(take(co_await drive.lifecycle(std::move(third))));
          take(sealed.failure.outcome());
          require(
            bounded_now, "more writable segments were created than may be");
          require(
            published,
            "a seal did not publish the facts of its segment's appends");
          require(
            table.life(appends::context(3)) == segment_life::writable
              && access::waiters(table, access::bound::writable) == 0,
            "a creation that waited was not made once a seal freed a place");

          // The other segment is told failed.
          co_await append_one<Clock>(
            append, other, 100, 2, budget, work, drive, timer);
          std::optional<segment_reader> reader;
          runtime::first_failure failed;
          try {
              reader.emplace(take(
                co_await drive.lifecycle(
                  table.open_session(b, sight(first + 64), budget, work))));
              runtime::first_failure why;
              why.observe(detail::path_error(errc::io_failure));
              table.fail(b, why);
              // A sealed segment is not failed by being told so.
              table.fail(a, why);
              const auto refused = co_await drive.lifecycle(table.seal(b));
              const auto shut = co_await drive.lifecycle(
                table.open_session(b, sight(first + 64), budget, work));
              const auto read = co_await read_all(*reader, first, drive);
              require(
                table.life(b) == segment_life::failed && !table.target(b)
                  && table.failure(b).failed()
                  && table.life(a) == segment_life::sealed
                  && refused.failure.error()
                  && refused.failure.error()->code() == errc::io_failure
                  && !shut && shut.error().code() == errc::closed,
                "a failed segment was sealed or opened to a new session");
              require(
                begins(read, {100}) && !reader->revoked(),
                "the session of a segment that failed did not read on");
              // Its owner closes while the append owner runs: the
              // attachment drains and lets go.
              take(co_await drive.lifecycle(table.close_segment(b)));
              require(
                !table.life(b) && reader->revoked() && table.size() == 2,
                "a failed segment's owner did not close");
          } catch (...) {
              failed.observe(std::current_exception());
          }
          reader.reset();
          take(failed.outcome());

          // A closing table refuses everything.
          take(co_await drive.lifecycle(table.close()));
          const auto created = co_await drive.lifecycle(
            table.create(creation(spec, 3), work));
          const auto unsealed = co_await drive.lifecycle(table.seal(a));
          require(
            table.size() == 0 && !created
              && created.error().code() == errc::closed
              && unsealed.failure.failed(),
            "a closed table took a request");
      });
}

// What is left of a segment is what its next request finds. A segment says
// how many bytes of blocks it still takes after the footer that follows them
// and the root its seal writes: a block of exactly that size is taken, and
// with nothing left the next request is refused before any effect and stays
// refused. Whoever owns the segments is told why once, however often the
// refusal repeats, and once more for a device that is reported; a segment
// that is sealed is told of no more. Nothing is rolled: the full segment
// stays writable until it is sealed by request.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> roll_reported(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    told heard;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          take(table.report_rolls(
            runtime::deadlines_handle{timer.deadlines()}, heard.sink()));
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto size = segment_roll_reasons{segment_roll_reason::size};
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          const auto whole = take(table.left(a));
          require(
            whole.bytes.value() != 0 && whole.blocks != 0 && !whole.deadline,
            "an empty segment does not say what is left of it, or has an "
            "age");
          const auto written = co_await appends::settle(
            append.append(
              target,
              co_await appends::request(appends::child_wire(100), budget, work),
              work),
            drive);
          const auto& receipt = appends::durable(written);
          const auto block = receipt.block.records.bytes().size().value();
          require(
            receipt.boundary.footer().has_value(),
            "a durable group has no footer");
          const auto footer = receipt.boundary.footer()->size().value();
          const auto less = take(table.left(a));
          require(
            block != 0 && footer != 0
              && whole.bytes.value() - less.bytes.value() == block + footer
              && less.blocks == whole.blocks - 1 && less.deadline,
            "what is left did not shrink by the group that was taken, or "
            "an appended segment has no age");

          // The smallest segment: a block of exactly what is left of it is
          // taken, and then nothing is.
          auto small = creation(spec, 2);
          small.descriptor.maximum_data_bytes = byte_count{
            4 * small.descriptor.alignment.bytes().value()};
          const auto tight = take(
            co_await drive.lifecycle(table.create(small, work)));
          const auto room = take(table.left(b)).bytes.value();
          require(room != 0, "the smallest segment takes no block");
          static_cast<void>(appends::durable(
            co_await appends::settle(
              append.append(
                tight,
                co_await appends::request(
                  sized_wire(100, room, 2), budget, work, appends::large_width),
                work),
              drive)));
          co_await appends::covered<Clock>(append, drive, timer);
          const auto none = take(table.left(b));
          require(
            none.bytes.value() == 0 && none.blocks == 0 && none.deadline,
            "a full segment says something is left of it");
          const auto first = co_await refused_one(
            append, tight, 101, 2, budget, work, drive);
          require(
            first.capacity == segment_capacity_decision::roll_required
              && !first.failure.failed(),
            "a request a full segment has no room for was not refused as "
            "roll-required");
          require(
            co_await eventually<Clock>(
              drive, timer, [&] { return !heard.reports.empty(); }),
            "nobody was told that a segment is full");
          const auto again = co_await refused_one(
            append, tight, 101, 2, budget, work, drive);
          co_await pass<Clock>(drive, timer, 3);
          require(
            again.capacity == segment_capacity_decision::roll_required
              && heard.reports.size() == 1 && heard.reports[0].segment == b
              && heard.reports[0].reasons == size
              && table.life(b) == segment_life::writable && table.target(b),
            "a full segment was told of twice or for another reason, or "
            "was rolled");

          // Its device is reported: each writable segment on it is told,
          // once.
          table.tell_device(spec.owner.device());
          table.tell_device(spec.owner.device());
          require(
            co_await eventually<Clock>(
              drive, timer, [&] { return heard.reports.size() >= 3; }),
            "the segments of a reported device were not told of");
          table.tell_device(spec.owner.device());
          co_await pass<Clock>(drive, timer, 3);
          require(
            heard.reports.size() == 3
              && heard.count(a, segment_roll_reason::device) == 1
              && heard.count(b, segment_roll_reason::device) == 1
              && heard.count(b, segment_roll_reason::size) == 1,
            "a reported device was told of twice for a segment");

          // Sealed by request: nothing more is told of it or said of its
          // room.
          const auto sealed = co_await drive.lifecycle(table.seal(b));
          take(sealed.failure.outcome());
          table.tell_device(spec.owner.device());
          co_await pass<Clock>(drive, timer, 3);
          const auto shut = table.left(b);
          const auto unknown = table.left(appends::context(3));
          require(
            heard.reports.size() == 3 && !shut
              && shut.error().code() == errc::closed && !unknown
              && unknown.error().code() == errc::not_found,
            "a sealed segment was told of, or says what is left of it");
      });
}

// What a table's segments left unsealed hold is counted from what their
// writers write, and the largest of those that take appends is told
// restart_bound once they pass the table's target, when it holds at least
// the floor: a segment below the floor is never told, a told one is told
// only once they have passed the target, is told once and counts as told,
// and its bytes leave the count at its seal; a closed one's leave with it.
// The floor is scaled down to 96 KiB through the test access and the target
// set to 160 KiB, so that a tell at the floor alone would come with the
// third 32 KiB block, about 30 KiB short of the target.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> restart_bound_reported(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    told heard;
    auto config = configuration();
    constexpr std::uint64_t floor = 96_KiB;
    constexpr std::uint64_t target = 160_KiB;
    constexpr std::size_t block = 32_KiB;
    config.unsealed_target = byte_count{target};
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      config,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          segment_table_test_access::scale_restart_floor(
            table, byte_count{floor});
          take(table.report_rolls(
            runtime::deadlines_handle{timer.deadlines()}, heard.sink()));
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto bound = segment_roll_reason::restart_bound;
          const auto to_a = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          const auto to_b = take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work)));
          const auto appended =
            [&](
              const local_append_target& to,
              std::uint64_t logical,
              std::uint64_t generation) -> seastar::future<> {
              static_cast<void>(appends::durable(
                co_await appends::settle(
                  append.append(
                    to,
                    co_await appends::request(
                      sized_wire(logical, block, generation),
                      budget,
                      work,
                      appends::large_width),
                    work),
                  drive)));
          };
          co_await appended(to_b, 100, 2);
          const auto small = segment_table_test_access::unsealed_total(table);
          require(
            small >= block && small < floor
              && segment_table_test_access::unsealed_untold(table) == small,
            "a segment's written bytes were not counted as untold");
          std::uint64_t at_tell = 0, next_a = 100;
          for (std::uint64_t k = 0; k != 16 && heard.count(a, bound) == 0;
               ++k) {
              const auto before = segment_table_test_access::unsealed_untold(
                table);
              co_await appended(to_a, next_a++, 1);
              co_await pass<Clock>(drive, timer, 3);
              require(
                before <= target,
                "the untold bytes passed the target with nothing told");
              at_tell = segment_table_test_access::unsealed_total(table)
                        - small;
          }
          require(
            heard.count(a, bound) == 1 && heard.count(b, bound) == 0
              && at_tell >= floor
              && segment_table_test_access::unsealed_untold(table) == small
              && segment_table_test_access::unsealed_total(table)
                   == small + at_tell,
            "the largest segment past the target was not told once, or the "
            "one below the floor was, or a told one counts as untold");
          // What was untold when it was told: both segments' bytes.
          require(
            small + at_tell > target,
            "a segment was told before the untold bytes passed the target");
          // Told once: what it takes later counts as told.
          co_await appended(to_a, next_a, 1);
          co_await appended(to_b, 101, 2);
          co_await pass<Clock>(drive, timer, 3);
          const auto later = segment_table_test_access::unsealed_total(table);
          require(
            heard.count(a, bound) == 1 && heard.count(b, bound) == 0
              && segment_table_test_access::unsealed_untold(table) < floor
              && later > small + at_tell,
            "a segment was told twice, or a small one was told");
          const auto b_bytes = segment_table_test_access::unsealed_untold(
            table);
          take((co_await drive.lifecycle(table.seal(a))).failure.outcome());
          require(
            segment_table_test_access::unsealed_total(table) == b_bytes
              && segment_table_test_access::unsealed_untold(table) == b_bytes,
            "a sealed segment's bytes stayed counted");
          take(co_await drive.lifecycle(table.close_segment(b)));
          require(
            segment_table_test_access::unsealed_total(table) == 0
              && segment_table_test_access::unsealed_untold(table) == 0,
            "a closed segment's bytes stayed counted");
      });
}

// An idle segment whose lifetime ends is told to whoever owns the segments,
// once, and is not sealed. A lifetime runs from the segment's first accepted
// group on the monotonic clock: an empty segment has none. The lifetimes are
// waited for in the order they end, whatever order they began in, so a
// segment with a short one is told while an older segment's long one still
// runs. A request to a segment past its lifetime is refused and nothing is
// told again; a segment sealed before its lifetime ends is never told.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> age_reported(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    told heard;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          take(table.report_rolls(
            runtime::deadlines_handle{timer.deadlines()}, heard.sink()));
          {
              const auto twice = table.report_rolls(
                runtime::deadlines_handle{timer.deadlines()}, heard.sink());
              require(
                !twice && twice.error().code() == errc::wrong_context,
                "a table took a second receiver of its reports");
          }
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto d = appends::context(3);
          const auto age = segment_roll_reason::age;
          // The older segment's lifetime is long and begins first.
          const auto old = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          require(
            !take(table.left(a)).deadline && table.aging() == 0,
            "an empty segment has an age");
          co_await append_one<Clock>(
            append, old, 100, 1, budget, work, drive, timer);
          const auto late = take(table.left(a)).deadline;
          auto brief = creation(spec, 2);
          brief.descriptor.maximum_lifetime = runtime::monotonic_duration{
            150'000'000};
          const auto young = take(
            co_await drive.lifecycle(table.create(brief, work)));
          require(
            late && table.aging() == 1 && !take(table.left(b)).deadline,
            "a lifetime did not begin at the first accepted group");
          co_await append_one<Clock>(
            append, young, 100, 2, budget, work, drive, timer);
          const auto soon = take(table.left(b)).deadline;
          require(
            soon && *soon < *late && table.aging() == 2
              && (heard.count(b, age) == 0 || Clock::now() >= *soon),
            "a segment was told of before its lifetime ended");
          require(
            co_await eventually<Clock>(
              drive, timer, [&] { return heard.count(b, age) != 0; }),
            "nobody was told that an idle segment's lifetime ended");
          require(
            Clock::now() >= *soon && heard.reports.size() == 1
              && heard.reports[0].segment == b
              && heard.reports[0].reasons == segment_roll_reasons{age}
              && table.life(b) == segment_life::writable && table.target(b)
              && table.aging() == 1,
            "an idle segment past its lifetime was told of early, twice or "
            "with another, or was sealed");
          // Told, not sealed: a request to it is refused for its age, and
          // that is not told again.
          const auto expired = co_await refused_one(
            append, young, 101, 2, budget, work, drive);
          co_await pass<Clock>(drive, timer, 3);
          require(
            expired.capacity == segment_capacity_decision::roll_required
              && !expired.failure.failed() && heard.reports.size() == 1,
            "a segment past its lifetime took a request, or was told of "
            "twice");
          take((co_await drive.lifecycle(table.seal(b))).failure.outcome());

          // Sealed before its lifetime ends: never told.
          auto passing = creation(spec, 3);
          passing.descriptor.maximum_lifetime = runtime::monotonic_duration{
            200'000'000};
          const auto third = take(
            co_await drive.lifecycle(table.create(passing, work)));
          co_await append_one<Clock>(
            append, third, 100, 3, budget, work, drive, timer);
          const auto ends = take(table.left(d)).deadline;
          require(
            ends && table.aging() == 2,
            "a third segment's lifetime did not begin");
          constexpr runtime::monotonic_duration margin{50'000'000};
          const bool early = Clock::now().checked_add(margin).value() < *ends;
          auto sealing = table.seal(d);
          take(
            (co_await drive.lifecycle(std::move(sealing))).failure.outcome());
          const auto past = ends->checked_add(margin).value();
          require(
            table.aging() == 1
              && co_await eventually<Clock>(
                drive, timer, [&] { return Clock::now() >= past; }),
            "a sealed segment kept its place among the lifetimes, or its "
            "lifetime never passed");
          require(
            (!early || heard.count(d, age) == 0) && heard.count(a, age) == 0
              && table.aging() == 1 && table.life(a) == segment_life::writable,
            "a segment sealed before its lifetime ended was told of, or "
            "one whose lifetime runs was");
      });
}

// A timer that cannot sleep further than a WAL group waits: a sleep to a
// deadline more than 2 ms away fails at once, as a timer that cannot sleep
// that long fails. The shard's deadlines are its timer's.
template<runtime::monotonic_clock Clock, typename Timer>
class short_sleeps final {
public:
    explicit short_sleeps(Timer& timer) noexcept
      : timer_(&timer) {}
    [[nodiscard]] seastar::future<runtime::result<void>> sleep_until(
      runtime::monotonic_time deadline, seastar::abort_source& abort) {
        const auto horizon = Clock::now().checked_add(
          runtime::monotonic_duration{2'000'000});
        if (!horizon || deadline > *horizon)
            return seastar::make_ready_future<runtime::result<void>>(
              runtime::failure(
                runtime::operation_error{
                  errc::out_of_range, runtime::operation_kind::timer}));
        return timer_->sleep_until(deadline, abort);
    }
    void request_abort() noexcept { timer_->request_abort(); }
    [[nodiscard]] seastar::future<runtime::result<void>> stop() {
        return seastar::make_ready_future<runtime::result<void>>();
    }
    [[nodiscard]] auto& deadlines() const noexcept {
        return timer_->deadlines();
    }

private:
    Timer* timer_;
};

// Lifetimes are told without a sleep: with a timer that cannot sleep to any
// lifetime's end, an idle segment is still told at its deadline, once, and
// one sealed first never is.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> lifetimes_told_without_sleeps(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    told heard;
    short_sleeps<Clock, Timer> failing{timer};
    // When each segment's age was told, as the table told it.
    std::optional<runtime::monotonic_time> told_a, told_b;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      failing,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto age = segment_roll_reason::age;
          take(table.report_rolls(
            runtime::deadlines_handle{failing.deadlines()},
            [&,
             sink = heard.sink()](const segment_roll_report& report) noexcept {
                if (report.reasons.has(age)) {
                    if (report.segment == a && !told_a) told_a = Clock::now();
                    if (report.segment == b && !told_b) told_b = Clock::now();
                }
                sink(report);
            }));
          auto brief = creation(spec, 1);
          brief.descriptor.maximum_lifetime = runtime::monotonic_duration{
            150'000'000};
          const auto first = take(
            co_await drive.lifecycle(table.create(brief, work)));
          co_await append_one<Clock>(
            append, first, 100, 1, budget, work, drive, timer);
          auto longer = creation(spec, 2);
          longer.descriptor.maximum_lifetime = runtime::monotonic_duration{
            2'000'000'000};
          const auto second = take(
            co_await drive.lifecycle(table.create(longer, work)));
          co_await append_one<Clock>(
            append, second, 100, 2, budget, work, drive, timer);
          // The first may already be told, on a host slower than its
          // lifetime: never before its end.
          const auto ends = take(table.left(a)).deadline;
          const auto later = take(table.left(b)).deadline;
          require(
            ends && later && table.aging() + heard.count(a, age) == 2
              && heard.count(b, age) == 0 && (!told_a || *told_a >= *ends),
            "a lifetime did not begin, or was told before it ended");
          require(
            co_await eventually<Clock>(
              drive, timer, [&] { return heard.count(a, age) != 0; }),
            "an idle segment's lifetime was not told with a timer that cannot "
            "sleep to it");
          require(
            told_a && *told_a >= *ends && heard.count(a, age) == 1
              && (!told_b || *told_b >= *later),
            "a lifetime was told early or twice");
          constexpr runtime::monotonic_duration margin{50'000'000};
          const bool early = Clock::now().checked_add(margin).value() < *later;
          take((co_await drive.lifecycle(table.seal(b))).failure.outcome());
          const auto past = later->checked_add(margin).value();
          require(
            table.aging() == 0
              && co_await eventually<Clock>(
                drive, timer, [&] { return Clock::now() >= past; }),
            "a sealed segment kept its lifetime, or its lifetime never "
            "passed");
          require(
            (!early || heard.count(b, age) == 0) && heard.count(a, age) == 1,
            "a segment sealed before its lifetime ended was told of");
      });
}

// Lifetimes past the deadlines' top level, 300 s and an hour: each is told
// once its deadline has passed and within a tick of it, never before, though
// it was parked and placed again on the way. The clock is virtual: the
// simulated environment runs each hour in its events.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> lifetimes_beyond_the_top_level(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    told heard;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          take(table.report_rolls(
            runtime::deadlines_handle{timer.deadlines()}, heard.sink()));
          const auto age = segment_roll_reason::age;
          std::vector<runtime::monotonic_time> deadlines;
          for (const std::uint64_t seconds : {300U, 3600U}) {
              const auto generation = deadlines.size() + 1;
              auto made = creation(spec, generation);
              made.descriptor.maximum_lifetime = runtime::monotonic_duration{
                seconds * 1'000'000'000};
              const auto target = take(
                co_await drive.lifecycle(table.create(made, work)));
              co_await append_one<Clock>(
                append, target, 100, generation, budget, work, drive, timer);
              deadlines.push_back(
                *take(table.left(appends::context(generation))).deadline);
          }
          constexpr runtime::monotonic_duration tick{1'000'000};
          for (std::size_t index = 0; index != deadlines.size(); ++index) {
              const auto segment = appends::context(index + 1);
              co_await appends::probe(
                drive,
                timer,
                runtime::monotonic_time{
                  deadlines[index].nanoseconds() - tick.nanoseconds()});
              require(
                heard.count(segment, age) == 0,
                "a lifetime past the top level was told before it ended");
              co_await appends::probe(
                drive, timer, deadlines[index].checked_add(tick).value());
              require(
                heard.count(segment, age) == 1
                  && table.aging() == deadlines.size() - index - 1,
                "a lifetime past the top level was not told within a tick "
                "of its end");
          }
      });
}

// Creating a segment and sealing one are apart. A successor is created while
// its predecessor takes appends, and both then take them; a predecessor is
// sealed by request while its successor takes appends, and the next segment
// is created meanwhile. Creations in progress are bounded apart from the
// writable segments and count among them: one more waits, in arrival order,
// and is made once a place frees, leaving nothing while it waits. A segment
// that was never used is sealed like any other, and its place among the
// writable is free again.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> created_ahead(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_writable = 2;
    bounded.maximum_creations = 1;
    {
        auto none = bounded;
        none.maximum_creations = 0;
        auto many = bounded;
        many.maximum_creations = maximum_concurrent_creations + 1;
        many.maximum_writable = maximum_concurrent_creations + 1;
        auto more = bounded;
        more.maximum_creations = bounded.maximum_writable + 1;
        const auto demand = bounded.handle_demand(4);
        auto crowd = bounded;
        crowd.maximum_writable = 64;
        require(
          bounded.validate() && !none.validate() && !many.validate()
            && !more.validate() && demand.segments == 2 && demand.creating == 1
            && demand.reserved == 4
            && validate_segment_handles(
              budget, creation(spec, 1).writer, bounded.handle_demand())
            && !validate_segment_handles(
              budget, creation(spec, 1).writer, crowd.handle_demand()),
          "the bound on creations is not checked, or a table's segments "
          "are not counted against their handle credits");
    }
    // A creation that runs beside appends has its own work account, which
    // is here until the table has closed.
    seastar::abort_source never;
    codec::cooperative_work apart{codec::limits::defaults(), never};
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto c = appends::context(3);
          using access = segment_table_test_access;
          // One creation at a time here: the second waits while the first
          // runs, leaving nothing, and is made once the first is.
          auto first = table.create(creation(spec, 1), work);
          const auto begun = table.life(a);
          const bool attached = table.target(a).has_value();
          const auto unsized = table.left(a);
          auto crowded = table.create(creation(spec, 2), apart);
          require(
            begun == segment_life::creating && !attached && !unsized
              && unsized.error().code() == errc::closed && !crowded.available()
              && !table.life(b)
              && access::waiters(table, access::bound::creations) == 1,
            "a segment in creation is appended to, or a creation over the "
            "bound was begun");
          const auto old = take(co_await drive.lifecycle(std::move(first)));

          // The successor is made while its predecessor takes appends.
          co_await append_one<Clock>(
            append, old, 100, 1, budget, work, drive, timer);
          const auto next = take(co_await drive.lifecycle(std::move(crowded)));
          co_await append_one<Clock>(
            append, next, 100, 2, budget, work, drive, timer);
          co_await append_one<Clock>(
            append, old, 101, 1, budget, work, drive, timer);
          // As many writable as may be: the next creation waits for a seal.
          auto following = table.create(creation(spec, 3), apart);
          require(
            table.target(a) == std::optional{old}
              && table.target(b) == std::optional{next}
              && !following.available() && table.size() == 2
              && access::waiters(table, access::bound::writable) == 1,
            "a segment and its successor do not both take appends, or "
            "more segments are writable than may be");

          // The predecessor is sealed by request while its successor takes
          // appends; then the next one is created while that one does.
          auto sealing = table.seal(a);
          co_await append_one<Clock>(
            append, next, 101, 2, budget, work, drive, timer);
          take(
            (co_await drive.lifecycle(std::move(sealing))).failure.outcome());
          co_await append_one<Clock>(
            append, next, 102, 2, budget, work, drive, timer);
          const auto unused = take(
            co_await drive.lifecycle(std::move(following)));
          require(
            table.life(a) == segment_life::sealed
              && table.life(b) == segment_life::writable
              && table.target(c) == std::optional{unused}
              && !take(table.left(c)).deadline,
            "a seal or a creation held the other, or an unused segment "
            "has an age");

          // Never used, and sealed like any other.
          const auto sealed = co_await drive.lifecycle(table.seal(c));
          take(sealed.failure.outcome());
          const auto fourth = co_await drive.lifecycle(
            table.create(creation(spec, 4), work));
          require(
            sealed.extent && !sealed.index && sealed.retry
              && sealed.retry->pages().value() == 0
              && table.life(c) == segment_life::sealed && !table.target(c)
              && fourth && table.size() == 4,
            "an unused segment was not sealed whole, or its place among "
            "the writable was not free again");
      });
}

// A prepared segment's activation meets the open of its data file refused
// with `detail`, a failure of its device (the caller's environment refuses
// it). The activation fails, and so does the segment: it is not prepared
// again on a device that failed, and its failure is told once, as the
// segment's on that device, so that whoever keeps the device table sets the
// device aside. `found` is asked with the segment's data file before the
// activation, and says whether the run sets its next open to fail.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> activation_fails_device(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Found found,
  runtime::file_failure_detail detail) {
    std::vector<local_storage_failure> heard;
    heard.reserve(4);
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto&, auto& work) -> seastar::future<> {
          const auto b = appends::context(2);
          table.report_failures(
            [&heard](const local_storage_failure& failure) noexcept {
                // Reserved, so that nothing here throws.
                if (heard.size() != heard.capacity()) heard.push_back(failure);
            });
          take(
            co_await drive.lifecycle(table.prepare(creation(spec, 2), work)));
          const auto paths = take(local_paths::make(spec.root));
          const bool armed = found(take(paths.segment_file(
            0, {b.segment(), b.generation()}, local_segment_file::data)));
          const auto activated = co_await drive.lifecycle(table.activate(
            b, {.logical_origin = model::range_logical_end{500}}, work));
          if (!armed) {
              static_cast<void>(take(activated));
              require(heard.empty(), "an activation told a failure");
              co_return;
          }
          require(
            !activated && runtime::file_detail(activated.error()) == detail
              && table.life(b) == segment_life::failed,
            "an activation that failed for its device left the segment "
            "prepared");
          require(
            heard.size() == 1 && heard[0].path == local_storage_path::segment
              && heard[0].segment == b && heard[0].device == spec.owner.device()
              && heard[0].failure.error()
              && runtime::file_detail(*heard[0].failure.error()) == detail,
            "an activation that failed for its device was not told once, as "
            "its segment's failure on that device");
      });
}

// A segment is prepared ahead of the request that activates it: its files
// are made and closed again, and it holds nothing of the budget, takes no
// append and opens no session. Prepared segments are bounded apart from the
// writable ones: one more waits, and is prepared once an activation frees a
// place. Activation opens one at the origin its owner gives, writing and
// syncing nothing, and appends flow at once; while as many are writable as
// may be it waits and stays prepared until a seal closes a writer, and one
// that is not prepared is not activated. Two prepared at once and activated
// at different origins each begin at their own.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Mutations = store_contract::uncounted_mutations>
seastar::future<> prepared_ahead(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Mutations mutations = {}) {
    auto bounded = configuration();
    bounded.maximum_writable = 2;
    bounded.maximum_prepared = 2;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto c = appends::context(3);
          const auto paths = take(local_paths::make(spec.root));
          const auto data = take(paths.segment_file(
            0, {b.segment(), b.generation()}, local_segment_file::data));
          const auto old = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          const auto before = budget.snapshot();
          take(
            co_await drive.lifecycle(table.prepare(creation(spec, 2), work)));
          take(
            co_await drive.lifecycle(table.prepare(creation(spec, 3), work)));
          const auto held = budget.snapshot();
          require(
            table.life(b) == segment_life::prepared
              && table.life(c) == segment_life::prepared && !table.target(b)
              && !table.target(c) && held.bytes == before.bytes
              && held.tasks == before.tasks && held.handles == before.handles,
            "a prepared segment holds the budget or is attached");
          {
              const auto shut = co_await drive.lifecycle(
                table.open_session(b, sight(600), budget, work));
              const auto again = co_await drive.lifecycle(table.activate(
                a, {.logical_origin = model::range_logical_end{500}}, work));
              require(
                !shut && shut.error().code() == errc::closed && !again
                  && again.error().code() == errc::closed,
                "a prepared segment opened a session, or a writable one was "
                "activated");
          }
          co_await append_one<Clock>(
            append, old, 100, 1, budget, work, drive, timer);
          const auto made = co_await store_contract::read_all_bytes(
            files, data, drive);
          const auto quiet = mutations();
          const auto first = take(
            co_await drive.lifecycle(table.activate(
              b, {.logical_origin = model::range_logical_end{500}}, work)));
          // Where the backend counts them: nothing written or synced
          // anywhere, the files only opened.
          require(
            table.life(b) == segment_life::writable
              && table.target(b) == std::optional{first} && mutations() == quiet
              && (co_await store_contract::read_all_bytes(files, data, drive))
                   == made,
            "an activation wrote to or synced the store");
          // Work of their own, beside appends.
          seastar::abort_source never;
          codec::cooperative_work apart{codec::limits::defaults(), never};
          codec::cooperative_work aside{codec::limits::defaults(), never};
          using access = segment_table_test_access;
          // The activation freed its place among the prepared; one more
          // than may be prepared then waits.
          take(
            co_await drive.lifecycle(table.prepare(creation(spec, 4), work)));
          auto over = table.prepare(creation(spec, 5), apart);
          // As many writable as may be: the activation waits, prepared.
          auto waiting = table.activate(
            c, {.logical_origin = model::range_logical_end{900}}, aside);
          // Checked once both are done: they use `apart` and `aside` until
          // then.
          const bool bounded_now
            = !over.available() && !waiting.available()
              && access::waiters(table, access::bound::prepared) == 1
              && access::waiters(table, access::bound::writable) == 1
              && !table.life(appends::context(5))
              && table.life(c) == segment_life::prepared;
          co_await append_one<Clock>(
            append, first, 500, 2, budget, work, drive, timer);
          // A seal closes a writer: the activation goes on, and once it
          // is done its place among the prepared lets the preparation on.
          const auto sealed = co_await drive.lifecycle(table.seal(a));
          auto activated = co_await drive.lifecycle(std::move(waiting));
          const auto prepared = co_await drive.lifecycle(std::move(over));
          take(sealed.failure.outcome());
          require(bounded_now, "more were prepared, or activated, than may be");
          const auto second = take(std::move(activated));
          take(prepared);
          require(
            table.life(c) == segment_life::writable
              && table.life(appends::context(5)) == segment_life::prepared,
            "an activation or a preparation that waited was not done once "
            "a place freed");
          co_await append_one<Clock>(
            append, second, 900, 3, budget, work, drive, timer);
          for (const auto& [of, origin] :
               {std::pair{b, std::uint64_t{500}},
                std::pair{c, std::uint64_t{900}}}) {
              auto session = take(
                co_await drive.lifecycle(
                  table.open_session(of, sight(origin + 64), budget, work)));
              const auto read = co_await read_all(session, origin, drive);
              require(
                begins(read, {origin}),
                "an activated segment did not begin at its own origin");
          }
      });
}

// Every seal runs in a seal slot whose grants the table reserved when it
// was made: one more seal than there are slots waits for a slot and
// completes, and none fails for want of the budget.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> sealed_in_slots(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr std::uint64_t segments = 5;
    auto slots = configuration();
    slots.maximum_seals = segments - 1;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      slots,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          for (std::uint64_t generation = 1; generation <= segments;
               ++generation) {
              const auto target = take(
                co_await drive.lifecycle(
                  table.create(creation(spec, generation), work)));
              co_await append_one<Clock>(
                append, target, 100, generation, budget, work, drive, timer);
          }
          std::vector<seastar::future<segment_sealed>> sealing;
          sealing.reserve(segments);
          for (std::uint64_t generation = 1; generation <= segments;
               ++generation)
              sealing.push_back(table.seal(appends::context(generation)));
          for (std::uint64_t generation = 1; generation <= segments;
               ++generation) {
              const auto sealed = co_await drive.lifecycle(
                std::move(sealing[generation - 1]));
              take(sealed.failure.outcome());
              require(
                sealed.extent && sealed.retry
                  && table.life(appends::context(generation))
                       == segment_life::sealed,
                "a seal beyond the slots failed or did not complete");
          }
      });
}

// An idle writable segment holds what every other does: its writer's
// instance, path, queue chunks, handle credits, lifetime token and
// completion reserve, its index's first chunk, its runs and its
// attachment, and of the handle credits only its writer's. Nothing it holds
// grows with the segments open beside it, and under the native allocator it
// is at most 128 KiB, also for a segment of 1 GiB, whose index may hold the
// most anchors: its first chunk is one page. One at the writer's defaults, with
// a zero-written window it extends, holds the same memory and one more
// credit, its synchronized handle's: the zero chunk and its staging are
// taken by each extension and let go after it. A group of 1 MiB is charged
// its staging and returns it: once it is durable the segment costs what it
// did after its first, small group.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> idle_cost(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    // Every portion is placed in its segment, the 1 MiB group's too.
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          constexpr std::uint64_t segments = 4;
          const auto first = segments::logical_origin().value();
          static_cast<void>(take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work))));
          const auto idle = budget.snapshot();
          workload_budget_snapshot each;
          for (std::uint64_t generation = 2; generation <= segments;
               ++generation) {
              static_cast<void>(take(
                co_await drive.lifecycle(
                  table.create(creation(spec, generation), work))));
              const auto now = budget.snapshot();
              const auto added = generation - 1;
              if (added == 1)
                  each = {
                    now.tasks - idle.tasks,
                    now.bytes - idle.bytes,
                    now.handles - idle.handles};
              require(
                each.handles == segment_writer_handles(creation(spec, 1).writer)
                  && now.tasks == idle.tasks + added * each.tasks
                  && now.bytes == idle.bytes + added * each.bytes
                  && now.handles == idle.handles + added * each.handles,
                "an idle segment's cost grew with the segments beside it, or "
                "it holds more handle credits than its writer's");
          }
          // The target is the native allocator's; the system allocator's
          // model prices every allocation above it.
          if (bytes::testing::native_charge_profile) {
              auto large = creation(spec, segments + 2);
              large.descriptor.maximum_data_bytes = byte_count{1_GiB};
              const auto before = budget.snapshot();
              static_cast<void>(
                take(co_await drive.lifecycle(table.create(large, work))));
              const auto after = budget.snapshot();
              require(
                each.bytes <= 128_KiB && after.bytes - before.bytes <= 128_KiB,
                "an idle segment costs more than its 128 KiB target");
          }
          auto defaults = creation(spec, segments + 1);
          defaults.writer = segments::with_defaults();
          const auto before = budget.snapshot();
          const auto target = take(
            co_await drive.lifecycle(table.create(defaults, work)));
          // Its window's first extension has run, and let go of its zeros.
          co_await pass<Clock>(drive, timer, 10);
          const auto extended = budget.snapshot();
          require(
            extended.bytes == before.bytes + each.bytes
              && extended.tasks == before.tasks + each.tasks
              && extended.handles == before.handles + each.handles + 1,
            "an idle segment at the writer's defaults held its window's zero "
            "chunk, or more than one segment more does");
          // A segment that took a group holds more than an idle one: what
          // its first group leaves is the measure of the next one.
          co_await append_one<Clock>(
            append, target, first, segments + 1, budget, work, drive, timer);
          // What its first group's background work holds is let go: no
          // window extension is in flight, and the budget is the same over
          // five steps running. An extension holds its zero chunk steady
          // until its write ends.
          workload_budget_snapshot written = budget.snapshot();
          std::uint32_t steady = 0;
          require(
            co_await eventually<Clock>(
              drive,
              timer,
              [&] {
                  const auto now = budget.snapshot();
                  steady = now.bytes == written.bytes
                               && now.tasks == written.tasks
                               && now.handles == written.handles
                               && segment_table_test_access::extensions(table)
                                    == 0
                             ? steady + 1
                             : 0;
                  written = now;
                  return steady >= 5;
              }),
            "a segment's first group's background work did not end");
          static_cast<void>(appends::durable(
            co_await appends::settle(
              append.append(
                target,
                co_await appends::large_request(
                  appends::valued_wire(first + 1, 1_MiB - 1_KiB, segments + 1),
                  budget,
                  work),
                work),
              drive)));
          co_await appends::covered<Clock>(append, drive, timer);
          // What the group's background work holds goes when it ends,
          // the extension it may start included.
          const bool returned = co_await eventually<Clock>(drive, timer, [&] {
              const auto after = budget.snapshot();
              return after.bytes == written.bytes
                     && after.tasks == written.tasks
                     && after.handles == written.handles;
          });
          if (!returned) {
              const auto after = budget.snapshot();
              std::printf(
                "idle cost: before the 1 MiB group %" PRIu64 " bytes, %" PRIu64
                " tasks, %" PRIu64 " handles; after %" PRIu64 ", %" PRIu64
                ", %" PRIu64 "\n",
                written.bytes,
                written.tasks,
                written.handles,
                after.bytes,
                after.tasks,
                after.handles);
          }
          require(returned, "a 1 MiB group's staging was not returned with it");
      },
      {.placed_below = byte_count{0}});
}

// A watched device's operations in flight are kept in start order by the
// file system that owns them. An operation is in flight from the call that
// admits it until it ends: its start is a read meanwhile, and is what the
// device's stamp holds for a thread that is no shard's. An idle device has
// neither.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> device_watched(
  Backend& files,
  Owner&,
  const local_device_spec& spec,
  workload_budget&,
  Driver drive,
  Timer&) {
    // The file system writes through the stamp until it is destroyed, which
    // is after this case has returned: the stamp is the process's, as the
    // stamps a broker watches with are.
    static std::atomic<std::uint64_t> stamp{0};
    const runtime::file_flight_watch watching{
      []() noexcept { return Clock::now(); }, &stamp};
    take(files.watch_device(spec.root, watching));
    {
        const auto twice = files.watch_device(spec.root, watching);
        require(
          !twice && twice.error().code() == errc::already_exists
            && !files.oldest_operation(spec.root)
            && stamp.load() == runtime::no_file_operation_in_flight,
          "a device was watched twice, or an idle one has an operation in "
          "flight");
    }
    const auto path = take(
      runtime::file_path::make(spec.root.value() + "/watched"));
    auto file = take(
      co_await drive.lifecycle(files.open(
        path,
        {.access = runtime::file_access::read_write,
         .create = true,
         .truncate = true})));
    runtime::first_failure failed;
    try {
        require(
          !files.oldest_operation(spec.root)
            && stamp.load() == runtime::no_file_operation_in_flight,
          "an open that ended is still in flight");
        const std::string bytes(4096, 'k');
        auto data = take(
          kwaque::bytes::fragmented_buffer::copy_of(
            std::span<const char>{bytes}));
        const auto began = Clock::now();
        auto writing = file.write(runtime::file_position{}, std::move(data));
        const auto oldest = files.oldest_operation(spec.root);
        const auto shown = stamp.load();
        const auto written = co_await drive.lifecycle(std::move(writing));
        require(
          oldest && *oldest == began && shown == began.nanoseconds(),
          "an admitted write is not its device's oldest operation in "
          "flight, or its start is not what the stamp holds");
        take(written);
        require(
          !files.oldest_operation(spec.root)
            && stamp.load() == runtime::no_file_operation_in_flight,
          "a write that ended is still in flight");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    try {
        failed.observe(co_await drive.lifecycle(file.close()));
    } catch (...) {
        failed.observe(std::current_exception());
    }
    take(failed.outcome());
}

// A new segment goes where the shard's device table places it, and only
// while the shard's share of the filesystem covers the segment's whole
// bound. With no sample no share is trusted; with too little the creation
// is refused for space and leaves nothing. A placed segment's bound is
// taken from the share at once, and what the shard still owes shrinks as a
// segment is written and ends when it is sealed. A device that fails takes
// its writable segments with it, their owner is told, they take no more
// appends, and what is sealed there stays.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> placed_by_share(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    using table_type = segment_table<Backend, Owner, Clock>;
    told heard;
    table_type* watched = nullptr;
    std::vector<device_report> changed;
    changed.reserve(8);
    const std::array devices{spec};
    const auto placement = take(
      device_table::make(
        devices, {}, [&](const device_report& report) noexcept {
            if (changed.size() != changed.capacity()) changed.push_back(report);
            if (watched) watched->device_changed(report);
        }));
    const auto device = spec.owner.device();
    const auto hand = [&](std::uint64_t share) {
        std::array<device_pool_share, device_table::maximum_devices> shares{};
        shares[0] = {true, false, byte_count{share}};
        placement->sampled(shares, Clock::now());
    };
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          watched = &table;
          take(table.report_rolls(
            runtime::deadlines_handle{timer.deadlines()}, heard.sink()));
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto unnamed = [&](std::uint64_t generation) {
              auto made = creation(spec, generation);
              made.device.reset();
              return made;
          };
          const auto bound = take(
                               table_type::writer_type::disk_bound(
                                 unnamed(1).descriptor, unnamed(1).writer))
                               .value();
          require(
            bound > unnamed(1).descriptor.maximum_data_bytes.value(),
            "a segment's bound does not hold its extent and its retry "
            "bundle");
          {
              // No sample yet: no share is trusted.
              const auto early = co_await drive.lifecycle(
                table.create(unnamed(1), work));
              hand(bound - 1);
              const auto tight = co_await drive.lifecycle(
                table.create(unnamed(1), work));
              require(
                !early && early.error().code() == errc::unavailable && !tight
                  && tight.error().code() == errc::resource_exhausted
                  && table.size() == 0 && placement->writable(device) == 0,
                "a segment was created with no share to hold it, or a "
                "refused creation left something");
          }
          hand(2 * bound + 1);
          const auto first = take(
            co_await drive.lifecycle(table.create(unnamed(1), work)));
          require(
            table.life(a) == segment_life::writable
              && placement->writable(device) == 1
              && placement->share(device).value() == bound + 1,
            "a placed segment's bound was not taken from the share");
          const auto second = take(
            co_await drive.lifecycle(table.create(unnamed(2), work)));
          const auto third = co_await drive.lifecycle(
            table.create(unnamed(3), work));
          const auto owed = table.owed()[0].value();
          require(
            placement->writable(device) == 2
              && placement->share(device).value() == 1 && !third
              && third.error().code() == errc::resource_exhausted
              && table.size() == 2 && owed < 2 * bound
              && owed >= 2 * bound - 128_KiB,
            "the shard promised more than its share, or does not owe what "
            "its segments may still write");
          // What is owed shrinks as a segment is written, and ends when it
          // is sealed.
          co_await append_one<Clock>(
            append, first, 100, 1, budget, work, drive, timer);
          const auto less = table.owed()[0].value();
          take((co_await drive.lifecycle(table.seal(a))).failure.outcome());
          const auto one = table.owed()[0].value();
          require(
            less < owed && one < bound && one >= bound - 64_KiB
              && placement->writable(device) == 1,
            "what a shard owes did not follow what its segments wrote, or "
            "a sealed segment still counts");
          // A segment made with a zero-written window already takes the
          // window on its device: it owes its bound less the window.
          {
              hand(2 * bound + 1);
              constexpr std::uint64_t window = 1_MiB;
              auto windowed = unnamed(4);
              windowed.writer.preallocation_bytes = byte_count{window};
              static_cast<void>(
                take(co_await drive.lifecycle(table.create(windowed, work))));
              const auto both = table.owed()[0].value();
              require(
                both > one && both - one < bound - window
                  && both - one >= bound - window - 64_KiB,
                "a zero-written window was not counted as already taken");
          }

          // The device fails: its writable segment fails, and its owner
          // is told why.
          placement->failed(
            device,
            runtime::make_file_error(
              errc::io_failure, runtime::file_failure_detail::device_io));
          require(
            co_await eventually<Clock>(
              drive,
              timer,
              [&] { return heard.count(b, segment_roll_reason::device) != 0; }),
            "the owner of a failed device's segment was not told");
          const auto after = co_await drive.lifecycle(
            table.create(unnamed(3), work));
          require(
            changed.size() == 1 && changed[0].state == device_state::failed
              && changed[0].cause == device_failure::io_error
              && table.life(b) == segment_life::failed && !table.target(b)
              && table.failure(b).error()
              && table.failure(b).error()->code() == errc::io_failure
              && table.life(a) == segment_life::sealed
              && placement->writable(device) == 0 && !after
              && after.error().code() == errc::unavailable
              && heard.count(b, segment_roll_reason::device) == 1
              && heard.count(a, segment_roll_reason::device) == 0,
            "a failed device kept a writable segment or took a new one, or "
            "what is sealed on it was touched");
          // The segment that failed with its device takes no more appends,
          // though its own writer has not failed.
          static_cast<void>(
            co_await refused_one(append, second, 100, 2, budget, work, drive));
      },
      {.placement = placement.get()});
}

// What the shard knows of a segment for a retention walk, and whether an
// authorization to remove it names what the shard holds. A sealed segment
// nothing reads may go and says what it holds; one with a session, and one
// that is still appended to, may not. An authorization is accepted only
// for the extent a sealed segment was published as, and never while the
// segment is attached. A sealed segment the table has let go is known by
// what its caller holds it to be, as it is for a reader. Nothing is
// removed by any of it.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> kept_until_authorized(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto c = appends::context(3);
          const auto first = segments::logical_origin().value();
          const auto old = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, old, logical, 1, budget, work, drive, timer);
          const auto sealed = co_await drive.lifecycle(table.seal(a));
          take(sealed.failure.outcome());
          const auto kept = table.expectation(a);
          const auto young = take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work)));
          co_await append_one<Clock>(
            append, young, 100, 2, budget, work, drive, timer);
          require(
            sealed.extent && kept && kept->extent == *sealed.extent,
            "a sealed segment does not say what it was published as");
          const deletion_authorization exact{a, *sealed.extent};
          auto altered = *sealed.extent;
          altered.file_end = runtime::file_position{
            altered.file_end.value() + 1};
          {
              const auto whole = table.retained(a);
              const auto open = table.retained(b);
              const auto absent = table.retained(c);
              require(
                whole.need == retention_need::none
                  && whole.bytes.value() == sealed.extent->file_end.value()
                  && open.need == retention_need::unsealed
                  && open.bytes.value() != 0
                  && absent.need == retention_need::unknown,
                "the shard does not say what it holds of a segment, or "
                "whether it still needs it");
              require(
                table.check_deletion(exact) == authorization_verdict::authorized
                  && table.check_deletion({a, std::nullopt})
                       == authorization_verdict::sealed_here
                  && table.check_deletion({a, altered})
                       == authorization_verdict::wrong_identity
                  && table.check_deletion({b, std::nullopt})
                       == authorization_verdict::attached
                  && table.check_deletion({b, *sealed.extent})
                       == authorization_verdict::attached
                  && table.check_deletion({c, std::nullopt})
                       == authorization_verdict::unknown,
                "an authorization was accepted for what the shard does "
                "not hold, or for a segment that is still attached");
              // The walk over both: the sealed one may go, and it stops
              // at the one that is still appended to.
              const std::array supplied{
                retention_segment{
                  a, model::range_logical_end{first + 2}, std::nullopt},
                retention_segment{
                  b, model::range_logical_end{first + 3}, std::nullopt}};
              const std::array local{whole, open};
              const auto walked = select_retention(
                {supplied,
                 std::nullopt,
                 byte_count{},
                 model::range_logical_end{first + 64}},
                local);
              require(
                walked.count == 1 && walked.bytes == whole.bytes
                  && walked.stop == retention_stop::needed
                  && walked.need == retention_need::unsealed
                  && table.life(a) == segment_life::sealed
                  && table.life(b) == segment_life::writable,
                "a walk selected a segment that is appended to, or "
                "changed something");
          }
          std::optional<segment_reader> reader;
          runtime::first_failure failed;
          try {
              reader.emplace(take(
                co_await drive.lifecycle(
                  table.open_session(a, sight(first + 64), budget, work))));
              require(
                table.retained(a).need == retention_need::read
                  && table.check_deletion(exact)
                       == authorization_verdict::authorized,
                "a segment with a session is not needed here, or a reader "
                "decides what its owner authorized");
          } catch (...) {
              failed.observe(std::current_exception());
          }
          reader.reset();
          take(failed.outcome());
          require(
            table.retained(a).need == retention_need::none,
            "a segment whose session ended is still needed");
          // Let go by the table, it is known by what its caller holds.
          take(co_await drive.lifecycle(table.close_segment(a)));
          const auto cold = table.retained(a, &*kept);
          require(
            !table.life(a) && table.retained(a).need == retention_need::unknown
              && cold.need == retention_need::none
              && cold.bytes.value() == sealed.extent->file_end.value()
              && table.retained(c, &*kept).need == retention_need::unknown
              && table.check_deletion(exact) == authorization_verdict::unknown
              && table.check_deletion(exact, &*kept)
                   == authorization_verdict::authorized
              && table.check_deletion({a, altered}, &*kept)
                   == authorization_verdict::wrong_identity
              && table.check_deletion({c, *sealed.extent}, &*kept)
                   == authorization_verdict::unknown
              && !table.life(a),
            "a sealed segment the table let go is not known by what its "
            "caller holds it to be, or checking it made an owner");
      });
}

// A sealed segment is removed when its owner of segments authorizes exactly
// what the shard holds, and for nothing else. From that request on it takes
// no session, and the one it had is ended: its next read is refused, and
// what it was given stays its holder's. The directory takes its deleting
// name, its files go and then the directory, and the table lets its owner
// go: nothing is left under either name. The same request made again, for a
// segment the table has no owner for, finds it under neither name on any
// device and says again that it is gone, with or without what its caller
// holds it to be.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> removed_when_authorized(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto first = segments::logical_origin().value();
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          const auto sealed = co_await drive.lifecycle(table.seal(a));
          take(sealed.failure.outcome());
          const auto kept = table.expectation(a);
          require(
            sealed.extent && kept,
            "a sealed segment does not say what it was published as");
          const deletion_authorization exact{a, *sealed.extent};
          auto altered = *sealed.extent;
          altered.file_end = runtime::file_position{
            altered.file_end.value() + 1};
          const auto paths = take(local_paths::make(spec.root));
          const local_segment_name name{a.segment(), a.generation()};
          const auto live = take(paths.segment(0, name));
          const auto marked = take(paths.deleting(0, name));
          const auto there = [&](const runtime::file_path& path) {
              return drive.lifecycle(files.exists(path));
          };

          std::optional<segment_reader> reader;
          std::optional<segment_read> early;
          runtime::first_failure failed;
          try {
              reader.emplace(take(
                co_await drive.lifecycle(
                  table.open_session(a, sight(first + 64), budget, work))));
              early.emplace(
                co_await read_from(
                  *reader,
                  {model::range_logical_end{first}, std::nullopt},
                  byte_count{1},
                  drive));
              require(
                begins(*early, {100}) && table.sessions(a) == 1,
                "a sealed segment's session was not given its first batch");

              // Nothing but what the shard holds removes it.
              const auto wrong = co_await drive.lifecycle(
                table.remove({a, altered}));
              const auto unsealed = co_await drive.lifecycle(
                table.remove({a, std::nullopt}));
              require(
                wrong.verdict == authorization_verdict::wrong_identity
                  && !wrong.gone
                  && unsealed.verdict == authorization_verdict::sealed_here
                  && !unsealed.gone && table.life(a) == segment_life::sealed
                  && !reader->revoked() && take(co_await there(live))
                  && !take(co_await there(marked)),
                "a segment was touched for an authorization that does not "
                "name what the shard holds");

              const auto gone = co_await drive.lifecycle(table.remove(exact));
              take(gone.failure.outcome());
              require(
                gone.verdict == authorization_verdict::authorized && gone.gone
                  && !gone.settling && gone.removed >= 3 && gone.foreign == 0
                  && !gone.debt.failed() && !table.life(a),
                "an authorized removal did not take the segment away, or "
                "left its owner in the table");
              require(
                !take(co_await there(live)) && !take(co_await there(marked)),
                "a removed segment left a name behind");
              // Its reader was ended, and keeps what it was given.
              const auto after = co_await read_all(*reader, first, drive);
              require(
                reader->revoked() && ended(after) && begins(*early, {100})
                  && early->batches.front().bytes.size().value() != 0,
                "a removed segment's session reads on, or lost what it "
                "had returned");
          } catch (...) {
              failed.observe(std::current_exception());
          }
          early.reset();
          reader.reset();
          take(failed.outcome());

          const auto again = co_await drive.lifecycle(
            table.remove(exact, &*kept));
          const auto bare = co_await drive.lifecycle(table.remove(exact));
          require(
            again.verdict == authorization_verdict::repeated && again.gone
              && again.removed == 0 && !again.failure.failed()
              && bare.verdict == authorization_verdict::repeated && bare.gone
              && bare.removed == 0 && !bare.failure.failed() && !table.life(a),
            "a removal asked for again did not find the segment gone, or "
            "left an owner for it");
      });
}

// A removed segment's data file is kept as a spare of its device while the
// device is healthy and the spares, with it, stay within the shard's share:
// it moves under the spare directory, its bytes unchanged. The next prepare
// there makes its data file of the oldest spare: the device table takes
// nothing for its files then, its activation places its bound less what
// the spare held, and its appends overwrite what the spare holds without
// growing the file. A device with no room left keeps no more spares than
// creations at once take, the oldest going first, and a removal there
// unlinks the file.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Watch = store_contract::unwatched_writes>
seastar::future<> recycled_on_removal(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Watch watch = {}) {
    using table_type = segment_table<Backend, Owner, Clock>;
    table_type* watched = nullptr;
    const std::array devices{spec};
    const auto placement = take(
      device_table::make(
        devices, {}, [&](const device_report& report) noexcept {
            if (watched) watched->device_changed(report);
        }));
    const auto device = spec.owner.device();
    const auto hand = [&](std::uint64_t share) {
        std::array<device_pool_share, device_table::maximum_devices> shares{};
        shares[0] = {true, false, byte_count{share}};
        placement->sampled(shares, Clock::now());
    };
    // A fresh sample of the share as it stands: the device stays healthy.
    const auto refresh = [&] { hand(placement->share(device).value()); };
    auto config = configuration();
    config.maximum_creations = 1;
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      config,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          watched = &table;
          const auto unnamed = [&](std::uint64_t generation) {
              auto made = creation(spec, generation);
              made.device.reset();
              return made;
          };
          const auto bound = take(
                               table_type::writer_type::disk_bound(
                                 unnamed(1).descriptor, unnamed(1).writer))
                               .value();
          hand(8 * bound);
          const auto paths = take(local_paths::make(spec.root));
          const auto data = [&](std::uint64_t generation) {
              const auto of = appends::context(generation);
              return take(paths.segment_file(
                0, {of.segment(), of.generation()}, local_segment_file::data));
          };
          const auto spare = [&](std::uint64_t generation) {
              const auto of = appends::context(generation);
              return take(paths.spare(
                0, local_segment_name{of.segment(), of.generation()}));
          };
          const auto there = [&](const runtime::file_path& path) {
              return drive.lifecycle(files.exists(path));
          };
          const auto sealed = [&](std::uint64_t generation)
            -> seastar::future<deletion_authorization> {
              const auto of = appends::context(generation);
              const auto answer = co_await drive.lifecycle(table.seal(of));
              take(answer.failure.outcome());
              require(
                answer.extent.has_value(),
                "a sealed segment does not say what it was published as");
              co_return deletion_authorization{of, *answer.extent};
          };
          const auto made_and_sealed =
            [&](std::uint64_t generation, std::uint64_t requests = 1)
            -> seastar::future<deletion_authorization> {
              refresh();
              const auto target = take(
                co_await drive.lifecycle(
                  table.create(unnamed(generation), work)));
              for (std::uint64_t i = 0; i != requests; ++i)
                  co_await append_one<Clock>(
                    append,
                    target,
                    100 + i,
                    generation,
                    budget,
                    work,
                    drive,
                    timer);
              co_return co_await sealed(generation);
          };
          const auto removed =
            [&](deletion_authorization asked) -> seastar::future<> {
              refresh();
              const auto gone = co_await drive.lifecycle(table.remove(asked));
              take(gone.failure.outcome());
              require(
                gone.gone && gone.recycled == 1 && gone.removed >= 3
                  && !table.life(asked.segment),
                "an authorized removal did not take the segment away, or did "
                "not count its data file kept as a spare");
          };

          // Every segment is made before any is removed: a creation takes
          // a spare as a prepare does. Two removed while the device is
          // healthy: each data file stays, as a spare. The first wrote three
          // groups, so its later ones outlast what one group overwrites.
          const auto first = co_await made_and_sealed(1, 3);
          const auto third = co_await made_and_sealed(3);
          const auto last = co_await made_and_sealed(4);
          const auto kept = co_await store_contract::read_all_bytes(
            files, data(1), drive);
          co_await removed(first);
          co_await removed(third);
          require(
            table.spares(device) == 2
              && (co_await store_contract::read_all_bytes(
                   files, spare(1), drive))
                   == kept
              && take(co_await there(spare(3)))
              && !take(co_await there(data(1)))
              && !take(co_await there(data(3))),
            "a removed segment's data file was not kept as a spare, or "
            "changed");

          // The next prepare takes the oldest, and takes no space for it.
          refresh();
          const auto before = placement->share(device);
          take(co_await drive.lifecycle(table.prepare(unnamed(2), work)));
          const auto made = co_await store_contract::read_all_bytes(
            files, data(2), drive);
          require(
            table.life(appends::context(2)) == segment_life::prepared
              && table.spares(device) == 1 && !take(co_await there(spare(1)))
              && take(co_await there(spare(3))) && made.size() == kept.size()
              && made.substr(0, 8192) != kept.substr(0, 8192)
              && made.substr(8192) == kept.substr(8192)
              && placement->share(device) == before,
            "a prepare did not make its data file of the oldest spare, or "
            "took space for it");
          // Its activation places what the spare did not hold, and its
          // append overwrites what the spare holds.
          refresh();
          const auto placed = placement->share(device).value();
          const auto held = kept.size() / 8192 * 8192;
          const auto target = take(
            co_await drive.lifecycle(table.activate(
              appends::context(2),
              {.logical_origin = segments::logical_origin()},
              work)));
          require(
            placement->share(device).value() == placed - (bound - held),
            "an activation placed more than what the spare did not hold");
          watch.watch(data(2), kept.size());
          co_await append_one<Clock>(
            append, target, 100, 2, budget, work, drive, timer);
          const auto appended = co_await store_contract::read_all_bytes(
            files, data(2), drive);
          // Where the backend sees its writes: each lies within what the
          // spare held, an overwrite of blocks written already.
          require(
            appended.size() == kept.size() && watch.beyond().value_or(0) == 0,
            "an append to a segment made of a spare grew its file");
          {
              // Its file still holds the earlier segment's later groups past
              // its own, and a session reads its one batch and nothing of
              // them.
              auto session = take(
                co_await drive.lifecycle(table.open_session(
                  appends::context(2),
                  sight(segments::logical_origin().value() + 64),
                  budget,
                  work)));
              const auto read = co_await read_all(
                session, segments::logical_origin().value(), drive);
              const auto stale = 2 * 8192;
              require(
                begins(read, {100})
                  && read.stop == segment_read_stop::short_of_visibility
                  && !table.failure(appends::context(2)).failed()
                  && appended.substr(stale, 8192) == kept.substr(stale, 8192)
                  && appended.substr(8192, 8192) != kept.substr(8192, 8192),
                "a session on a segment made of a spare read past what it "
                "wrote, or the spare held nothing of its earlier life there");
          }
          co_await removed(co_await sealed(2));
          require(
            table.spares(device) == 2 && take(co_await there(spare(2))),
            "a removal did not keep its data file as a spare");

          // With no room left the oldest spares go, down to what creations
          // at once take, and a removal keeps none.
          hand(0);
          require(
            co_await eventually<Clock>(
              drive, timer, [&] { return table.spares(device) == 1; }),
            "a device with no room left kept more spares than creations at "
            "once take");
          require(
            !take(co_await there(spare(3))) && take(co_await there(spare(2))),
            "the spares that went were not the oldest");
          const auto gone = co_await drive.lifecycle(table.remove(last));
          take(gone.failure.outcome());
          require(
            gone.gone && gone.recycled == 0 && table.spares(device) == 1
              && !take(co_await there(spare(4)))
              && !take(co_await there(data(4))),
            "a removal on a device with no room left kept its data file");
          watched = nullptr;
      },
      {.placement = placement.get()});
}

// One data file made into a hundred segments in turn, each removed and
// kept as a spare for the next, each writing a random number of requests
// of random sizes over what the ones before it left. Each time restart's
// walks find exactly its own blocks, its last footer the boundary and no
// damage proven, and a session reads exactly its own batches: nothing an
// earlier segment wrote is ever read as this one's.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> recycled_hundred_times(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    using table_type = segment_table<Backend, Owner, Clock>;
    table_type* watched = nullptr;
    const std::array devices{spec};
    const auto placement = take(
      device_table::make(
        devices, {}, [&](const device_report& report) noexcept {
            if (watched) watched->device_changed(report);
        }));
    const auto device = spec.owner.device();
    auto config = configuration();
    config.maximum_creations = 1;
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      config,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          watched = &table;
          const auto unnamed = [&](std::uint64_t generation) {
              auto made = creation(spec, generation);
              made.device.reset();
              return made;
          };
          const auto bound = take(
                               table_type::writer_type::disk_bound(
                                 unnamed(1).descriptor, unnamed(1).writer))
                               .value();
          // Room for every segment and its spare, sampled afresh before
          // each creation and removal: the device stays healthy.
          const auto refresh = [&] {
              std::array<device_pool_share, device_table::maximum_devices>
                shares{};
              shares[0] = {true, false, byte_count{8 * bound}};
              placement->sampled(shares, Clock::now());
          };
          const auto first = segments::logical_origin().value();
          // A seeded stream of the case's own: a failing round is the same
          // round each run.
          std::uint64_t state = 0x6b77'6171'7565'0286ULL;
          const auto random = [&state](std::uint64_t bound) {
              state += 0x9e37'79b9'7f4a'7c15ULL;
              auto z = state;
              z = (z ^ (z >> 30U)) * 0xbf58'476d'1ce4'e5b9ULL;
              z = (z ^ (z >> 27U)) * 0x94d0'49bb'1331'11ebULL;
              return (z ^ (z >> 31U)) % bound;
          };
          std::vector<segment_scan_contract::scanned> out;
          for (std::uint64_t generation = 1; generation <= 100; ++generation) {
              refresh();
              const auto made = unnamed(generation);
              const auto target = take(
                co_await drive.lifecycle(table.create(made, work)));
              require(
                table.spares(device) == 0,
                "a segment was not made of the spare the one before it left");
              const auto requests = 1 + random(8);
              for (std::uint64_t i = 0; i != requests; ++i)
                  static_cast<void>(appends::durable(
                    co_await appends::settle(
                      append.append(
                        target,
                        co_await appends::request(
                          sized_wire(
                            first + i, 512 + random(16384), generation),
                          budget,
                          work,
                          appends::large_width),
                        work),
                      drive)));
              co_await appends::covered<Clock>(append, drive, timer);

              const auto unit = made.descriptor.alignment.bytes().value();
              const segment_history_context history{
                made.descriptor.segment,
                made.descriptor.alignment,
                runtime::file_position{unit},
                made.logical_origin,
                made.descriptor.physical_origin};
              const auto walked = co_await segment_scan_contract::walk(
                files, owner, spec, budget, history, std::nullopt, out, drive);
              const auto proved = co_await segment_scan_contract::proving_walk(
                files, owner, spec, budget, std::nullopt, drive, history);
              const auto blocks = std::ranges::count_if(
                out, [](const auto& object) { return object.block; });
              require(
                walked.complete && walked.boundary
                  && static_cast<std::uint64_t>(blocks) == requests
                  && walked.suffix_blocks == 0
                  && walked.verdict != segment_scan_verdict::corrupt
                  && proved.verdict != segment_scan_verdict::corrupt
                  && proved.boundary
                  && proved.boundary->footer.position()
                       == walked.boundary->footer.position()
                  && proved.content_end == walked.content_end
                  && proved.proven_end <= walked.content_end,
                "a walk of a segment made of a spare read an earlier "
                "segment's bytes as its own");
              {
                  auto session = take(
                    co_await drive.lifecycle(table.open_session(
                      made.descriptor.segment,
                      sight(first + 64),
                      budget,
                      work)));
                  const auto read = co_await read_all(session, first, drive);
                  bool own = read.batches.size() == requests;
                  for (std::size_t i = 0; own && i != read.batches.size(); ++i)
                      own = read.batches[i].logical.begin().value()
                            == first + i;
                  require(
                    own && read.stop == segment_read_stop::short_of_visibility,
                    "a session on a segment made of a spare read other than "
                    "its own batches");
              }

              const auto answer = co_await drive.lifecycle(
                table.seal(made.descriptor.segment));
              take(answer.failure.outcome());
              require(
                answer.extent.has_value(),
                "a sealed segment does not say what it was published as");
              refresh();
              const auto gone = co_await drive.lifecycle(table.remove(
                deletion_authorization{
                  made.descriptor.segment, *answer.extent}));
              take(gone.failure.outcome());
              require(
                gone.gone && gone.recycled == 1 && table.spares(device) == 1,
                "a removed segment's data file was not kept as a spare");
          }
          watched = nullptr;
      },
      {.placement = placement.get()});
}

// A segment's failure is of the kind its cause makes it: its device's for
// an I/O error, a file system turned read-only, a device gone, permission
// refused or an I/O failure of no named cause; space for no space or no
// quota; its own for descriptors exhausted, a refusal before dispatch or
// memory refused; internal for anything no operation expects. Whatever the
// kind, it leaves the append owner once what it accepted settled, with its
// reported prefix, its newest durable footer and where the WAL then ended, and
// its writer lets go of its handles: the budget holds the handle credits it
// held before the segment was made.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> failure_kinds(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          struct cause final {
              runtime::first_failure why;
              segment_failure_kind kind;
          };
          const auto file = [](runtime::file_failure_detail detail) {
              runtime::first_failure why;
              why.observe(runtime::make_file_error(errc::io_failure, detail));
              return why;
          };
          const auto thrown = [](std::exception_ptr error) {
              runtime::first_failure why;
              why.observe(std::move(error));
              return why;
          };
          using detail_kind = runtime::file_failure_detail;
          const std::array causes{
            cause{file(detail_kind::device_io), segment_failure_kind::device},
            cause{file(detail_kind::read_only), segment_failure_kind::device},
            cause{file(detail_kind::device_gone), segment_failure_kind::device},
            cause{file(detail_kind::permission), segment_failure_kind::device},
            // An I/O failure whose cause the file layer could not name.
            cause{file(detail_kind::unknown), segment_failure_kind::device},
            cause{file(detail_kind::no_space), segment_failure_kind::space},
            cause{file(detail_kind::quota), segment_failure_kind::space},
            cause{
              file(detail_kind::descriptor_limit), segment_failure_kind::own},
            cause{
              file(detail_kind::admission_not_dispatched),
              segment_failure_kind::own},
            cause{
              thrown(std::make_exception_ptr(std::bad_alloc{})),
              segment_failure_kind::own},
            cause{
              thrown(std::make_exception_ptr(std::runtime_error{"unknown"})),
              segment_failure_kind::internal}};
          std::uint64_t generation = 0;
          for (const auto& [why, kind] : causes) {
              ++generation;
              const auto of = appends::context(generation);
              const auto before = budget.snapshot();
              const auto target = take(
                co_await drive.lifecycle(
                  table.create(creation(spec, generation), work)));
              co_await append_one<Clock>(
                append, target, 100, generation, budget, work, drive, timer);
              const auto told = table.fail(of, why);
              require(
                told == std::optional{kind}
                  && table.life(of) == segment_life::failed
                  && !table.target(of),
                "a segment's failure was not of the kind its cause makes it");
              require(
                co_await eventually<Clock>(
                  drive,
                  timer,
                  [&] {
                      const auto left = table.failed_boundary(of);
                      return left && left->released;
                  }),
                "a failed segment did not leave the append owner, or its "
                "writer kept its handles");
              const auto left = *table.failed_boundary(of);
              require(
                left.kind == kind && left.reported && left.durable && left.quiet
                  && budget.snapshot().handles == before.handles,
                "a released segment did not say what it left, or kept its "
                "handle credits");
          }
      });
}

// Waits until the failed segment `of` has left the append owner, or fails
// the case.
template<
  runtime::monotonic_clock Clock,
  typename Table,
  typename Driver,
  typename Timer>
seastar::future<> left_append_owner(
  Table& table, segment_context of, Driver drive, Timer& timer) {
    require(
      co_await eventually<Clock>(
        drive,
        timer,
        [&] {
            const auto left = table.failed_boundary(of);
            return left && left->released;
        }),
      "a failed segment did not leave the append owner");
}
// A segment that failed is sealed while the shard runs, at an end no higher
// than its reported prefix, once it has left the append owner: its layout
// below that end is proved against the WAL as a restart proves it, and the
// decision to seal it there is made durable first. A failure of its own is
// sealed at once, in a seal slot on handles of its own: the segment is
// sealed and reads to its end. A failure of its device is only decided,
// and the next start seals it. A segment that has not failed, and an end
// above what it reported, are refused.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> running_seal(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto first = segments::logical_origin().value();
          const auto left_at = [&](const segment_context& of)
            -> seastar::future<runtime::file_position> {
              co_await left_append_owner<Clock>(table, of, drive, timer);
              const auto left = *table.failed_boundary(of);
              require(
                left.reported.has_value(),
                "a failed segment that took appends reported nothing");
              co_return left.reported->covered.bytes().end();
          };
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          {
              const auto early = co_await drive.lifecycle(
                table.seal_failed(a, runtime::file_position{}, 1));
              require(
                early.failure.failed() && !early.decided && !early.sealed,
                "a segment that has not failed was sealed as failed");
          }
          runtime::first_failure memory;
          memory.observe(std::make_exception_ptr(std::bad_alloc{}));
          require(
            table.fail(a, memory) == std::optional{segment_failure_kind::own},
            "memory refused is not a failure of the segment's own");
          const auto end = co_await left_at(a);
          {
              const auto above = co_await drive.lifecycle(table.seal_failed(
                a, runtime::file_position{end.value() + 8192}, 1));
              require(
                above.failure.error()
                  && above.failure.error()->code() == errc::invalid_argument
                  && !above.decided,
                "an end above the reported prefix was taken");
          }
          const auto left = table.failed_boundary(a);
          require(left.has_value(), "a failed segment has no boundary");
          const auto quiet = left->quiet;
          const auto sealed = co_await drive.lifecycle(
            table.seal_failed(a, end, 1));
          take(sealed.failure.outcome());
          require(
            sealed.decided
              && sealed.decided->status == recovery_decision_status::created
              && sealed.sealed && sealed.expected
              && table.life(a) == segment_life::sealed,
            "a segment failed on its own was not sealed at its reported end");
          // Its index is the walk's that verified the extent, named in the
          // sealed publication: that walk was the only one.
          const auto& outcome = sealed.sealed->seal;
          require(
            outcome.index && outcome.times && outcome.leaf
              && sealed.expected->publication.roots.size() == 2
              && sealed.expected->publication.roots.front() == *outcome.index
              && segment_table_test_access::extent_walks(table) == 1
              && segment_table_test_access::index_publications(table) == 0,
            "a failure seal did not name the index its walk built, or "
            "walked more than once");
          // Its times are its sealed root's, and its leaf the blocks'.
          require(
            take(
              co_await opened_times(
                files, owner, spec, budget, drive, *sealed.expected))
                == *outcome.times
              && *outcome.leaf
                   == co_await walked_leaf(
                     files,
                     owner,
                     spec,
                     budget,
                     drive,
                     sealed.expected->history,
                     end),
            "a failure seal's times or leaf are not its blocks'");
          const auto kept = recoded(*sealed.expected);
          // Its restart mark: where the WAL ended when it left the append
          // owner, and no cut, with no checkpoint here.
          require(
            sealed.sealed->mark && quiet && sealed.sealed->mark->cut() == 0
              && sealed.sealed->mark->quiet() == quiet
              && segment_table_test_access::unpassed_marks(table) == 1,
            "a failure seal's outcome did not carry its restart mark");
          {
              auto session = take(
                co_await drive.lifecycle(
                  table.open_session(a, sight(first + 64), budget, work)));
              const auto read = co_await read_all(session, first, drive);
              require(
                begins(read, {100, 101})
                  && read.stop == segment_read_stop::end_of_segment,
                "a segment sealed while the shard runs does not read to its "
                "end");
          }
          // Opened again from its encoded expectation, it reads through the
          // index its seal named and walks nothing.
          take(co_await drive.lifecycle(table.close_segment(a)));
          {
              auto session = take(
                co_await drive.lifecycle(table.open_session(
                  a, sight(first + 64), budget, work, &kept)));
              const auto read = co_await read_all(session, first, drive);
              using access = segment_table_test_access;
              require(
                begins(read, {100, 101})
                  && read.stop == segment_read_stop::end_of_segment
                  && access::index_source(table, a)
                       == std::optional{sparse_index_source::published}
                  && segment_table_test_access::extent_walks(table) == 1
                  && segment_table_test_access::index_publications(table) == 0,
                "a failure-sealed segment opened again walked its extent");
          }

          // Its device failed: only the decision is made.
          const auto other = take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work)));
          co_await append_one<Clock>(
            append, other, 100, 2, budget, work, drive, timer);
          runtime::first_failure device;
          device.observe(
            runtime::make_file_error(
              errc::io_failure, runtime::file_failure_detail::device_io));
          static_cast<void>(table.fail(b, device));
          const auto decided = co_await drive.lifecycle(
            table.seal_failed(b, co_await left_at(b), 2));
          take(decided.failure.outcome());
          require(
            decided.decided
              && decided.decided->status == recovery_decision_status::created
              && !decided.sealed && !decided.expected
              && table.life(b) == segment_life::failed,
            "a segment whose device failed was written to, or its decision "
            "was not made");
      });
}

// A step's own failure, named.
inline void succeeded(const char* step, runtime::result<void> value) {
    if (!value)
        throw std::runtime_error(
          std::string{step} + ": " + value.error().render());
}
// Where a failed segment's reported prefix ends, once it has left the
// append owner.
template<
  runtime::monotonic_clock Clock,
  typename Table,
  typename Driver,
  typename Timer>
seastar::future<runtime::file_position>
released_end(Table& table, segment_context of, Driver drive, Timer& timer) {
    co_await left_append_owner<Clock>(table, of, drive, timer);
    const auto left = *table.failed_boundary(of);
    require(
      left.reported.has_value(),
      "a failed segment that took appends reported nothing");
    co_return left.reported->covered.bytes().end();
}
// The segment of `generation`, made, written once and failed with `why`,
// then sealed while the shard runs at its reported prefix once it has left
// the append owner.
template<
  runtime::monotonic_clock Clock,
  typename Table,
  typename Append,
  typename Driver,
  typename Timer>
seastar::future<segment_failed_seal> failure_sealed(
  Table& table,
  Append& append,
  const local_device_spec& spec,
  workload_budget& budget,
  codec::cooperative_work& work,
  Driver drive,
  Timer& timer,
  std::uint64_t generation,
  const runtime::first_failure& why) {
    const auto of = appends::context(generation);
    const auto target = take(
      co_await drive.lifecycle(table.create(creation(spec, generation), work)));
    co_await append_one<Clock>(
      append, target, 100, generation, budget, work, drive, timer);
    require(table.fail(of, why).has_value(), "a segment did not fail");
    const auto end = co_await released_end<Clock>(table, of, drive, timer);
    auto sealed = co_await drive.lifecycle(
      table.seal_failed(of, end, generation));
    succeeded("a failure seal", sealed.failure.outcome());
    co_return sealed;
}
// Three segments after `after`, each failed for its device and only
// decided: the first `room` are decided and their decisions' files stay,
// and the rest are refused for the log's room.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Table,
  typename Append,
  typename Driver,
  typename Timer>
seastar::future<> device_decisions(
  Backend& files,
  Table& table,
  Append& append,
  const local_device_spec& spec,
  workload_budget& budget,
  codec::cooperative_work& work,
  Driver drive,
  Timer& timer,
  std::uint64_t after,
  std::uint32_t room) {
    const auto paths = take(local_paths::make(spec.root));
    runtime::first_failure device;
    device.observe(
      runtime::make_file_error(
        errc::io_failure, runtime::file_failure_detail::device_io));
    std::vector<runtime::file_path> live;
    for (std::uint64_t generation = after + 1; generation <= after + 3;
         ++generation) {
        const auto of = appends::context(generation);
        const auto target = take(
          co_await drive.lifecycle(
            table.create(creation(spec, generation), work)));
        co_await append_one<Clock>(
          append, target, 100, generation, budget, work, drive, timer);
        static_cast<void>(table.fail(of, device));
        const auto end = co_await released_end<Clock>(table, of, drive, timer);
        const auto decided = co_await drive.lifecycle(
          table.seal_failed(of, end, generation));
        if (generation - after <= room) {
            succeeded("a device's decision", decided.failure.outcome());
            require(
              decided.decided
                && decided.decided->status == recovery_decision_status::created
                && !decided.sealed && table.life(of) == segment_life::failed,
              "a device failure's decision was not made");
            live.push_back(take(paths.sequence_file(
              0,
              local_sequence_file::decision,
              decided.decided->record.pin.sequence.value())));
        } else {
            require(
              !decided.decided && decided.failure.error()
                && decided.failure.error()->code() == errc::resource_exhausted,
              "a decision past the log's room was taken");
        }
    }
    for (const auto& path : live)
        require(
          take(co_await drive.lifecycle(files.exists(path))),
          "a decision not carried out was retired");
}

// A failed segment's seal retires its decision once its sealed publication
// is durable. With room for two decisions, `seals` segments in turn are each
// made, written, failed on their own and sealed while the shard runs: none
// is refused for room, each decision's file is gone once its seal returns,
// and a second seal of the sealed segment is refused by its state, though
// the log answers nothing for it any more; each is then removed. A segment
// whose device failed is only decided, and its decision stays: two of them
// fill the room, and a third is refused for it.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> failure_seals_collected(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::uint32_t seals) {
    auto config = configuration();
    config.maximum_creations = 1;
    const auto paths = take(local_paths::make(spec.root));
    const auto record_path = [&](const recovery_decision_pin& pin) {
        return take(paths.sequence_file(
          0, local_sequence_file::decision, pin.sequence.value()));
    };
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      config,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          runtime::first_failure memory;
          memory.observe(std::make_exception_ptr(std::bad_alloc{}));
          for (std::uint64_t generation = 1; generation <= seals;
               ++generation) {
              const auto of = appends::context(generation);
              const auto sealed = co_await failure_sealed<Clock>(
                table,
                append,
                spec,
                budget,
                work,
                drive,
                timer,
                generation,
                memory);
              require(
                sealed.decided
                  && sealed.decided->status == recovery_decision_status::created
                  && sealed.sealed && sealed.expected
                  && table.life(of) == segment_life::sealed,
                "a failure seal was refused, or did not seal");
              require(
                !take(
                  co_await drive.lifecycle(
                    files.exists(record_path(sealed.decided->record.pin)))),
                "a carried-out decision's file was not retired");
              // Its state refuses another seal, with no decision to ask.
              const auto end = sealed.decided->record.value.target_position;
              const auto again = co_await drive.lifecycle(
                table.seal_failed(of, end, generation));
              require(
                !again.decided && again.failure.error()
                  && again.failure.error()->code() == errc::wrong_context,
                "a sealed segment was sealed again");
              const auto gone = co_await drive.lifecycle(table.remove(
                deletion_authorization{of, sealed.expected->extent}));
              succeeded("a removal", gone.failure.outcome());
              require(gone.gone, "a failure-sealed segment was not removed");
          }
          // A device set aside is only decided: its decisions stay, and
          // fill the room.
          co_await device_decisions<Clock>(
            files, table, append, spec, budget, work, drive, timer, seals, 2);
      },
      {.decided = 2});
}

// As many failure seals as there are seal slots, asked at once: each takes
// its slot and its owner's turn, waits for the decision log's one
// operation in arrival order, and decides; none is refused for the log
// being busy, and each seals its segment.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> concurrent_seals_decide(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto config = configuration();
    config.maximum_creations = 1;
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      config,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          runtime::first_failure memory;
          memory.observe(std::make_exception_ptr(std::bad_alloc{}));
          const auto seals = config.maximum_seals;
          for (std::uint64_t generation = 1; generation <= seals;
               ++generation) {
              const auto target = take(
                co_await drive.lifecycle(
                  table.create(creation(spec, generation), work)));
              co_await append_one<Clock>(
                append, target, 100, generation, budget, work, drive, timer);
              require(
                table.fail(appends::context(generation), memory).has_value(),
                "a segment did not fail");
          }
          for (std::uint64_t generation = 1; generation <= seals; ++generation)
              co_await left_append_owner<Clock>(
                table, appends::context(generation), drive, timer);
          std::vector<seastar::future<segment_failed_seal>> asked;
          asked.reserve(seals);
          for (std::uint64_t generation = 1; generation <= seals;
               ++generation) {
              const auto of = appends::context(generation);
              asked.push_back(table.seal_failed(
                of,
                table.failed_boundary(of)->reported->covered.bytes().end(),
                generation));
          }
          for (std::uint64_t generation = 1; generation <= seals;
               ++generation) {
              const auto sealed = co_await drive.lifecycle(
                std::move(asked[generation - 1]));
              succeeded("a seal asked beside others", sealed.failure.outcome());
              require(
                sealed.decided
                  && sealed.decided->status == recovery_decision_status::created
                  && sealed.sealed
                  && table.life(appends::context(generation))
                       == segment_life::sealed,
                "a seal asked beside others did not decide and seal");
          }
      },
      {.decided = 4});
}

// A failed seal's decision whose unlink fails. A first run, `fails` false,
// only decides the seal of a segment whose device failed, and asks `find`
// about its decision's file, which the next run makes as the same object;
// that run fails the file's first unlink. There the segment fails on its
// own and is sealed all the same; its decision's file stays, its record
// still counts against the log's room of two, so one more decision fits
// and the next is refused for room, and the segment's removal retires it.
// find(path) is asked in the first run.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Find>
seastar::future<> failure_seal_unlink_failed(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Find find,
  bool fails) {
    auto config = configuration();
    config.maximum_creations = 1;
    const auto paths = take(local_paths::make(spec.root));
    const auto record_path = [&](const recovery_decision_pin& pin) {
        return take(paths.sequence_file(
          0, local_sequence_file::decision, pin.sequence.value()));
    };
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      config,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto of = appends::context(1);
          runtime::first_failure why;
          if (fails)
              why.observe(std::make_exception_ptr(std::bad_alloc{}));
          else
              why.observe(
                runtime::make_file_error(
                  errc::io_failure, runtime::file_failure_detail::device_io));
          const auto sealed = co_await failure_sealed<Clock>(
            table, append, spec, budget, work, drive, timer, 1, why);
          require(
            sealed.decided
              && sealed.decided->status == recovery_decision_status::created,
            "a failure seal made no decision");
          const auto record = record_path(sealed.decided->record.pin);
          if (!fails) {
              static_cast<void>(find(record));
              co_return;
          }
          require(
            sealed.sealed && sealed.expected
              && table.life(of) == segment_life::sealed
              && take(co_await drive.lifecycle(files.exists(record))),
            "a seal whose decision could not be unlinked failed, or the "
            "file went");
          co_await device_decisions<Clock>(
            files, table, append, spec, budget, work, drive, timer, 1, 1);
          const auto gone = co_await drive.lifecycle(
            table.remove(deletion_authorization{of, sealed.expected->extent}));
          succeeded("a removal", gone.failure.outcome());
          require(
            gone.gone && !take(co_await drive.lifecycle(files.exists(record))),
            "a removal did not retire the decision of its segment");
      },
      {.decided = 2});
}

// What a live seal reports of what it sealed: the times its sealed root
// carries and the content leaf of every batch its appends published, which
// is the leaf of the blocks on its device; an unused segment's times are
// zero and its leaf the start value. Its expectation, encoded and decoded,
// opens the segment as the seal's own does, and an index the seal named is
// never published again.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> seal_outcome_facts(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto first = segments::logical_origin().value();
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U, 102U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          const auto sealed = co_await drive.lifecycle(table.seal(a));
          take(sealed.failure.outcome());
          require(
            sealed.extent && sealed.expected && sealed.times && sealed.leaf
              && sealed.index,
            "a live seal did not report its times, its leaf or its index");
          const auto& expected = *sealed.expected;
          require(
            take(
              co_await opened_times(
                files, owner, spec, budget, drive, expected))
                == *sealed.times
              && sealed.times->first_append.unix_nanoseconds() != 0,
            "a seal's times are not its sealed root's");
          require(
            *sealed.leaf
                == co_await walked_leaf(
                  files,
                  owner,
                  spec,
                  budget,
                  drive,
                  expected.history,
                  expected.extent.coverage.bytes().end())
              && *sealed.leaf != segment_content_leaf{},
            "a live seal's leaf is not the leaf of the blocks it sealed");
          const auto kept = recoded(expected);
          take(co_await drive.lifecycle(table.close_segment(a)));
          {
              auto session = take(
                co_await drive.lifecycle(table.open_session(
                  a, sight(first + 64), budget, work, &kept)));
              const auto read = co_await read_all(session, first, drive);
              require(
                begins(read, {100, 101, 102})
                  && read.stop == segment_read_stop::end_of_segment
                  && access::index_source(table, a)
                       == std::optional{sparse_index_source::published},
                "a sealed segment opened from its decoded expectation did "
                "not read through its index to its end");
          }
          require(
            segment_table_test_access::extent_walks(table) == 0
              && segment_table_test_access::index_publications(table) == 0
              && !access::publishing(table),
            "an index the seal named was built or published again");

          // Never used: sealed with no time and no batch.
          static_cast<void>(take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work))));
          const auto empty = co_await drive.lifecycle(table.seal(b));
          take(empty.failure.outcome());
          require(
            empty.extent && empty.expected && !empty.index
              && empty.times == std::optional{boundary_times{}}
              && empty.leaf == std::optional{segment_content_leaf{}}
              && empty.expected->publication.roots.size() == 1,
            "an unused segment's seal did not report zero times and the "
            "leaf's start");
          require(
            take(
              co_await opened_times(
                files, owner, spec, budget, drive, *empty.expected))
              == boundary_times{},
            "an unused segment's sealed root has times");
          static_cast<void>(recoded(*empty.expected));
          require(
            segment_table_test_access::index_publications(table) == 0
              && !access::publishing(table),
            "an extent with no record was given an index");
      });
}

// A failure seal whose index cannot be named with it. `ready(objects)` is
// asked before the seal with the segment's directory of bundles and says how
// many index publications from then on were set to fail: none, and the
// sealed publication names the walk's index; the seal's own, and the index
// answers from memory until the table names it, walking nothing more; or
// that one and the next as well, and once its owner is let go its index is
// owed, built again by one walk when the segment is opened from the row its
// owner kept, and named once. Each publication raises the generation and
// adds the index root: the table holds the new expectation and tells it,
// the expectation opens the new generation and walks nothing, and the
// seal's own opens nothing any more. What the seal's index held is given
// back with its owner: once the sealed owner is closed, before anything
// reads the segment, `settled(held)` says whether the budget holds what it
// holds then in a run with nothing failing. Each publication fails for want
// of space on its device, and is told once, as the segment's failure on
// that device, so that whoever keeps the device table holds the device full
// as for a segment's own write; none is told when nothing fails. Space
// that ran out fails nothing of the device: one that failed the device
// would be kept in its latch, and the seal after it withheld (see
// live_seal_index_told).
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Ready,
  typename Settled>
seastar::future<> failure_seal_index_published(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Ready ready,
  Settled settled) {
    // Told of until the table's close is joined, which it outlives.
    replaced_expectations told;
    std::vector<local_storage_failure> heard;
    heard.reserve(8);
    // How many failures were told of `a`'s device for want of its index.
    const auto index_failures = [&heard, &spec](const segment_context& a) {
        return static_cast<unsigned>(std::ranges::count_if(
          heard, [&](const local_storage_failure& failure) {
              return failure.path == local_storage_path::segment
                     && failure.segment == a
                     && failure.device == spec.owner.device()
                     && appends::told_detail(failure)
                          == runtime::file_failure_detail::no_space;
          }));
    };
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto a = appends::context(1);
          const auto first = segments::logical_origin().value();
          table.report_expectations(told.sink(table));
          table.report_failures(
            [&heard](const local_storage_failure& failure) noexcept {
                // Reserved, so that nothing here throws.
                if (heard.size() != heard.capacity()) heard.push_back(failure);
            });
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          runtime::first_failure own;
          own.observe(detail::path_error(errc::resource_exhausted));
          static_cast<void>(table.fail(a, own));
          const auto end = co_await released_end<Clock>(table, a, drive, timer);
          const auto paths = take(local_paths::make(spec.root));
          const auto objects = take(local_child_path(
            take(paths.segment(0, {a.segment(), a.generation()})),
            take(runtime::file_name::make("objects"))));
          const unsigned failing = ready(objects);
          const auto sealed = co_await drive.lifecycle(
            table.seal_failed(a, end, 1));
          take(sealed.failure.outcome());
          require(
            sealed.sealed && sealed.expected
              && table.life(a) == segment_life::sealed
              && segment_table_test_access::extent_walks(table) == 1,
            "a failed segment was not sealed in one walk");
          const auto& seal = *sealed.expected;
          if (failing == 0) {
              require(
                sealed.sealed->seal.index && seal.publication.roots.size() == 2
                  && !access::keeps_fed(table, a),
                "a failure seal did not name its walk's index");
              require(
                heard.empty(), "a seal that failed nothing told a failure");
              co_await pass<Clock>(drive, timer, 8);
              require(
                segment_table_test_access::index_publications(table) == 0
                  && told.reports.empty() && !access::publishing(table),
                "an index its seal named was published again");
              // The seal let go of its index once it was named: closing
              // the owner gives back nothing more.
              const auto held = budget.snapshot();
              take(co_await drive.lifecycle(table.close_segment(a)));
              const auto closed = budget.snapshot();
              require(
                closed.tasks == held.tasks && closed.bytes == held.bytes
                  && closed.handles == held.handles && settled(closed),
                "a failure seal whose index was named held on to it");
              // Its decoded row removes it as the seal's own would.
              const auto kept = recoded(seal);
              const auto removed = co_await drive.lifecycle(
                table.remove({a, kept.extent}, &kept));
              require(
                removed.verdict == authorization_verdict::authorized
                  && removed.gone && !table.life(a),
                "a decoded expectation did not remove its segment");
              co_return;
          }
          require(
            !sealed.sealed->seal.index && seal.publication.roots.size() == 1,
            "a failure seal named an index it could not publish");
          // The table names it, from memory or built again, in its own task.
          require(
            co_await eventually<Clock>(
              drive, timer, [&] { return !access::publishing(table); }),
            "an owed index's publication did not end");
          require(
            index_failures(a) == failing && heard.size() == failing,
            "an index publication that failed for want of space was not told "
            "once, as its segment's failure on that device");
          if (failing > 1) {
              require(
                segment_table_test_access::index_publications(table) == 0
                  && told.reports.empty()
                  && access::index_source(table, a)
                       == std::optional{sparse_index_source::memory}
                  && segment_table_test_access::extent_walks(table) == 1,
                "an index whose publication failed does not answer from "
                "memory");
              // Its owner goes, and the index with it: what its owner of
              // segments kept from the seal opens it again, and its index
              // is owed.
              take(co_await drive.lifecycle(table.close_segment(a)));
              require(
                settled(budget.snapshot()),
                "the index a failure seal kept was not given back with its "
                "owner");
              {
                  auto session = take(
                    co_await drive.lifecycle(table.open_session(
                      a, sight(first + 64), budget, work, &seal)));
                  const auto read = co_await read_all(session, first, drive);
                  require(
                    begins(read, {100, 101})
                      && read.stop == segment_read_stop::end_of_segment,
                    "a segment whose index is owed did not read to its end");
              }
              require(
                co_await eventually<Clock>(
                  drive,
                  timer,
                  [&] {
                      return !access::publishing(table)
                             && segment_table_test_access::index_publications(
                                  table)
                                  == 1;
                  }),
                "an owed index was not built again and named");
              require(
                segment_table_test_access::extent_walks(table) == 2,
                "an owed index was built by more than one walk");
          } else {
              require(
                segment_table_test_access::index_publications(table) == 1
                  && segment_table_test_access::extent_walks(table) == 1,
                "an index kept in memory was not named once, or was walked "
                "for");
          }
          require(
            told.reports.size() == 1 && told.reports.front().segment == a
              && told.reports.front().expected && !told.unheld,
            "a changed publication was not told once, or not while its "
            "owner was held");
          const auto& now = *told.reports.front().expected;
          const auto holds = table.expectation(a);
          require(
            holds && same_expectation(*holds, now)
              && now.generation.value() == seal.generation.value() + 1
              && now.publication.roots.size() == 2
              && now.publication.roots.front().kind() == local_root_kind::index
              && now.publication.roots.back() == seal.publication.roots.back()
              && now.extent == seal.extent,
            "the table does not hold the publication its index was named in");
          const auto kept = recoded(now);
          // Opened again from the new row it walks nothing and reads through
          // the index; the seal's own row opens nothing.
          const auto walks = segment_table_test_access::extent_walks(table);
          take(co_await drive.lifecycle(table.close_segment(a)));
          if (failing == 1) {
              // Nothing read the segment: its owner gave back what it held,
              // the index it kept and named among it.
              require(
                settled(budget.snapshot()),
                "the index a failure seal kept was not given back with its "
                "owner");
          }
          {
              auto session = take(
                co_await drive.lifecycle(table.open_session(
                  a, sight(first + 64), budget, work, &kept)));
              const auto read = co_await read_all(session, first, drive);
              require(
                begins(read, {100, 101})
                  && read.stop == segment_read_stop::end_of_segment
                  && access::index_source(table, a)
                       == std::optional{sparse_index_source::published}
                  && segment_table_test_access::extent_walks(table) == walks,
                "a segment opened from its new row walked its extent");
          }
          take(co_await drive.lifecycle(table.close_segment(a)));
          const auto stale = co_await drive.lifecycle(
            table.open_session(a, sight(first + 64), budget, work, &seal));
          require(
            !stale && !table.life(a),
            "the seal's row opened a segment whose publication changed");
          co_await pass<Clock>(drive, timer, 4);
          require(
            segment_table_test_access::index_publications(table) == 1
              && told.reports.size() == 1,
            "a named index was published again");
          // The new row removes it.
          const auto removed = co_await drive.lifecycle(
            table.remove({a, kept.extent}, &kept));
          require(
            removed.verdict == authorization_verdict::authorized && removed.gone
              && !table.life(a),
            "a decoded expectation did not remove its segment");
      });
}

// How a run sets a live seal's index publication to fail.
enum class index_fault : std::uint8_t {
    none,
    // For want of space on its device.
    space,
    // For its device.
    device,
};
// A live seal whose index bundle fails for want of space on its device: the
// segment is sealed all the same, with no index named, and the failure is
// told once, as the segment's on that device, so that whoever keeps the
// device table holds the device full as for a segment's own write. One that
// fails for its device keeps that failure in the device's latch
// (device_latch): the seal after it gives no sealed outcome, and fails with
// that failure, told once as the segment's own on that device; the closes
// after it, the WAL's on the same device among them, report it.
// `ready(objects)` is asked before the seal with the segment's directory of
// bundles, as in failure_seal_index_published, and says how the run set its
// index publication to fail; a run that fails it for its device passes
// `device_fails`, which tolerates those closes.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Ready>
seastar::future<> live_seal_index_told(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Ready ready,
  bool device_fails = false) {
    std::vector<local_storage_failure> heard;
    heard.reserve(8);
    // Told of `a` on its device, with `detail`.
    const auto of_device = [&spec](
                             const local_storage_failure& failure,
                             const segment_context& a,
                             runtime::file_failure_detail detail) {
        return failure.path == local_storage_path::segment
               && failure.segment == a && failure.device == spec.owner.device()
               && appends::told_detail(failure) == detail;
    };
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          table.report_failures(
            [&heard](const local_storage_failure& failure) noexcept {
                // Reserved, so that nothing here throws.
                if (heard.size() != heard.capacity()) heard.push_back(failure);
            });
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          const auto paths = take(local_paths::make(spec.root));
          const auto objects = take(local_child_path(
            take(paths.segment(0, {a.segment(), a.generation()})),
            take(runtime::file_name::make("objects"))));
          const auto failing = ready(objects);
          const auto sealed = co_await drive.lifecycle(table.seal(a));
          if (failing == index_fault::device) {
              const auto& why = sealed.failure.error();
              require(
                why
                  && runtime::file_detail(*why)
                       == runtime::file_failure_detail::device_io
                  && !sealed.extent && !sealed.index && !sealed.mark
                  && table.life(a) == segment_life::failed,
                "a live seal gave a sealed outcome after its index "
                "publication failed for its device");
              require(
                heard.size() == 1
                  && of_device(
                    heard[0], a, runtime::file_failure_detail::device_io),
                "a live seal withheld after its index publication failed for "
                "its device was not told once, as its segment's failure on "
                "that device");
              co_return;
          }
          take(sealed.failure.outcome());
          const bool failed = failing == index_fault::space;
          require(
            table.life(a) == segment_life::sealed
              && sealed.index.has_value() != failed,
            "a live seal did not seal its segment, or named an index it "
            "could not publish");
          require(
            heard.size() == (failed ? 1U : 0U)
              && (!failed || of_device(heard[0], a, runtime::file_failure_detail::no_space)),
            "a live seal's index publication that failed for want of space "
            "was not told once, as its segment's failure on that device");
      },
      {.tolerate_close = device_fails ? appends::tolerated_close::device_io
                                      : appends::tolerated_close::none});
}

// The publication a failure seal leaves its index to, ended by a close: the
// segment's own when `owner_closes`, else the table's, asked the moment the
// seal returns, while the publication waits for the owner's turn or runs.
// Each close returns; the publication either named the index first, and
// told so, or left the segment as the seal did; and nothing of it outlives
// the table's close. `ready(objects)` is asked as in
// failure_seal_index_published.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Ready>
seastar::future<> index_publication_closed(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  bool owner_closes,
  Ready ready) {
    // Told of until the table's close is joined, which it outlives.
    replaced_expectations told;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto a = appends::context(1);
          const auto first = segments::logical_origin().value();
          table.report_expectations(told.sink(table));
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          runtime::first_failure own;
          own.observe(detail::path_error(errc::resource_exhausted));
          static_cast<void>(table.fail(a, own));
          const auto end = co_await released_end<Clock>(table, a, drive, timer);
          const auto paths = take(local_paths::make(spec.root));
          const auto objects = take(local_child_path(
            take(paths.segment(0, {a.segment(), a.generation()})),
            take(runtime::file_name::make("objects"))));
          const unsigned failing = ready(objects);
          const auto sealed = co_await drive.lifecycle(
            table.seal_failed(a, end, 1));
          // An index the seal could not name is published after it, in the
          // table's own task, which has begun or waits to.
          const bool in_flight = failing == 0 || access::publishing(table);
          take(sealed.failure.outcome());
          require(
            sealed.expected && table.life(a) == segment_life::sealed
              && sealed.sealed->seal.index.has_value() == (failing == 0),
            "a failed segment was not sealed as its faults say");
          require(
            in_flight,
            "an index its seal could not name was not being published when "
            "the seal returned");
          if (!owner_closes) co_return;
          take(co_await drive.lifecycle(table.close_segment(a)));
          // Nothing of the publication runs once the close returned, and
          // what it made was told while the owner was held, before then.
          const auto made = segment_table_test_access::index_publications(
            table);
          require(
            !table.life(a) && access::publications_in_flight(table) == 0
              && told.reports.size() == made && !told.unheld,
            "a closed owner's index publication outlived its close, or was "
            "told after its owner left");
          require(
            co_await eventually<Clock>(
              drive, timer, [&] { return !access::publishing(table); })
              && segment_table_test_access::index_publications(table) == made,
            "an index was named after its owner closed");
          // Whichever row is the segment's now opens it.
          require(
            told.reports.size() <= 1
              && segment_table_test_access::index_publications(table)
                   == told.reports.size(),
            "a publication was told other than once for each it made");
          const auto& row = told.reports.empty()
                              ? *sealed.expected
                              : *told.reports.front().expected;
          auto session = take(
            co_await drive.lifecycle(
              table.open_session(a, sight(first + 64), budget, work, &row)));
          const auto read = co_await read_all(session, first, drive);
          require(
            begins(read, {100, 101})
              && read.stop == segment_read_stop::end_of_segment,
            "a segment whose publication a close ended did not read");
      });
    // A publication the table's close let finish was told while its owner
    // was held, and once.
    require(
      told.reports.size() <= 1 && !told.unheld,
      "a publication the table's close ended was told after its owner left");
}

// A segment fails on its own with groups whose WAL-placed portions it held
// and never wrote: they are durable in the WAL alone, and its reported
// prefix ends inside their run, which has no footer yet. A seal keeping all
// of it ends where the footer closing the run would, and none above that is
// taken. As the segment is let go its writer writes the run; where that
// write fails, the seal while the shard runs writes each block from its
// PREPARE and the footer after them. Either way the sealed segment reads
// them to its end. `ready(data)` is asked before the run is written and
// says whether its write was set to fail.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Ready>
seastar::future<> running_seal_of_held(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Ready ready) {
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto first = segments::logical_origin().value();
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          // Reported durable by the WAL's barrier; no sync is asked for,
          // which would write the run they are held in.
          for (const std::uint64_t logical : {100U, 101U})
              static_cast<void>(appends::durable(
                co_await appends::settle(
                  append.append(
                    target,
                    co_await appends::request(
                      appends::child_wire(logical, 1), budget, work),
                    work),
                  drive)));
          const auto data = take(
            take(local_paths::make(spec.root))
              .segment_file(
                0, {a.segment(), a.generation()}, local_segment_file::data));
          const auto unit = segments::descriptor().alignment.bytes().value();
          require(
            (co_await store_contract::read_all_bytes(files, data, drive)).size()
              <= unit,
            "a held group was written to its segment");
          const bool armed = ready(data);
          runtime::first_failure memory;
          memory.observe(std::make_exception_ptr(std::bad_alloc{}));
          static_cast<void>(table.fail(a, memory));
          co_await left_append_owner<Clock>(table, a, drive, timer);
          // Its reported prefix ends inside the run: a seal keeping all of
          // it ends where the footer closing the run would.
          const auto left = *table.failed_boundary(a);
          require(
            left.reported && left.sealable
              && left.reported->covered.bytes().end().value() > unit
              && left.reported->covered.bytes().end().value() < 2 * unit
              && left.sealable->value() == 2 * unit,
            "a failed segment's reported prefix inside a held run was not "
            "closed where its footer would end");
          const auto above = co_await drive.lifecycle(table.seal_failed(
            a, runtime::file_position{left.sealable->value() + unit}, 1));
          require(
            above.failure.error()
              && above.failure.error()->code() == errc::invalid_argument
              && !above.decided,
            "an end above where the held run closes was taken");
          const auto sealed = co_await drive.lifecycle(
            table.seal_failed(a, *left.sealable, 1));
          take(sealed.failure.outcome());
          require(
            sealed.sealed && sealed.sealed->blocks == (armed ? 2U : 0U)
              && sealed.sealed->footers == (armed ? 1U : 0U) && sealed.expected
              && table.life(a) == segment_life::sealed,
            "the held groups of a failed segment were not written from their "
            "PREPAREs as it was sealed");
          auto session = take(
            co_await drive.lifecycle(
              table.open_session(a, sight(first + 64), budget, work)));
          const auto read = co_await read_all(session, first, drive);
          require(
            begins(read, {100, 101})
              && read.stop == segment_read_stop::end_of_segment,
            "a segment sealed from its PREPAREs does not read to its end");
      },
      {.hold = byte_count{64_KiB}});
}

// A segment fails for want of space on its device, and is sealed there
// while the shard runs, at its reported prefix. A seal that meets no room is
// answered so, with nothing sealed, and the same decision seals it when
// asked again. `ready(data)` is asked before the segment's second group is
// written and says whether that write, and the seal's first after it, were
// set to fail for want of space; otherwise the second group is durable and
// only the failure is told.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Ready>
seastar::future<> running_seal_without_room(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Ready ready) {
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto first = segments::logical_origin().value();
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          co_await append_one<Clock>(
            append, target, 100, 1, budget, work, drive, timer);
          const auto data = take(
            take(local_paths::make(spec.root))
              .segment_file(
                0, {a.segment(), a.generation()}, local_segment_file::data));
          const bool armed = ready(data);
          const auto second = co_await appends::settle(
            append.append(
              target,
              co_await appends::request(
                appends::child_wire(101, 1), budget, work),
              work),
            drive);
          require(
            armed != (second.status == local_append_status::durable),
            "a group whose write met no space was durable, or one with room "
            "was not");
          // Its owner of segments fails it, as the append owner's failure
          // sink reports the write that met no space.
          runtime::first_failure space;
          space.observe(
            runtime::make_file_error(
              errc::io_failure, runtime::file_failure_detail::no_space));
          static_cast<void>(table.fail(a, space));
          co_await left_append_owner<Clock>(table, a, drive, timer);
          const auto left = *table.failed_boundary(a);
          require(
            left.kind == segment_failure_kind::space && left.sealable,
            "a segment that met no space did not fail for want of it");
          const auto before = budget.snapshot();
          auto sealed = co_await drive.lifecycle(
            table.seal_failed(a, *left.sealable, 1));
          if (armed) {
              // What the attempt held, its walk's index among it, is given
              // back with its failure.
              const auto after = budget.snapshot();
              require(
                sealed.room_wanted && sealed.failure.failed()
                  && table.life(a) == segment_life::failed
                  && after.tasks == before.tasks && after.bytes == before.bytes
                  && after.handles == before.handles,
                "a seal that met no space was not answered so, or kept what "
                "it held");
              sealed = co_await drive.lifecycle(
                table.seal_failed(a, *left.sealable, 1));
          }
          take(sealed.failure.outcome());
          require(
            !sealed.room_wanted && sealed.sealed && sealed.expected
              && table.life(a) == segment_life::sealed,
            "a segment that failed for want of space was not sealed on its "
            "device");
          auto session = take(
            co_await drive.lifecycle(
              table.open_session(a, sight(first + 64), budget, work)));
          const auto read = co_await read_all(session, first, drive);
          require(
            (armed ? begins(read, {100}) : begins(read, {100, 101}))
              && read.stop == segment_read_stop::end_of_segment,
            "a segment sealed after it met no space does not read to its "
            "reported end");
      },
      {.placed_below = byte_count{0}});
}

// Sixty-four writable segments, as many as the table takes. Each holds two
// handle credits, its data file's and its completion's, and none of a
// seal's grants: every seal slot's were taken when the table was made, and
// a writable segment holds less memory than one slot's.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> writable_footprint(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    const auto config = configuration();
    const std::uint64_t writable = config.maximum_writable;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      config,
      [&](auto& table, auto&, auto& work) -> seastar::future<> {
          const auto before = budget.snapshot();
          for (std::uint64_t generation = 1; generation <= writable;
               ++generation)
              take(
                co_await drive.lifecycle(
                  table.create(creation(spec, generation), work)));
          const auto after = budget.snapshot();
          const auto limits = store_contract::limits();
          const auto slot = 3 * limits.operation_bytes.value()
                            + 2 * limits.execution_bytes.value() + 32_KiB;
          require(
            after.handles - before.handles == 2 * writable
              && (after.bytes - before.bytes) / writable < slot,
            "a writable segment held more than its data file's and its "
            "completion's credits, or a seal's memory");
      });
}

// A segment made, given one request at 100, and sealed: what its seal
// answered.
template<
  runtime::monotonic_clock Clock,
  typename Table,
  typename Append,
  typename Driver,
  typename Timer>
seastar::future<segment_sealed> sealed_with_one(
  Table& table,
  Append& append,
  const local_device_spec& spec,
  std::uint64_t generation,
  workload_budget& budget,
  codec::cooperative_work& work,
  Driver drive,
  Timer& timer) {
    const auto target = take(
      co_await drive.lifecycle(table.create(creation(spec, generation), work)));
    co_await append_one<Clock>(
      append, target, 100, generation, budget, work, drive, timer);
    auto sealed = co_await drive.lifecycle(
      table.seal(appends::context(generation)));
    take(sealed.failure.outcome());
    co_return sealed;
}
// Keeps `from` in `into`, unless `into` failed first.
inline void
kept_in(runtime::first_failure& into, const runtime::first_failure& from) {
    if (const auto& error = from.error())
        into.observe(*error);
    else if (from.exception())
        into.observe(from.exception());
}
inline runtime::first_failure failure_of(errc code) {
    runtime::first_failure why;
    why.observe(detail::path_error(code));
    return why;
}
inline runtime::first_failure
file_failure_of(runtime::file_failure_detail detail) {
    runtime::first_failure why;
    why.observe(runtime::make_file_error(errc::io_failure, detail));
    return why;
}

// A request offered to `to` with a work account of its own, kept until its
// acceptance is ready, and what each of its stages answers.
struct offered final {
    seastar::future<local_append_acceptance> accepted;
    seastar::future<local_append_outcome> result;
};
template<typename Append>
seastar::future<offered> offer_one(
  Append& append,
  local_append_target to,
  std::uint64_t logical,
  std::uint64_t generation,
  workload_budget& budget,
  seastar::abort_source& abort) {
    auto own = std::make_unique<codec::cooperative_work>(
      codec::limits::defaults(), abort);
    auto stages = append.append(
      to,
      co_await appends::request(
        appends::child_wire(logical, generation), budget, *own),
      *own);
    co_return offered{
      std::move(stages.accepted).finally([kept = std::move(own)] noexcept {}),
      std::move(stages.result)};
}
// Whether a request that a failed segment had in flight came to what its
// reported prefix allows: durable within it, or uncertain or not written.
inline bool within_prefix(
  const local_append_outcome& outcome, model::range_logical_end reported_end) {
    return outcome.status == local_append_status::durable
             ? outcome.receipt
                 && outcome.receipt->block.records.logical().end()
                      <= reported_end
             : outcome.status == local_append_status::uncertain
                 || outcome.status == local_append_status::not_written;
}

// A segment that failed is removed as what it is: not sealed, and to be
// discarded. The removal lets go of its attachment to the append owner
// itself, closes its writer and takes its files away; its old place in the
// append owner then names nothing. While the removal has not been asked for
// the segment is kept, failed.
//
// A successor that must not be used is discarded the same way, through
// fail() and remove() and nothing else, with none, one or several requests
// accepted: each settles durable within the prefix it reports, uncertain or
// not written; requests holding units that wait for its order are refused
// closed, with nothing assigned; and the discards give back their places, so
// that the next successor is made and takes appends. Which offsets it takes
// is the range engine's to assign. One still being created is discarded
// once it settles, one only prepared is removed at once, and a sealed one is
// no successor to discard.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> failed_segment_discarded(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr byte_count family{4_MiB};
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          co_await append_one<Clock>(
            append, target, 100, 1, budget, work, drive, timer);
          const auto paths = take(local_paths::make(spec.root));
          const auto there = [&](const runtime::file_path& path) {
              return drive.lifecycle(files.exists(path));
          };
          const auto named = [&](const segment_context& of) {
              const local_segment_name name{of.segment(), of.generation()};
              return std::pair{
                take(paths.segment(0, name)), take(paths.deleting(0, name))};
          };
          const auto [live, marked] = named(a);
          require(
            table.check_deletion({a, std::nullopt})
              == authorization_verdict::attached,
            "a segment that is appended to may be removed");

          // Requests still in flight when it fails.
          seastar::abort_source abort;
          const auto offer = [&](
                               local_append_target to,
                               std::uint64_t logical,
                               std::uint64_t generation) {
              return offer_one(append, to, logical, generation, budget, abort);
          };
          // What a failed segment's requests in flight came to: each one
          // published lies within the prefix it reports, and one above it
          // is uncertain or not written, never durable.
          const auto settled_within =
            [&](
              segment_context of,
              std::vector<offered> pending) -> seastar::future<> {
              co_await left_append_owner<Clock>(table, of, drive, timer);
              const auto left = *table.failed_boundary(of);
              const auto reported_end
                = left.reported ? left.reported->covered.logical().end()
                                : model::range_logical_end{
                                    segments::logical_origin().value()};
              for (auto& one : pending) {
                  static_cast<void>(
                    co_await drive.lifecycle(std::move(one.accepted)));
                  require(
                    within_prefix(
                      co_await drive.lifecycle(std::move(one.result)),
                      reported_end),
                    "a request above a failed segment's reported prefix was "
                    "durable");
              }
          };
          // Discarded with the table's own calls, and gone in this process.
          const auto discarded =
            [&](
              segment_context of,
              std::uint32_t removed_at_least) -> seastar::future<> {
              const auto [mine, mine_marked] = named(of);
              const auto gone = co_await drive.lifecycle(
                table.remove({of, std::nullopt}));
              take(gone.failure.outcome());
              require(
                gone.verdict == authorization_verdict::authorized && gone.gone
                  && !gone.settling && gone.removed >= removed_at_least
                  && gone.foreign == 0 && !table.life(of)
                  && !take(co_await there(mine))
                  && !take(co_await there(mine_marked)),
                "a failed segment was not discarded, or left a name behind");
          };

          std::vector<offered> pending;
          pending.reserve(3);
          for (const std::uint64_t logical : {101U, 102U, 103U})
              pending.push_back(co_await offer(target, logical, 1));
          runtime::first_failure why;
          why.observe(detail::path_error(errc::io_failure));
          table.fail(a, why);
          require(
            table.life(a) == segment_life::failed && !table.target(a)
              && table.check_deletion({a, std::nullopt})
                   == authorization_verdict::authorized
              && take(co_await there(live)),
            "a failed segment is not kept until its removal is asked "
            "for, or may not be removed as what it is");
          co_await settled_within(a, std::move(pending));
          co_await discarded(a, 3);
          require(
            !take(co_await there(marked)), "a discarded segment left a name");
          {
              // Its old place in the append owner names nothing.
              auto stale = append.append(
                target,
                co_await appends::request(
                  appends::child_wire(101), budget, work),
                work);
              const auto refused = co_await drive.lifecycle(
                std::move(stale.accepted));
              static_cast<void>(
                co_await drive.lifecycle(std::move(stale.result)));
              require(
                !refused.accepted() && refused.failure.error()
                  && refused.failure.error()->code() == errc::wrong_context,
                "a removed segment's old attachment took a request");
          }

          // The next successor takes the same offsets, and is discarded in
          // turn with none accepted and requests holding units waiting for
          // its order, which are refused closed with nothing assigned.
          const auto b = appends::context(2);
          const auto next = take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work)));
          {
              appends::holder client{
                append,
                budget,
                work,
                drive,
                co_await appends::holder_charge(
                  append, next, budget, work, 2, family)};
              appends::caller plain{append, budget, work, drive};
              auto first_waiting = co_await client.request(
                appends::child_wire(100, 2));
              auto second_waiting = co_await client.request(
                appends::child_wire(101, 2));
              std::vector<local_append_stages> waiting;
              {
                  const auto head
                    = co_await local_append_test_access::hold_order(
                      append, next);
                  waiting.push_back(
                    append.append(next, std::move(first_waiting), work));
                  waiting.push_back(
                    append.append(next, std::move(second_waiting), work));
                  co_await appends::yield_until(
                    [&] {
                        return local_append_test_access::order_waiters(
                                 append, next)
                               == 2;
                    },
                    "the requests did not wait for their order");
                  require(
                    static_cast<bool>(table.fail(b, failure_of(errc::closed))),
                    "a successor was not failed");
              }
              for (auto& stages : waiting)
                  co_await plain.refused(std::move(stages), errc::closed);
              require(
                local_append_test_access::admission_free(append)
                  == std::pair<
                    std::size_t,
                    std::size_t>{placed_admitted_requests, family.value()},
                "a refused request kept its units");
          }
          co_await settled_within(b, {});
          co_await discarded(b, 1);

          // Its offsets again: one accepted, then discarded.
          const auto c = appends::context(3);
          const auto third = take(
            co_await drive.lifecycle(table.create(creation(spec, 3), work)));
          {
              std::vector<offered> one;
              one.push_back(co_await offer(third, 100, 3));
              require(
                static_cast<bool>(table.fail(c, failure_of(errc::closed))),
                "a successor was not failed");
              co_await settled_within(c, std::move(one));
          }
          co_await discarded(c, 1);

          // Still being created when its discard is asked for: it is
          // neither failed nor removed until it settles, and then is.
          const auto d = appends::context(4);
          {
              seastar::abort_source never;
              codec::cooperative_work apart{codec::limits::defaults(), never};
              auto creating = table.create(creation(spec, 4), apart);
              require(
                table.life(d) == segment_life::creating
                  && !table.fail(d, failure_of(errc::closed))
                  && table.check_deletion({d, std::nullopt})
                       == authorization_verdict::attached,
                "a successor being created was failed or authorized for "
                "removal");
              static_cast<void>(
                take(co_await drive.lifecycle(std::move(creating))));
              require(
                static_cast<bool>(table.fail(d, failure_of(errc::closed))),
                "a successor that settled was not failed");
              co_await settled_within(d, {});
          }
          co_await discarded(d, 1);

          // Only prepared: removed at once.
          const auto e = appends::context(5);
          take(
            co_await drive.lifecycle(table.prepare(creation(spec, 5), work)));
          require(
            !table.fail(e, failure_of(errc::closed))
              && table.check_deletion({e, std::nullopt})
                   == authorization_verdict::authorized,
            "a prepared successor was failed, or may not be removed");
          co_await discarded(e, 1);

          // Sealed: no successor to discard. Neither call takes it.
          const auto f = appends::context(6);
          static_cast<void>(co_await sealed_with_one<Clock>(
            table, append, spec, 6, budget, work, drive, timer));
          require(
            !table.fail(f, failure_of(errc::closed))
              && table.check_deletion({f, std::nullopt})
                   != authorization_verdict::authorized
              && table.life(f) == segment_life::sealed,
            "a sealed segment was taken as a successor to discard");

          // The discards gave their places back: the next successor is made
          // and takes appends.
          const auto reused = take(
            co_await drive.lifecycle(table.create(creation(spec, 7), work)));
          co_await append_one<Clock>(
            append, reused, 100, 7, budget, work, drive, timer);
          require(
            table.life(appends::context(7)) == segment_life::writable,
            "the next successor after the discards was not made or took no "
            "append");
      },
      {.admission = family});
}

// Requests in flight in their segment when its write fails. Placed in the
// segment alone, nothing else makes them durable, so once the failed
// segment has left the append owner one it published lies within the
// prefix it reports and the others are uncertain or not written, never
// durable. `ready` is told the segment's data file just before the
// requests are offered and answers whether its caller's environment fails
// that file's next write; with no failure armed every request ends inside
// the prefix. With `device_fails`, that write fails for the device, which
// also holds the WAL: one failure domain, so the WAL's last barrier at its
// close gives no receipt there either, and its close may report that
// failure.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Ready>
seastar::future<> failed_write_above_prefix(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Ready ready,
  bool device_fails = false) {
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          co_await append_one<Clock>(
            append, target, 100, 1, budget, work, drive, timer);
          const auto paths = take(local_paths::make(spec.root));
          const bool armed = ready(take(paths.segment_file(
            0, {a.segment(), a.generation()}, local_segment_file::data)));

          seastar::abort_source abort;
          std::vector<offered> pending;
          pending.reserve(3);
          for (const std::uint64_t logical : {101U, 102U, 103U})
              pending.push_back(
                co_await offer_one(append, target, logical, 1, budget, abort));
          std::vector<local_append_outcome> outcomes;
          outcomes.reserve(pending.size());
          for (auto& one : pending) {
              static_cast<void>(
                co_await drive.lifecycle(std::move(one.accepted)));
              outcomes.push_back(
                co_await drive.lifecycle(std::move(one.result)));
          }

          // Its owner of segments fails it, unless it already has.
          if (table.life(a) == segment_life::writable) {
              runtime::first_failure why;
              why.observe(detail::path_error(errc::io_failure));
              table.fail(a, why);
          }
          co_await left_append_owner<Clock>(table, a, drive, timer);
          const auto left = *table.failed_boundary(a);
          require(
            left.reported.has_value(),
            "a failed segment that took appends reported nothing");
          const auto reported_end = left.reported->covered.logical().end();
          std::size_t above = 0;
          for (const auto& outcome : outcomes) {
              require(
                within_prefix(outcome, reported_end),
                "a request above a failed segment's reported prefix was "
                "durable");
              if (outcome.status != local_append_status::durable) ++above;
          }
          require(
            armed == (above != 0),
            armed ? "a failed write left no request above the prefix"
                  : "a request failed though no write did");
      },
      {.placed_below = byte_count{0},
       .tolerate_close = device_fails ? appends::tolerated_close::device_io
                                      : appends::tolerated_close::none});
}

// A removal that a restart found goes on from wherever it stopped. A
// directory already under its deleting name is removed though its owner of
// segments still lists the segment as retained: the mark decides. One its
// owner marks expiring, found whole under its own name, is marked and then
// removed. An authorization for another segment, or a device the shard does
// not store data on, starts nothing.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> removal_resumed(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto c = appends::context(3);
          const auto paths = take(local_paths::make(spec.root));
          const auto there = [&](const runtime::file_path& path) {
              return drive.lifecycle(files.exists(path));
          };
          const auto named = [&](const segment_context& of, bool deleting) {
              const local_segment_name name{of.segment(), of.generation()};
              return take(
                deleting ? paths.deleting(0, name) : paths.segment(0, name));
          };

          // Sealed, let go by the table, and then as a crash after the
          // mark left it.
          const auto first = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, first, logical, 1, budget, work, drive, timer);
          take((co_await drive.lifecycle(table.seal(a))).failure.outcome());
          take(co_await drive.lifecycle(table.close_segment(a)));
          take(
            co_await drive.lifecycle(files.rename(
              named(a, false),
              named(a, true),
              runtime::file_rename_policy::no_replace)));
          const auto marked = co_await drive.lifecycle(
            table.resume_removal(a, spec.owner.device(), std::nullopt));
          take(marked.failure.outcome());
          require(
            marked.verdict == authorization_verdict::repeated && marked.gone
              && marked.removed >= 3 && marked.foreign == 0 && !table.life(a)
              && !take(co_await there(named(a, false)))
              && !take(co_await there(named(a, true))),
            "a removal found under its deleting name did not go on");

          // Not sealed, closed, whole under its own name, and expiring.
          const auto second = take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work)));
          co_await append_one<Clock>(
            append, second, 100, 2, budget, work, drive, timer);
          take(co_await drive.lifecycle(table.close_segment(b)));
          require(
            !table.life(b) && take(co_await there(named(b, false))),
            "a closed segment left the device");
          const auto other = co_await drive.lifecycle(table.resume_removal(
            b, spec.owner.device(), deletion_authorization{a, std::nullopt}));
          const auto nowhere = co_await drive.lifecycle(table.resume_removal(
            c, device_store_id{}, deletion_authorization{c, std::nullopt}));
          require(
            other.verdict == authorization_verdict::wrong_context && !other.gone
              && !nowhere.gone && nowhere.failure.error()
              && nowhere.failure.error()->code() == errc::wrong_context
              && !table.life(b) && !table.life(c)
              && take(co_await there(named(b, false))),
            "a removal went on for another segment's authorization, or "
            "on a device the shard stores nothing on");
          const auto expiring = co_await drive.lifecycle(table.resume_removal(
            b, spec.owner.device(), deletion_authorization{b, std::nullopt}));
          take(expiring.failure.outcome());
          require(
            expiring.verdict == authorization_verdict::authorized
              && expiring.gone && expiring.removed >= 3 && expiring.foreign == 0
              && !table.life(b) && !take(co_await there(named(b, false)))
              && !take(co_await there(named(b, true))),
            "an expiring segment found whole was not marked and removed");

          // Asked of the table itself, for a segment it has no owner for:
          // the name on the device decides, as it does at a restart. Whole
          // under its own name and not sealed, the shard does not know it
          // and nothing is done; under its deleting name its removal goes
          // on, and leaves no owner behind.
          const auto third = take(
            co_await drive.lifecycle(table.create(creation(spec, 3), work)));
          co_await append_one<Clock>(
            append, third, 100, 3, budget, work, drive, timer);
          take(co_await drive.lifecycle(table.close_segment(c)));
          const deletion_authorization discard{c, std::nullopt};
          const auto whole = co_await drive.lifecycle(table.remove(discard));
          require(
            whole.verdict == authorization_verdict::unknown && !whole.gone
              && !whole.failure.failed() && !table.life(c)
              && take(co_await there(named(c, false))),
            "a segment the shard does not know was removed on a word that "
            "nothing held against the device");
          take(
            co_await drive.lifecycle(files.rename(
              named(c, false),
              named(c, true),
              runtime::file_rename_policy::no_replace)));
          const auto found = co_await drive.lifecycle(table.remove(discard));
          take(found.failure.outcome());
          require(
            found.verdict == authorization_verdict::repeated && found.gone
              && found.removed >= 3 && found.foreign == 0 && !table.life(c)
              && !take(co_await there(named(c, false)))
              && !take(co_await there(named(c, true))),
            "a removal asked for, of a segment under its deleting name, "
            "did not go on");
      });
}

// A removal against the transitions it may meet. While its segment seals it
// is refused whatever the authorization says, and nothing is touched;
// sealed, it is refused while the segment's close runs, and nothing is half
// done; closed, the segment is removed by what its caller holds it to be. A
// close asked for while a segment is being created takes effect once the
// creation is done: the segment is out of the table, and its place in the
// append owner takes nothing. One asked for while a creation runs that then
// makes nothing ends too, and nothing is left of the segment.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> removal_against_transitions(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto paths = take(local_paths::make(spec.root));
          const local_segment_name name{a.segment(), a.generation()};
          const auto live = take(paths.segment(0, name));
          const auto marked = take(paths.deleting(0, name));
          const auto there = [&](const runtime::file_path& path) {
              return drive.lifecycle(files.exists(path));
          };
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);

          // Against its seal.
          auto sealing = table.seal(a);
          const auto early = co_await drive.lifecycle(
            table.remove({a, std::nullopt}));
          const auto sealed = co_await drive.lifecycle(std::move(sealing));
          take(sealed.failure.outcome());
          const auto kept = table.expectation(a);
          require(
            (early.verdict == authorization_verdict::attached
             || early.verdict == authorization_verdict::sealed_here)
              && !early.gone && !early.failure.failed() && sealed.extent && kept
              && table.life(a) == segment_life::sealed
              && take(co_await there(live)) && !take(co_await there(marked)),
            "a removal went on while its segment sealed, or the seal did "
            "not finish beside it");
          const deletion_authorization exact{a, *sealed.extent};

          // Against its close.
          auto closing = table.close_segment(a);
          const auto during = co_await drive.lifecycle(table.remove(exact));
          take(co_await drive.lifecycle(std::move(closing)));
          require(
            !during.gone
              && (during.verdict == authorization_verdict::unknown
                  || (during.failure.error()
                      && during.failure.error()->code() == errc::closed))
              && !table.life(a) && take(co_await there(live))
              && !take(co_await there(marked)),
            "a removal went on while its segment closed");
          const auto gone = co_await drive.lifecycle(
            table.remove(exact, &*kept));
          take(gone.failure.outcome());
          require(
            gone.verdict == authorization_verdict::authorized && gone.gone
              && !take(co_await there(live)) && !take(co_await there(marked)),
            "a closed segment was not removed by what its caller holds");

          // A close that overtakes a creation.
          auto creating = table.create(creation(spec, 2), work);
          auto overtaking = table.close_segment(b);
          const auto made = co_await drive.lifecycle(std::move(creating));
          const auto closed = co_await drive.lifecycle(std::move(overtaking));
          require(
            made.has_value() && closed.has_value() && !table.life(b),
            "a close asked for during a creation did not take the segment "
            "out once it was made");
          {
              auto stale = append.append(
                *made,
                co_await appends::request(
                  appends::child_wire(100, 2), budget, work),
                work);
              const auto refused = co_await drive.lifecycle(
                std::move(stale.accepted));
              static_cast<void>(
                co_await drive.lifecycle(std::move(stale.result)));
              require(
                !refused.accepted() && refused.failure.error()
                  && refused.failure.error()->code() == errc::wrong_context,
                "a segment closed during its creation took a request");
          }

          // A close that overtakes a creation that makes nothing. The
          // creation is refused before its writer exists; whichever of the
          // two ends first, nothing is left of the segment and the close
          // ends, with the owner or with none to find.
          const auto c = appends::context(3);
          auto unmade = creation(spec, 3);
          unmade.descriptor.layout = local_layout_kind::rewrite;
          auto failing = table.create(std::move(unmade), work);
          auto after = table.close_segment(c);
          const auto none = co_await drive.lifecycle(std::move(failing));
          const auto ended = co_await drive.lifecycle(std::move(after));
          require(
            !none && none.error().code() == errc::invalid_argument
              && (ended.has_value() || ended.error().code() == errc::not_found)
              && !table.life(c) && table.size() == 0,
            "a creation that made nothing left an owner, or took it from "
            "under the close that waited for it");
          // The same request may be made again, and makes the segment.
          const auto remade = co_await drive.lifecycle(
            table.create(creation(spec, 3), work));
          require(
            remade.has_value() && table.life(c) == segment_life::writable,
            "a segment whose creation made nothing cannot be created");
      });
}

// A removal asked as not sealed while its segment's failure seal runs is
// refused as one asked while a live seal runs is: the segment is still
// written here, and the seal, which holds its owner's turn from where it
// finds the segment failed to its sealed publication, may make it sealed.
// The seal ends with the segment sealed and readable, and only its extent
// removes it. The removal is asked once the seal holds the turn and has
// found the segment failed, and waits on its device, which the simulated
// device keeps waiting until the case drives it: asked between the turn's
// grant and that finding, the removal is authorized and the seal, finding
// the segment deleting, stops.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> removal_against_failure_seal(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto a = appends::context(1);
          const auto first = segments::logical_origin().value();
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          require(
            table.fail(a, failure_of(errc::resource_exhausted)).has_value(),
            "a writable segment was not failed");
          const auto end = co_await released_end<Clock>(table, a, drive, timer);
          auto sealing = table.seal_failed(a, end, 1);
          co_await appends::yield_until(
            [&] {
                return sealing.available()
                       || access::unwritten_sealing(table, a);
            },
            "a failure seal neither ended nor found its segment failed "
            "after its owner's turn");
          const bool running = !sealing.available();
          auto during = table.remove({a, std::nullopt});
          const bool at_once = during.available();
          // Checked once both are done: nothing is left in flight.
          const auto sealed = co_await drive.lifecycle(std::move(sealing));
          const auto removal = co_await drive.lifecycle(std::move(during));
          take(sealed.failure.outcome());
          require(running, "a failure seal ended before the removal was asked");
          require(
            at_once && removal.verdict == authorization_verdict::attached
              && !removal.gone && !removal.failure.failed(),
            "a removal asked as not sealed while its segment's failure seal "
            "ran was authorized");
          require(
            sealed.expected && table.life(a) == segment_life::sealed,
            "a failure seal that a removal was asked beside did not seal its "
            "segment");
          {
              auto session = take(
                co_await drive.lifecycle(
                  table.open_session(a, sight(first + 64), budget, work)));
              const auto whole = co_await read_all(session, first, drive);
              require(
                begins(whole, {100, 101})
                  && whole.stop == segment_read_stop::end_of_segment,
                "a failure-sealed segment did not read to its sealed end");
          }
          const auto gone = co_await drive.lifecycle(
            table.remove({a, sealed.expected->extent}));
          take(gone.failure.outcome());
          require(
            gone.verdict == authorization_verdict::authorized && gone.gone
              && !table.life(a),
            "a failure-sealed segment was not removed by its extent");
      });
}

// A failure seal that fails once it has begun to publish its sealed
// pointer leaves the segment failed and not known to be either sealed or
// not on its device, as a live seal that fails there does: a removal as not
// sealed is refused as unknown. The same seal asked again seals it. The
// sealed publication's file is found by a first run in which nothing fails
// (`find(path)` false, asked once the seal ended); the next run makes it as
// the same object and fails its rename for want of space, after the
// publication took the pointer for uncertain.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Find>
seastar::future<> failure_seal_pointer_uncertain(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Find find) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto first = segments::logical_origin().value();
          const auto paths = take(local_paths::make(spec.root));
          const auto published = take(paths.segment_file(
            0, {a.segment(), a.generation()}, local_segment_file::published));
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          require(
            table.fail(a, failure_of(errc::resource_exhausted)).has_value(),
            "a writable segment was not failed");
          const auto end = co_await released_end<Clock>(table, a, drive, timer);
          const auto attempt = co_await drive.lifecycle(
            table.seal_failed(a, end, 1));
          if (!find(published)) {
              take(attempt.failure.outcome());
              co_return;
          }
          require(
            attempt.failure.failed() && !attempt.expected
              && table.life(a) == segment_life::failed,
            "a failure seal whose sealed pointer's rename failed did not "
            "fail");
          const auto removal = co_await drive.lifecycle(
            table.remove({a, std::nullopt}));
          require(
            removal.verdict == authorization_verdict::unknown && !removal.gone
              && table.life(a) == segment_life::failed,
            "a removal as not sealed of a segment whose failure seal may "
            "have published its sealed pointer was authorized");
          const auto sealed = co_await drive.lifecycle(
            table.seal_failed(a, end, 1));
          take(sealed.failure.outcome());
          require(
            sealed.expected && table.life(a) == segment_life::sealed,
            "a failure seal asked again did not seal its segment");
          auto session = take(
            co_await drive.lifecycle(
              table.open_session(a, sight(first + 64), budget, work)));
          const auto whole = co_await read_all(session, first, drive);
          require(
            begins(whole, {100, 101})
              && whole.stop == segment_read_stop::end_of_segment,
            "a segment sealed after its pointer was uncertain did not read");
      });
}

// A reader does not hold a removal. A session whose read is in flight when
// its segment's removal is accepted is ended: that read returns, with whole
// batches or with none, the session's next read is refused, and the removal
// finishes while the session still exists. The removal waits for that read
// and for nothing else of the reader.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> revoked_in_flight(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto first = segments::logical_origin().value();
          const auto paths = take(local_paths::make(spec.root));
          const local_segment_name name{a.segment(), a.generation()};
          const auto live = take(paths.segment(0, name));
          const auto marked = take(paths.deleting(0, name));
          const auto there = [&](const runtime::file_path& path) {
              return drive.lifecycle(files.exists(path));
          };
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          const auto sealed = co_await drive.lifecycle(table.seal(a));
          take(sealed.failure.outcome());
          const auto kept = table.expectation(a);
          require(
            sealed.extent && kept,
            "a sealed segment does not say what it was published as");
          // Let go by the table: nothing of it is cached or open, so the
          // session's first read has to go to the device.
          take(co_await drive.lifecycle(table.close_segment(a)));

          std::optional<segment_reader> reader;
          std::optional<seastar::future<segment_read>> reading;
          seastar::abort_source asking;
          runtime::first_failure failed;
          try {
              reader.emplace(take(
                co_await drive.lifecycle(table.open_session(
                  a, sight(first + 64), budget, work, &*kept))));
              reading.emplace(reader->read(
                {{model::range_logical_end{first}, std::nullopt},
                 byte_count{1_MiB},
                 true},
                asking));
              const auto gone = co_await drive.lifecycle(
                table.remove({a, *sealed.extent}));
              const auto read = co_await drive.lifecycle(std::move(*reading));
              reading.reset();
              take(gone.failure.outcome());
              require(
                gone.verdict == authorization_verdict::authorized && gone.gone
                  && reader->revoked() && !table.life(a)
                  && !take(co_await there(live))
                  && !take(co_await there(marked)),
                "a session held its segment's removal, or outlived it "
                "unrevoked");
              const bool none = read.batches.empty()
                                && read.stop == segment_read_stop::failed
                                && read.error
                                && read.error->code() == errc::closed;
              const bool whole = !read.batches.empty()
                                 && read.batches.front().logical.begin().value()
                                      == 100
                                 && read.batches.front().bytes.size().value()
                                      != 0;
              require(
                none || whole,
                "a read that was in flight at its segment's removal did "
                "not end with whole batches or with none");
              const auto after = co_await read_all(*reader, first, drive);
              require(
                ended(after), "a session reads on after its segment is gone");
          } catch (...) {
              failed.observe(std::current_exception());
          }
          if (reading) {
              try {
                  static_cast<void>(
                    co_await drive.lifecycle(std::move(*reading)));
              } catch (...) {
                  failed.observe(std::current_exception());
              }
          }
          reader.reset();
          take(failed.outcome());
      });
}

// A removal whose call fails keeps its cause and its place, and loses
// nothing. With `faulted`, the unlink of the segment's data file fails
// once: the request says why and what is owed, the segment stays under its
// deleting name with that file still there, a new segment is created and
// appended to beside it, and the same request then finishes the removal.
// Without it the removal finishes at once.
//
// Where the place is kept depends on who had the segment. With `held` the
// table has its owner open when the removal is asked for: the owner stays,
// deleting, says what it owes, and answers the same authorization as
// repeated and another as not what it holds. Without it the segment was let
// go, and the removal's owner leaves with the attempt: the name on the
// device is the place, the table knows nothing of the segment meanwhile,
// and the same request finds it by that name. `found` is handed the data
// file's path before the removal, for a backend that injects the failure by
// the file.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Found>
seastar::future<> removal_retried(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  bool faulted,
  bool held,
  Found found) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto paths = take(local_paths::make(spec.root));
          const local_segment_name name{a.segment(), a.generation()};
          const auto live = take(paths.segment(0, name));
          const auto marked = take(paths.deleting(0, name));
          const auto there = [&](const runtime::file_path& path) {
              return drive.lifecycle(files.exists(path));
          };
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (const std::uint64_t logical : {100U, 101U})
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          const auto sealed = co_await drive.lifecycle(table.seal(a));
          take(sealed.failure.outcome());
          const auto kept = table.expectation(a);
          require(
            sealed.extent && kept,
            "a sealed segment does not say what it was published as");
          if (!held) take(co_await drive.lifecycle(table.close_segment(a)));
          const deletion_authorization exact{a, *sealed.extent};
          auto altered = *sealed.extent;
          altered.file_end = runtime::file_position{
            altered.file_end.value() + 1};
          found(take(paths.segment_file(0, name, local_segment_file::data)));

          const auto tried = co_await drive.lifecycle(
            table.remove(exact, &*kept));
          if (!faulted) {
              take(tried.failure.outcome());
              require(
                tried.gone && !take(co_await there(live))
                  && !take(co_await there(marked)),
                "a removal nothing failed did not finish");
              co_return;
          }
          const auto left = take(
            local_child_path(marked, take(runtime::file_name::make("data"))));
          require(
            tried.verdict == authorization_verdict::authorized && !tried.gone
              && !tried.settling && tried.failure.failed()
              && tried.debt.failed() && !take(co_await there(live))
              && take(co_await there(marked)) && take(co_await there(left)),
            "a removal whose unlink failed lost its cause or its place");
          if (held)
              require(
                table.life(a) == segment_life::deleting
                  && table.debt(a).failed()
                  && table.retained(a).need == retention_need::none
                  && table.retained(a).going
                  && table.check_deletion(exact)
                       == authorization_verdict::repeated
                  && table.check_deletion({a, altered})
                       == authorization_verdict::wrong_identity,
                "a segment the table held did not stay deleting with what "
                "it owes");
          else
              require(
                !table.life(a) && table.size() == 0
                  && table.check_deletion(exact)
                       == authorization_verdict::unknown,
                "an owner made for a removal outlived its attempt");

          // The shard goes on beside what it owes.
          const auto next = take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work)));
          co_await append_one<Clock>(
            append, next, 100, 2, budget, work, drive, timer);

          const auto again = co_await drive.lifecycle(table.remove(exact));
          take(again.failure.outcome());
          require(
            again.verdict == authorization_verdict::repeated && again.gone
              && again.removed >= 1 && again.foreign == 0 && !table.life(a)
              && !take(co_await there(live)) && !take(co_await there(marked)),
            "the same request did not finish a removal that had failed");
      });
}

// Every range rolls at once at a full writable bound: each activation of a
// successor waits, prepared, until a seal closes a writer, and every seal
// and every activation completes, since no seal waits for an activation.
// No activation is done before a seal is.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> rolls_wait_for_seals(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr std::uint64_t ranges = 4;
    auto bounded = configuration();
    bounded.maximum_writable = ranges;
    bounded.maximum_prepared = ranges;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          seastar::abort_source never;
          for (std::uint64_t range = 1; range <= ranges; ++range) {
              const auto target = take(
                co_await drive.lifecycle(
                  table.create(creation(spec, range), work)));
              co_await append_one<Clock>(
                append, target, 100, range, budget, work, drive, timer);
              take(
                co_await drive.lifecycle(
                  table.prepare(creation(spec, ranges + range), work)));
          }
          // Each range's activation has its work account of its own.
          std::vector<std::unique_ptr<codec::cooperative_work>> own;
          std::vector<seastar::future<runtime::result<local_append_target>>>
            activations;
          std::vector<seastar::future<segment_sealed>> seals;
          own.reserve(ranges);
          activations.reserve(ranges);
          seals.reserve(ranges);
          for (std::uint64_t range = 1; range <= ranges; ++range) {
              own.push_back(
                std::make_unique<codec::cooperative_work>(
                  codec::limits::defaults(), never));
              activations.push_back(table.activate(
                appends::context(ranges + range),
                {.logical_origin = model::range_logical_end{1000 * range}},
                *own.back()));
              seals.push_back(table.seal(appends::context(range)));
          }
          // Checked once every one is done: none is left in flight.
          const bool waited
            = access::waiters(table, access::bound::writable) == ranges
              && std::none_of(
                activations.begin(), activations.end(), [](const auto& one) {
                    return one.available();
                });
          std::vector<runtime::result<local_append_target>> successors;
          successors.reserve(ranges);
          successors.push_back(
            co_await drive.lifecycle(std::move(activations[0])));
          const bool after_a_seal = std::any_of(
            seals.begin(), seals.end(), [](const auto& one) {
                return one.available();
            });
          runtime::first_failure failed;
          for (auto& sealing : seals)
              kept_in(
                failed, (co_await drive.lifecycle(std::move(sealing))).failure);
          for (std::uint64_t range = 2; range <= ranges; ++range)
              successors.push_back(
                co_await drive.lifecycle(std::move(activations[range - 1])));
          for (const auto& successor : successors)
              if (!successor) failed.observe(successor.error());
          take(failed.outcome());
          require(
            waited, "an activation at a full writable bound did not wait");
          require(
            after_a_seal,
            "an activation was done before any seal freed a place");
          for (std::uint64_t range = 1; range <= ranges; ++range) {
              require(
                table.life(appends::context(range)) == segment_life::sealed
                  && table.life(appends::context(ranges + range))
                       == segment_life::writable,
                "a range's roll did not complete");
              co_await append_one<Clock>(
                append,
                *successors[range - 1],
                1000 * range,
                ranges + range,
                budget,
                work,
                drive,
                timer);
          }
      });
}

// Creations beyond the bound on creations wait, leaving nothing, and are
// granted in the order they were asked for: no creation has an owner while
// one asked for before it still waits. Preparations count among the
// creations, and hold no handle once made, so many are made here.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> creations_in_arrival_order(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr std::uint64_t count = 32;
    auto bounded = configuration();
    bounded.maximum_creations = 2;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto&, auto&) -> seastar::future<> {
          using access = segment_table_test_access;
          seastar::abort_source never;
          std::vector<std::unique_ptr<codec::cooperative_work>> own;
          std::vector<seastar::future<runtime::result<void>>> made;
          own.reserve(count);
          made.reserve(count);
          for (std::uint64_t generation = 1; generation <= count;
               ++generation) {
              own.push_back(
                std::make_unique<codec::cooperative_work>(
                  codec::limits::defaults(), never));
              made.push_back(
                table.prepare(creation(spec, generation), *own.back()));
          }
          bool left_nothing = true;
          for (std::uint64_t generation = 3; generation <= count; ++generation)
              left_nothing = left_nothing
                             && !table.life(appends::context(generation));
          // Checked once every one is done: none is left in flight.
          const bool waited = left_nothing
                              && access::waiters(
                                   table, access::bound::creations)
                                   == count - 2;
          // Granted in the order asked for: no creation has an owner that
          // was asked for after more than have been granted. Two granted
          // together may take their owners in either order, as their
          // tasks run, so the owners themselves need not be a prefix.
          const auto prefix = [&table] {
              std::uint64_t latest = 0;
              for (std::uint64_t generation = 1; generation <= count;
                   ++generation)
                  if (table.life(appends::context(generation)))
                      latest = generation;
              return latest
                     <= count
                          - segment_table_test_access::waiters(
                            table, segment_table_test_access::bound::creations);
          };
          bool in_order = prefix();
          runtime::first_failure refused;
          for (std::uint64_t generation = 1; generation <= count;
               ++generation) {
              refused.observe(
                co_await drive.lifecycle(std::move(made[generation - 1])));
              in_order = in_order && prefix();
          }
          take(refused.outcome());
          require(
            waited,
            "creations beyond the bound did not wait, or left an owner");
          require(
            in_order && table.size() == count,
            "creations were not made in the order they were asked for");
      });
}

// The owners a restart would take in as recovering number at most twice
// the writable bound, and a failed owner counts among them until it goes.
// With that many, a creation waits though the writable bound has room; one
// more adoption is kept, never refused, and takes the first place that
// frees, before the creation that waited, which is made once a second one
// goes.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> recovering_bound(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_writable = 2;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto&, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto first = appends::context(11);
          const auto second = appends::context(12);
          const auto kept = appends::context(13);
          require(
            take(table.adopt_recovered(recovered_segment(spec, 11), {}))
              && take(table.adopt_recovered(recovered_segment(spec, 12), {})),
            "a segment a restart found unsealed was not taken in at once");
          static_cast<void>(take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work))));
          static_cast<void>(take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work))));
          require(
            static_cast<bool>(table.fail(
              appends::context(2), failure_of(errc::resource_exhausted))),
            "a writable segment was not failed");
          const auto refused = table.adopt_recovered(
            recovered_segment(spec, 13), {});
          seastar::abort_source never;
          codec::cooperative_work apart{codec::limits::defaults(), never};
          auto waiting = table.create(creation(spec, 3), apart);
          // Checked once the creation is done: nothing is left in flight.
          const bool bounded_now
            = refused && !*refused
              && segment_table_test_access::adoptions(table) == 1
              && !table.life(kept) && !waiting.available()
              && access::waiters(table, access::bound::adoptable) == 1
              && access::available(table, access::bound::writable) == 1;
          // The first place that frees is the kept segment's: the creation
          // still waits.
          const auto gone = co_await drive.lifecycle(
            table.remove({first, std::nullopt}));
          take(gone.failure.outcome());
          const bool taken_first = co_await eventually<Clock>(
            drive, timer, [&] {
                return table.life(kept) == segment_life::recovering;
            });
          const bool still_waiting
            = !waiting.available()
              && segment_table_test_access::adoptions(table) == 0;
          const auto again = co_await drive.lifecycle(
            table.remove({second, std::nullopt}));
          take(again.failure.outcome());
          const auto made = co_await drive.lifecycle(std::move(waiting));
          static_cast<void>(take(made));
          require(
            bounded_now,
            "more were taken in, or made, than a restart may take in, or "
            "one more adoption was refused");
          require(
            gone.gone && !table.life(first),
            "a recovered segment was not removed");
          require(
            taken_first, "a kept segment was not taken in once a place freed");
          require(
            still_waiting,
            "a creation that waited took the place a kept segment waited "
            "for");
          require(
            again.gone && !table.life(second)
              && table.life(appends::context(3)) == segment_life::writable,
            "a creation that waited for a recovering place was not made "
            "once one went");
      });
}

// A table closed while a creation waits for a place among what a restart
// would take in returns, and the creation is refused closed. With `lent`
// the places are a start's marks', lent as rows; otherwise segments a
// restart found unsealed hold them, as many as may be taken in, and as many
// again are kept for a place, which each owner the close lets go hands to
// one of them. A close that waited for the creation forever is seen by its
// not ending in a bounded while; the creation is then given up, so that the
// case ends with its message.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> closed_while_adoptable_waits(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  bool lent) {
    auto bounded = configuration();
    bounded.maximum_writable = 2;
    // One place among the sealed a restart names: the start's other
    // marks take rows.
    if (lent)
        bounded.maximum_restart_catalog = static_cast<std::uint32_t>(
          bounded.listed_unsealed() + 1);
    seastar::abort_source never;
    codec::cooperative_work apart{codec::limits::defaults(), never};
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto&) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto adoptable = access::bound::adoptable;
          const auto rows = access::available(table, adoptable);
          if (lent) {
              const restart_mark mark{1, take(append.wal_end())};
              require(
                table.seed_restart_marks(
                  static_cast<std::uint32_t>(rows + 1), mark, {})
                  == 0,
                "a start did not mark every sealed segment its catalog "
                "lists");
          } else {
              for (std::uint64_t generation = 11; generation != 11 + rows;
                   ++generation)
                  require(
                    take(table.adopt_recovered(
                      recovered_segment(spec, generation), {})),
                    "a segment a restart found unsealed was not taken in "
                    "while there was room");
              for (std::uint64_t generation = 11 + rows;
                   generation != 11 + 2 * rows;
                   ++generation)
                  require(
                    !take(table.adopt_recovered(
                      recovered_segment(spec, generation), {})),
                    "a segment a restart found unsealed was taken in past "
                    "the bound");
          }
          require(
            access::available(table, adoptable) == 0,
            "places were left among what a restart would take in");
          seastar::abort_source given_up;
          auto waiting = table.create(creation(spec, 1), apart, &given_up);
          co_await appends::yield_until(
            [&] {
                return waiting.available()
                       || access::waiters(table, adoptable) == 1;
            },
            "a creation neither ended nor waited for a place among what a "
            "restart would take in");
          const bool waited = !waiting.available();
          auto closing = table.close();
          const bool ended = co_await eventually<Clock>(
            drive, timer, [&] { return closing.available(); });
          if (!ended) given_up.request_abort();
          const auto made = co_await drive.lifecycle(std::move(waiting));
          take(co_await drive.lifecycle(std::move(closing)));
          require(
            waited,
            "a creation did not wait for a place among what a restart "
            "would take in");
          require(
            ended,
            "the table's close waited forever for a creation waiting among "
            "what a restart would take in");
          require(
            !made && made.error().code() == errc::closed,
            "a creation waiting when its table closed was not refused "
            "closed");
      });
}

// Removals beyond the bound on segments being removed wait, and go on in
// the order they were asked for. Failed segments hold no place among them:
// with as many failed, by a lost device and for want of space, as there are
// places, removals of other segments still go on, and the failed seal of
// the segment whose device had no room then runs.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> removals_wait_for_places(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_deleting = 1;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          std::vector<deletion_authorization> authorized;
          for (std::uint64_t generation = 1; generation <= 3; ++generation) {
              const auto sealed = co_await sealed_with_one<Clock>(
                table, append, spec, generation, budget, work, drive, timer);
              authorized.push_back(
                {appends::context(generation), *sealed.extent});
          }
          const auto lost = appends::context(4);
          const auto full = appends::context(5);
          const auto discarded = appends::context(6);
          for (std::uint64_t generation = 4; generation <= 6; ++generation) {
              const auto target = take(
                co_await drive.lifecycle(
                  table.create(creation(spec, generation), work)));
              co_await append_one<Clock>(
                append, target, 100, generation, budget, work, drive, timer);
          }
          static_cast<void>(table.fail(
            lost, file_failure_of(runtime::file_failure_detail::device_io)));
          static_cast<void>(table.fail(
            full, file_failure_of(runtime::file_failure_detail::no_space)));
          static_cast<void>(
            table.fail(discarded, failure_of(errc::resource_exhausted)));
          std::vector<seastar::future<segment_removal>> removals;
          removals.reserve(authorized.size());
          for (const auto& given : authorized)
              removals.push_back(table.remove(given));
          const bool waited = access::waiters(table, access::bound::deleting)
                              == 2;
          // A failed segment's removal keeps the place it held: it waits
          // for no place among those being removed.
          auto discarding = table.remove({discarded, std::nullopt});
          const bool discard_placed = access::waiters(
                                        table, access::bound::deleting)
                                      == 2;
          bool in_order = true;
          runtime::first_failure failed;
          for (std::size_t at = 0; at != removals.size(); ++at) {
              const auto gone = co_await drive.lifecycle(
                std::move(removals[at]));
              kept_in(failed, gone.failure);
              in_order = in_order && gone.gone
                         && !table.life(authorized[at].segment);
              for (std::size_t later = at + 1; later != removals.size();
                   ++later)
                  in_order
                    = in_order
                      && table.life(authorized[later].segment).has_value();
          }
          const auto thrown_away = co_await drive.lifecycle(
            std::move(discarding));
          take(failed.outcome());
          take(thrown_away.failure.outcome());
          require(waited, "removals beyond the bound did not wait");
          require(
            discard_placed && thrown_away.gone && !table.life(discarded),
            "a failed segment's removal waited for a place among those "
            "being removed, or was not done");
          require(
            in_order,
            "removals did not go on in the order they were asked for, or "
            "failed segments held their places");
          const auto end = co_await released_end<Clock>(
            table, full, drive, timer);
          const auto sealed = co_await drive.lifecycle(
            table.seal_failed(full, end, 1));
          take(sealed.failure.outcome());
          require(
            table.life(full) == segment_life::sealed
              && table.life(lost) == segment_life::failed,
            "the failed seal of a segment whose device had no room did not "
            "run");
      });
}

// The states a segment's owner holds for a while are waited out, and each
// waiter finds the owner again by its context: a seal of a failed segment
// asked at once after its failure waits for its release; sessions asked
// together on a fresh segment join the one open of its writer's read
// handle; a session asked while the segment seals is opened as it then is;
// a removal of an owner made for a reader waits until the device bears the
// reader's word out; a session asked while the segment is created waits
// for it to settle, and is told when the owner closes. A release that
// could not be started is answered at once with why.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> transient_states_waited(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](
        auto& table,
        auto& append,
        auto&
          work) -> seastar::
                  future<> {
                      using access = segment_table_test_access;
                      const auto first = segments::logical_origin().value();
                      seastar::abort_source never;
                      {
                          // Sealed at once after it failed.
                          const auto a = appends::context(1);
                          const auto target = take(
                            co_await drive.lifecycle(
                              table.create(creation(spec, 1), work)));
                          co_await append_one<Clock>(
                            append, target, 100, 1, budget, work, drive, timer);
                          const auto end = table.durable_position(a);
                          require(
                            static_cast<bool>(end),
                            "a writable segment has no durable end");
                          require(
                            table.fail(a, failure_of(errc::resource_exhausted))
                              == std::optional{segment_failure_kind::own},
                            "a segment's own failure was not its own");
                          // Its release waits on its device: asked before it
                          // ended.
                          const auto left = table.failed_boundary(a);
                          const bool releasing = left && !left->released;
                          const auto sealed = co_await drive.lifecycle(
                            table.seal_failed(a, *end, 1));
                          take(sealed.failure.outcome());
                          require(
                            releasing,
                            "a failure seal asked at once was asked after its "
                            "release ended");
                          require(
                            table.life(a) == segment_life::sealed
                              && sealed.expected
                              && table.durable_position(a)
                                   == std::optional{sealed.expected->extent
                                                      .coverage.bytes()
                                                      .end()},
                            "a failure seal asked at once was not sealed once "
                            "its "
                            "release ended");
                      }
                      const auto b = appends::context(2);
                      const auto fresh = take(
                        co_await drive.lifecycle(
                          table.create(creation(spec, 2), work)));
                      co_await append_one<Clock>(
                        append, fresh, 100, 2, budget, work, drive, timer);
                      std::vector<segment_reader> sessions;
                      sessions.reserve(80);
                      runtime::first_failure failed;
                      try {
                          // Sixty-four together on a fresh segment: one opens
                          // its writer's read handle, the rest join it.
                          constexpr std::size_t together = 64;
                          std::vector<std::unique_ptr<codec::cooperative_work>>
                            own;
                          std::vector<
                            seastar::future<runtime::result<segment_reader>>>
                            opening;
                          own.reserve(together);
                          opening.reserve(together);
                          const auto handles = budget.snapshot().handles;
                          for (std::size_t i = 0; i != together; ++i) {
                              own.push_back(
                                std::make_unique<codec::cooperative_work>(
                                  codec::limits::defaults(), never));
                              opening.push_back(table.open_session(
                                b, sight(first + 64), budget, *own.back()));
                          }
                          runtime::first_failure refused;
                          for (auto& one : opening) {
                              auto opened = co_await drive.lifecycle(
                                std::move(one));
                              if (opened)
                                  sessions.push_back(std::move(*opened));
                              else
                                  refused.observe(opened.error());
                          }
                          take(refused.outcome());
                          const auto opened_handles = budget.snapshot().handles
                                                      - handles;
                          const auto read = co_await read_all(
                            sessions.front(), first, drive);
                          require(
                            table.sessions(b) == together
                              && begins(read, {100}),
                            "sessions opened together on a fresh segment were "
                            "not all "
                            "let in");
                          require(
                            opened_handles <= 1,
                            "sessions opened together on a fresh segment did "
                            "not join one open of its writer's read handle");
                          // A seal moves as many as its generation lends pins
                          // to.
                          sessions.clear();

                          // Asked again and again while it seals: each is let
                          // in, at whatever point of the seal it comes.
                          auto sealing = table.seal(b);
                          std::size_t during = 0;
                          runtime::first_failure turned_away;
                          while (!sealing.available() && during != 8) {
                              auto opened = co_await drive.lifecycle(
                                table.open_session(
                                  b, sight(first + 64), budget, work));
                              if (opened)
                                  sessions.push_back(std::move(*opened));
                              else
                                  turned_away.observe(opened.error());
                              ++during;
                          }
                          const auto sealed = co_await drive.lifecycle(
                            std::move(sealing));
                          take(sealed.failure.outcome());
                          take(turned_away.outcome());
                          bool each = !sessions.empty();
                          bool whole = true;
                          for (auto& one : sessions) {
                              const auto read = co_await read_all(
                                one, first, drive);
                              each = each && begins(read, {100});
                              whole = whole
                                      && read.stop
                                           == segment_read_stop::end_of_segment;
                          }
                          require(
                            during != 0
                              && table.life(b) == segment_life::sealed,
                            "no session was asked while its segment sealed");
                          require(
                            each,
                            "a session asked while its segment sealed does not "
                            "read it");
                          require(
                            whole,
                            "a session asked while its segment sealed does not "
                            "read to "
                            "its sealed end");
                          sessions.clear();

                          // Its owner made again for a reader: a removal waits
                          // until the device bears the reader's word out.
                          const auto kept = *sealed.expected;
                          take(
                            co_await drive.lifecycle(table.close_segment(b)));
                          auto reopened = table.open_session(
                            b, sight(first + 64), budget, work, &kept);
                          // Its owner is made once the open has its place,
                          // which may be in a later task.
                          co_await appends::yield_until(
                            [&] {
                                return table.life(b).has_value()
                                       || reopened.available();
                            },
                            "an open of a sealed segment neither made its "
                            "owner nor ended");
                          const bool made = table.life(b).has_value();
                          // The simulated device keeps the generation's open
                          // waiting until the case drives it, so its owner is
                          // unproved here; a native device may have borne the
                          // reader's word out already, and then nothing
                          // waits.
                          const bool unproved = access::unproved(table, b);
                          auto removing = table.remove({b, *sealed.extent});
                          const bool held_back
                            = made
                              && (!unproved || access::owner_waiters(table, b) == 1);
                          auto opened = co_await drive.lifecycle(
                            std::move(reopened));
                          const auto gone = co_await drive.lifecycle(
                            std::move(removing));
                          take(gone.failure.outcome());
                          require(
                            held_back,
                            "a removal of an owner made for a reader did not "
                            "wait");
                          require(
                gone.gone && !table.life(b)
                  && (!opened || opened->revoked()
                      || opened->bounds().sealed.has_value()),
                "a removal that waited for a reader's open did not remove "
                "the segment");
                      } catch (...) {
                          failed.observe(std::current_exception());
                      }
                      sessions.clear();
                      take(failed.outcome());
                      {
                          // A session asked while its segment is created waits;
                          // the owner's close tells it.
                          const auto c = appends::context(3);
                          codec::cooperative_work apart{
                            codec::limits::defaults(), never};
                          codec::cooperative_work aside{
                            codec::limits::defaults(), never};
                          auto creating = table.create(
                            creation(spec, 3), apart);
                          auto waiting = table.open_session(
                            c, sight(first + 64), budget, aside);
                          const bool waited = table.life(c)
                                                == segment_life::creating
                                              && access::owner_waiters(table, c)
                                                   == 1
                                              && !waiting.available();
                          auto closing = table.close_segment(c);
                          static_cast<void>(
                            co_await drive.lifecycle(std::move(creating)));
                          const auto closed = co_await drive.lifecycle(
                            std::move(closing));
                          const auto told = co_await drive.lifecycle(
                            std::move(waiting));
                          take(closed);
                          require(
                            waited,
                            "a session asked while its segment was created did "
                            "not "
                            "wait");
                          require(
                !told
                  && (told.error().code() == errc::closed
                      || told.error().code() == errc::not_found)
                  && !table.life(c),
                "a session that waited on an owner was not told when it "
                "closed");
                      }
                      {
                          // Its release could not be started: the seal is
                          // answered at once with why.
                          const auto d = appends::context(4);
                          const auto target = take(
                            co_await drive.lifecycle(
                              table.create(creation(spec, 4), work)));
                          co_await append_one<Clock>(
                            append, target, 100, 4, budget, work, drive, timer);
                          auto& injector
                            = seastar::memory::local_failure_injector();
                          injector.fail_after(0);
                          static_cast<void>(table.fail(
                            d, failure_of(errc::resource_exhausted)));
                          const bool injected = injector.failed();
                          injector.cancel();
                          auto asked = table.seal_failed(
                            d, runtime::file_position{}, 4);
                          if (injected) {
                              require(
                                asked.available(),
                                "a failure seal whose release could not start "
                                "waited");
                              const auto answer = co_await drive.lifecycle(
                                std::move(asked));
                              require(
                                answer.failure.error()
                                  && answer.failure.error()->code()
                                       == errc::resource_exhausted
                                  && !answer.decided
                                  && table.life(d) == segment_life::failed,
                                "a failure seal whose release could not start "
                                "was not "
                                "answered with why");
                          } else {
                              // Nothing could be failed here: the release ran.
                              static_cast<void>(
                                co_await drive.lifecycle(std::move(asked)));
                          }
                          take(
                            co_await drive.lifecycle(table.close_segment(d)));
                      }
                  });
}

// With one seal slot, a roll's seal of a segment queued for the slot while
// the segment fails, and the failure seal asked for it after, both
// complete: every seal takes its slot before its owner's turn, so the
// failure seal never holds the turn the roll's seal waits for. `seed`
// chooses the order and the steps between.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> seal_slot_before_turn(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::uint64_t seed) {
    auto bounded = configuration();
    bounded.maximum_seals = 1;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          // The case's own seeded stream: the same draws everywhere.
          std::uint64_t state = seed * 0x9e3779b97f4a7c15ULL + 1;
          const auto draw = [&state] {
              state ^= state << 13;
              state ^= state >> 7;
              state ^= state << 17;
              return state;
          };
          const auto x = appends::context(1);
          const auto a = appends::context(2);
          for (std::uint64_t generation = 1; generation <= 2; ++generation) {
              const auto target = take(
                co_await drive.lifecycle(
                  table.create(creation(spec, generation), work)));
              co_await append_one<Clock>(
                append, target, 100, generation, budget, work, drive, timer);
          }
          auto slot = co_await access::hold_seal_slot(table);
          const bool queued_first = draw() % 2 == 0;
          const bool other_too = draw() % 2 == 0;
          std::optional<seastar::future<segment_sealed>> roll, other;
          if (queued_first) roll.emplace(table.seal(a));
          if (other_too) other.emplace(table.seal(x));
          co_await pass<Clock>(drive, timer, draw() % 3);
          static_cast<void>(
            table.fail(a, failure_of(errc::resource_exhausted)));
          if (!queued_first) roll.emplace(table.seal(a));
          const auto end = co_await released_end<Clock>(table, a, drive, timer);
          auto sealing = table.seal_failed(a, end, seed);
          co_await pass<Clock>(drive, timer, draw() % 3);
          // It takes its place among the sealed a restart names first, and
          // may be resumed from there in a later task: it is waited for at
          // the slot, not taken to be there. The seals waiting there then
          // are the failure seal, the roll's when it was asked before the
          // failure (one asked after is refused at once), and x's.
          const auto at_slot = std::size_t{1} + (queued_first ? 1U : 0U)
                               + (other_too ? 1U : 0U);
          const auto queued = [&] {
              return sealing.available()
                     || access::waiters(table, access::bound::seals) == at_slot;
          };
          co_await appends::yield_until(
            queued, "a failure seal neither ended nor waited for a slot");
          const bool waited = !sealing.available()
                              && access::waiters(table, access::bound::seals)
                                   == at_slot;
          slot.return_all();
          const auto rolled = co_await drive.lifecycle(std::move(*roll));
          const auto sealed = co_await drive.lifecycle(std::move(sealing));
          runtime::first_failure failed;
          kept_in(failed, sealed.failure);
          if (other)
              kept_in(
                failed, (co_await drive.lifecycle(std::move(*other))).failure);
          take(failed.outcome());
          require(waited, "a failure seal did not wait for the seal slot");
          require(
            rolled.failure.failed() && sealed.expected
              && table.life(a) == segment_life::sealed
              && (!other_too || table.life(x) == segment_life::sealed),
            "a roll's seal and its segment's failure seal did not both "
            "complete with one seal slot");
      });
}

// A wait that is given up changes nothing: a creation waiting for a
// writable place, a preparation waiting for a prepared one, an activation
// waiting for a writable one, a removal waiting for a place among those
// being removed and a session waiting for its segment's creation are each
// refused with the abort, holding nothing and leaving nothing, and what
// they waited for is as it was. No wait allocates: a call that waits
// allocates what one refused at once does, and an abort that ends it
// allocates nothing.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> given_up_waits(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_writable = 2;
    bounded.maximum_prepared = 1;
    bounded.maximum_deleting = 1;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          using bound = segment_table_test_access::bound;
          const auto mallocs = [] {
#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
              return seastar::memory::stats().mallocs();
#else
              return std::uint64_t{0};
#endif
          };
          const auto aborted = [](const auto& refused) {
              return !refused && refused.error().code() == errc::aborted;
          };
          const auto a = appends::context(1);
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          co_await append_one<Clock>(
            append, target, 100, 1, budget, work, drive, timer);
          static_cast<void>(take(
            co_await drive.lifecycle(table.create(creation(spec, 7), work))));
          take(
            co_await drive.lifecycle(table.prepare(creation(spec, 2), work)));
          seastar::abort_source never;
          {
              // A creation and an activation wait for a writable place, a
              // preparation for the prepared place.
              runtime::deadline_abort_source giving_up;
              codec::cooperative_work one{codec::limits::defaults(), never};
              codec::cooperative_work two{codec::limits::defaults(), never};
              codec::cooperative_work three{codec::limits::defaults(), never};
              const auto before_refused = mallocs();
              auto refused_now = table.create(creation(spec, 1), one);
              const auto refused_allocations = mallocs() - before_refused;
              const auto before_waiting = mallocs();
              auto creating = table.create(creation(spec, 3), two, &giving_up);
              const auto waiting_allocations = mallocs() - before_waiting;
              auto activating = table.activate(
                appends::context(2),
                {.logical_origin = model::range_logical_end{500}},
                three,
                &giving_up);
              codec::cooperative_work four{codec::limits::defaults(), never};
              auto preparing = table.prepare(
                creation(spec, 4), four, &giving_up);
              const bool waited
                = refused_now.available() && !creating.available()
                  && !activating.available() && !preparing.available()
                  && access::waiters(table, bound::writable) == 2
                  && access::waiters(table, bound::prepared) == 1;
              // Warmed up: the shard makes its cached abort once, at its
              // first use.
              static_cast<void>(runtime::operation_aborted());
              const auto before_abort = mallocs();
              giving_up.request_abort();
              const auto abort_allocations = mallocs() - before_abort;
              const auto now = co_await drive.lifecycle(std::move(refused_now));
              const auto created = co_await drive.lifecycle(
                std::move(creating));
              const auto activated = co_await drive.lifecycle(
                std::move(activating));
              const auto prepared = co_await drive.lifecycle(
                std::move(preparing));
              require(
                waited,
                "a creation, an activation or a preparation did not wait");
              require(
                !now && now.error().code() == errc::already_exists
                  && aborted(created) && aborted(activated) && aborted(prepared)
                  && !table.life(appends::context(3))
                  && !table.life(appends::context(4))
                  && table.life(appends::context(2)) == segment_life::prepared
                  && access::waiters(table, bound::writable) == 0
                  && access::waiters(table, bound::adoptable) == 0
                  && access::waiters(table, bound::prepared) == 0
                  && access::available(table, bound::writable) == 0
                  && access::available(table, bound::prepared) == 0
                  && access::available(table, bound::adoptable) == 2
                  && access::available(table, bound::creations)
                       == configuration().maximum_creations,
                "a wait given up had an effect or held a place");
              require(
                waiting_allocations == refused_allocations
                  && abort_allocations == 0,
                "a wait allocated");
          }
          {
              // A removal waits for the place a removal in flight holds.
              const auto sealed = co_await drive.lifecycle(table.seal(a));
              take(sealed.failure.outcome());
              const auto other = co_await sealed_with_one<Clock>(
                table, append, spec, 5, budget, work, drive, timer);
              runtime::deadline_abort_source giving_up;
              auto first_removal = table.remove({a, *sealed.extent});
              auto waiting = table.remove(
                {appends::context(5), *other.extent}, nullptr, &giving_up);
              const bool waited = access::waiters(table, bound::deleting) == 1
                                  && !waiting.available();
              giving_up.request_abort();
              const auto refused = co_await drive.lifecycle(std::move(waiting));
              const auto gone = co_await drive.lifecycle(
                std::move(first_removal));
              take(gone.failure.outcome());
              require(waited, "a removal beyond the bound did not wait");
              require(
                refused.failure.error()
                  && refused.failure.error()->code() == errc::aborted
                  && table.life(appends::context(5)) == segment_life::sealed
                  && gone.gone
                  && access::available(table, bound::deleting) == 1,
                "a removal given up had an effect");
          }
          {
              // A session waits for its segment's creation.
              const auto c = appends::context(6);
              runtime::deadline_abort_source giving_up;
              codec::cooperative_work apart{codec::limits::defaults(), never};
              codec::cooperative_work aside{codec::limits::defaults(), never};
              auto creating = table.create(creation(spec, 6), apart);
              auto waiting = table.open_session(
                c, sight(500), budget, aside, nullptr, &giving_up);
              const bool waited = access::owner_waiters(table, c) == 1;
              giving_up.request_abort();
              const auto refused = co_await drive.lifecycle(std::move(waiting));
              static_cast<void>(
                take(co_await drive.lifecycle(std::move(creating))));
              require(
                waited, "a session did not wait for its segment's creation");
              require(
                aborted(refused) && table.sessions(c) == 0
                  && access::owner_waiters(table, c) == 0
                  && table.life(c) == segment_life::writable,
                "a session given up had an effect");
          }
      });
}

// One reader's way through sealed segments the table may hold no owner
// for: one session at a time, each let go before the next is opened. A
// session the table let go while it was idle, and an open turned away by an
// owner being let go, are opened again, as a reader reopens on closed. True
// once every segment read to its end. Its caller drives the environment.
template<typename Table>
seastar::future<bool> read_through(
  Table& table,
  std::span<const sealed_segment_expectation> kept,
  std::size_t from,
  workload_budget& budget,
  codec::cooperative_work& work,
  runtime::first_failure& why,
  std::size_t& most_sealed) {
    const auto first = segments::logical_origin().value();
    for (std::size_t step = 0; step != kept.size(); ++step) {
        const auto& sealed = kept[(from + step) % kept.size()];
        bool read = false;
        for (std::size_t attempt = 0; attempt != 64 && !read; ++attempt) {
            auto opened = co_await table.open_session(
              sealed.descriptor.segment,
              sight(first + 64),
              budget,
              work,
              &sealed);
            most_sealed = std::max(most_sealed, table.open_sealed());
            // An owner being let go for another reader's open turns this
            // one away as closed: it opens again.
            if (!opened && opened.error().code() == errc::closed) continue;
            if (!opened) {
                why.observe(opened.error());
                co_return false;
            }
            seastar::abort_source asking;
            const auto whole = co_await opened->read(
              {{model::range_logical_end{first}, std::nullopt},
               byte_count{1_MiB},
               true},
              asking);
            read = begins(whole, {100})
                   && whole.stop == segment_read_stop::end_of_segment;
            if (!read && !ended(whole)) {
                why.observe(
                  whole.error.value_or(detail::path_error(errc::out_of_range)));
                co_return false;
            }
        }
        // Let go before every one of its reads: never done.
        if (!read) {
            why.observe(detail::path_error(errc::timed_out));
            co_return false;
        }
    }
    co_return true;
}

// Readers through more sealed segments than the table keeps owners for,
// each closing its session before it opens the next: every reader reads
// every segment, whatever the table let go meanwhile, and the table never
// holds more sealed owners than its bound, as each open finds it.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> sealed_room_shared(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    constexpr std::size_t segments_read = 3;
    constexpr std::size_t readers = 4;
    auto bounded = configuration();
    bounded.maximum_open_sealed = 2;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          std::vector<sealed_segment_expectation> kept;
          kept.reserve(segments_read);
          for (std::uint64_t generation = 1; generation <= segments_read;
               ++generation) {
              const auto sealed = co_await sealed_with_one<Clock>(
                table, append, spec, generation, budget, work, drive, timer);
              kept.push_back(*sealed.expected);
          }
          // Their owners let go: every reader opens them again.
          for (std::uint64_t generation = 1; generation <= segments_read;
               ++generation)
              if (table.life(appends::context(generation)))
                  take(
                    co_await drive.lifecycle(
                      table.close_segment(appends::context(generation))));
          seastar::abort_source never;
          std::vector<std::unique_ptr<codec::cooperative_work>> own;
          std::vector<seastar::future<bool>> reading;
          std::array<runtime::first_failure, readers> why{};
          std::size_t most_sealed = 0;
          own.reserve(readers);
          reading.reserve(readers);
          for (std::size_t reader = 0; reader != readers; ++reader) {
              own.push_back(
                std::make_unique<codec::cooperative_work>(
                  codec::limits::defaults(), never));
              reading.push_back(read_through(
                table,
                std::span<const sealed_segment_expectation>{kept},
                reader,
                budget,
                *own.back(),
                why[reader],
                most_sealed));
          }
          auto done = co_await drive.lifecycle(
            seastar::when_all(reading.begin(), reading.end()));
          bool every = true;
          for (auto& one : done)
              every = one.get() && every;
          for (const auto& failed : why)
              take(failed.outcome());
          require(
            every && table.open_sealed() <= bounded.maximum_open_sealed
              && most_sealed <= bounded.maximum_open_sealed
              && segment_table_test_access::room_waiters(table) == 0,
            "a reader through more sealed segments than the table keeps "
            "did not read them all, or the bound was passed");
      });
}

// An open that lets an idle sealed owner go for its place, where that
// owner's close cannot begin, is refused for want of the place and changes
// nothing: the owner stays among the sealed and points at nothing of the
// open, the place it was to free is given up, and the next open takes a
// free place without letting any owner go. The close cannot begin because
// the join it makes is an allocation, failed here by the allocator's
// injector: the open first copies what its caller holds the segment to be,
// whose allocations are counted on a copy of the same, and the next one is
// the close's.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> sealed_room_close_unbegun(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
    auto bounded = configuration();
    bounded.maximum_open_sealed = 2;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto c = appends::context(3);
          const auto first = segments::logical_origin().value();
          const auto kept_a
            = *(co_await sealed_with_one<Clock>(
                  table, append, spec, 1, budget, work, drive, timer))
                 .expected;
          static_cast<void>(co_await sealed_with_one<Clock>(
            table, append, spec, 2, budget, work, drive, timer));
          take(co_await drive.lifecycle(table.close_segment(a)));
          static_cast<void>(co_await sealed_with_one<Clock>(
            table, append, spec, 3, budget, work, drive, timer));
          require(
            !table.life(a) && table.life(b) == segment_life::sealed
              && table.life(c) == segment_life::sealed
              && table.open_sealed() == 2 && access::arriving(table) == 0,
            "the table did not hold the two sealed owners its bound keeps");
          auto& injector = seastar::memory::local_failure_injector();
          // What the open allocates before the close of the owner it lets
          // go: its copy of `kept_a`.
          const auto counted = injector.alloc_count();
          {
              std::optional<sealed_segment_expectation> copy;
              copy.emplace(kept_a);
          }
          const auto copying = injector.alloc_count() - counted;
          // Where the failure lands: inside the close of the owner chosen,
          // once its eviction has taken the place.
          bool landed = false;
          std::optional<seastar::future<runtime::result<segment_reader>>>
            opening;
          injector.run_with_callback(
            [&] {
                landed = access::evicting(table, b)
                         && access::arriving(table) == 1;
                throw std::bad_alloc();
            },
            [&] {
                injector.fail_after(copying);
                opening.emplace(table.open_session(
                  a, sight(first + 64), budget, work, &kept_a));
                injector.cancel();
            });
          bool thrown = false;
          std::optional<runtime::result<segment_reader>> answered;
          try {
              answered.emplace(co_await drive.lifecycle(std::move(*opening)));
          } catch (...) {
              thrown = true;
          }
          // Checked once what follows has run: a place that stayed taken
          // shows as an owner let go with a place free.
          const bool unpointed = !access::evicting(table, b);
          const bool given_up = access::arriving(table) == 0;
          const bool stayed = table.life(b) == segment_life::sealed
                              && table.life(c) == segment_life::sealed
                              && !table.life(a);
          const bool refused = answered && !*answered
                               && answered->error().code()
                                    == errc::resource_exhausted;
          answered.reset();
          // One place free: the next open takes it and lets nobody go.
          take(co_await drive.lifecycle(table.close_segment(c)));
          {
              auto session = take(
                co_await drive.lifecycle(table.open_session(
                  a, sight(first + 64), budget, work, &kept_a)));
              const auto whole = co_await read_all(session, first, drive);
              require(
                begins(whole, {100})
                  && whole.stop == segment_read_stop::end_of_segment,
                "a segment opened after a close that could not begin did "
                "not read");
          }
          const bool kept_b = table.life(b) == segment_life::sealed
                              && table.life(a) == segment_life::sealed;
          require(
            landed,
            "the injected failure did not land in the close of the owner "
            "chosen to be let go");
          require(
            unpointed && given_up,
            "an owner whose close could not begin still points at the open "
            "that chose it, or the place it was to free stayed taken");
          require(
            stayed,
            "an owner whose close could not begin left the sealed, or "
            "another went");
          require(
            !thrown && refused,
            "an open whose chosen owner could not be let go was not refused "
            "for want of the place");
          require(
            kept_b,
            "with a place free among the sealed, an open let another owner "
            "go");
      });
#else
    // No allocation can be failed at a chosen point in this build.
    static_cast<void>(files);
    static_cast<void>(owner);
    static_cast<void>(spec);
    static_cast<void>(budget);
    static_cast<void>(drive);
    static_cast<void>(timer);
    co_return;
#endif
}

// A seal that finds no place among the sealed leaves its owner sealed and
// closing, and the owner keeps the place it held among what a restart would
// take in until it goes: a creation waiting for one is not granted it while
// the owner is still in the table, so the table never holds more owners
// than its rows. Every place among the sealed is held by an owner with a
// session opened and not yet read, and the case holds the sealed owner as
// a caller inside it would, so that its close waits for the case.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> sealed_surplus_keeps_its_place(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_open_sealed = 1;
    bounded.maximum_writable = 1;
    bounded.maximum_creations = 1;
    seastar::abort_source never;
    codec::cooperative_work apart{codec::limits::defaults(), never};
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto adoptable = access::bound::adoptable;
          const auto s = appends::context(1);
          const auto a = appends::context(2);
          const auto c = appends::context(3);
          const auto first = segments::logical_origin().value();
          static_cast<void>(co_await sealed_with_one<Clock>(
            table, append, spec, 1, budget, work, drive, timer));
          // In use: opened, and not yet asked for a read.
          auto held = take(
            co_await drive.lifecycle(
              table.open_session(s, sight(first + 64), budget, work)));
          const auto to_a = take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work)));
          co_await append_one<Clock>(
            append, to_a, 100, 2, budget, work, drive, timer);
          require(
            take(table.adopt_recovered(recovered_segment(spec, 11), {}))
              && access::available(table, adoptable) == 0,
            "places were left among what a restart would take in");
          auto waiting = table.create(creation(spec, 3), apart);
          co_await appends::yield_until(
            [&] {
                return waiting.available()
                       || access::waiters(table, adoptable) == 1;
            },
            "a creation neither ended nor waited for a place among what a "
            "restart would take in");
          const bool waited = !waiting.available();
          auto inside = std::optional{access::hold_inside(table, a)};
          const auto sealed = co_await drive.lifecycle(table.seal(a));
          // While the owner its seal could not place is in the table, the
          // creation waits.
          const bool kept = table.life(a) == segment_life::sealed
                            && access::waiters(table, adoptable) == 1
                            && access::available(table, adoptable) == 0;
          inside.reset();
          const auto made = co_await drive.lifecycle(std::move(waiting));
          take(sealed.failure.outcome());
          require(
            waited,
            "a creation did not wait for a place among what a restart "
            "would take in");
          require(
            sealed.extent && table.life(s) == segment_life::sealed,
            "a seal with no place among the sealed did not seal, or another "
            "owner was let go");
          require(
            kept,
            "an owner sealed with no place among the sealed gave its place "
            "among what a restart would take in before it went");
          require(
            made && !table.life(a) && table.life(c) == segment_life::writable,
            "a creation that waited was not made once the owner sealed with "
            "no place went");
          static_cast<void>(held);
      });
}

// With every place among the sealed taken, a seal lets go of the owner that
// was used longest ago, which is not the one sealed first once a session was
// opened on that one since.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> sealed_room_evicts_longest_unused(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_open_sealed = 2;
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto c = appends::context(3);
          const auto first = segments::logical_origin().value();
          for (std::uint64_t generation = 1; generation <= 2; ++generation)
              static_cast<void>(co_await sealed_with_one<Clock>(
                table, append, spec, generation, budget, work, drive, timer));
          {
              auto session = take(
                co_await drive.lifecycle(
                  table.open_session(a, sight(first + 64), budget, work)));
              const auto whole = co_await read_all(session, first, drive);
              require(
                begins(whole, {100}),
                "a sealed segment's session read nothing");
          }
          static_cast<void>(co_await sealed_with_one<Clock>(
            table, append, spec, 3, budget, work, drive, timer));
          require(
            table.life(a) == segment_life::sealed && !table.life(b)
              && table.life(c) == segment_life::sealed,
            "a seal let go of another owner than the one used longest ago");
      });
}

// An open waiting for a place among the sealed that is given up holds
// nothing and leaves nothing, and the open waiting behind it takes the
// place that frees. Every place is held by an owner with a session opened
// and not yet read until the case lets it go.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> sealed_room_wait_given_up(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_open_sealed = 1;
    seastar::abort_source never;
    codec::cooperative_work apart{codec::limits::defaults(), never};
    codec::cooperative_work aside{codec::limits::defaults(), never};
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          const auto first = segments::logical_origin().value();
          const auto kept_a
            = *(co_await sealed_with_one<Clock>(
                  table, append, spec, 1, budget, work, drive, timer))
                 .expected;
          static_cast<void>(co_await sealed_with_one<Clock>(
            table, append, spec, 2, budget, work, drive, timer));
          std::optional<segment_reader> held{take(
            co_await drive.lifecycle(
              table.open_session(b, sight(first + 64), budget, work)))};
          require(
            !table.life(a) && table.life(b) == segment_life::sealed,
            "the table did not hold the one sealed owner its bound keeps");
          seastar::abort_source given_up;
          auto giving_up = table.open_session(
            a, sight(first + 64), budget, apart, &kept_a, &given_up);
          auto behind = table.open_session(
            a, sight(first + 64), budget, aside, &kept_a);
          co_await appends::yield_until(
            [&] { return access::room_waiters(table) == 2; },
            "two opens did not wait for a place among the sealed");
          given_up.request_abort();
          const auto refused = co_await drive.lifecycle(std::move(giving_up));
          const bool left = access::room_waiters(table) == 1
                            && access::arriving(table) == 0
                            && table.life(b) == segment_life::sealed;
          held.reset();
          auto opened = co_await drive.lifecycle(std::move(behind));
          require(
            !refused && refused.error().code() == errc::aborted,
            "an open given up while it waited for a place among the sealed "
            "was not refused with the abort");
          require(
            left,
            "an open given up while it waited for a place left something, "
            "or held a place");
          require(
            opened.has_value(),
            "the open waiting behind one given up did not take the place "
            "that freed");
          const auto whole = co_await read_all(*opened, first, drive);
          require(
            begins(whole, {100}) && !table.life(b),
            "the open waiting behind one given up did not read, or its "
            "place was not the idle owner's");
      });
}

// Lookups of what a sealed segment's summary of completed results holds,
// through the table's owner of the segment and the shard's page cache. A
// segment not yet sealed answers from the builder its appends feed; once
// sealed, every batch it kept is found as it was stored, from its summary,
// and a batch or a stream it did not keep is told apart from no summary at
// all. The first lookups after the table sealed it
// read no directory, and one lookup reads at most one page; lookups asked
// together read each page once. Brought cold from what its caller holds it
// to be, the summary's first lookups read each page once, and a thousand of
// them asked together hold no more pins of its root than the cache runs
// loads. No lookup opens a generation of its own, and one whose caller
// leaves leaves the read going for the others.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> sealed_retry_lookups(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::size_t together = 1000) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](
        auto& table,
        auto& append,
        auto&
          work) -> seastar::
                  future<> {
                      using access = segment_table_test_access;
                      const auto a = appends::context(1);
                      // Pages of a few dozen facts, so that the summary has
                      // several.
                      auto made = creation(spec, 1);
                      made.writer.metadata.metadata_bytes = byte_count{8_KiB};
                      const auto target = take(
                        co_await drive.lifecycle(table.create(made, work)));
                      // Every stream's last facts, as many as a segment keeps
                      // of one.
                      constexpr std::uint64_t streams = 16;
                      std::vector<completed_retry> facts;
                      facts.reserve(streams * default_retry_depth);
                      std::uint64_t logical = 100;
                      for (std::uint64_t round = 0;
                           round != default_retry_depth;
                           ++round)
                          for (std::uint64_t stream = 1; stream <= streams;
                               ++stream) {
                              auto stages = append.append(
                                target,
                                co_await appends::request(
                                  appends::child_wire(logical++, 1, stream),
                                  budget,
                                  work),
                                work);
                              facts.push_back(
                                appends::completed_fact(
                                  appends::durable(
                                    co_await appends::settle(
                                      std::move(stages), drive))));
                          }
                      co_await appends::covered<Clock>(append, drive, timer);
                      const auto is
                        = [](
                            const runtime::result<retry_answer>& answer,
                            retry_answer_state state,
                            const completed_retry* fact = nullptr,
                            retry_holder from = retry_holder::sealed) {
                              return answer && answer->state == state
                     && answer->from == from
                     && (fact == nullptr ? !answer->fact
                                         : answer->fact == *fact);
                          };
                      const auto stream_of = [&](std::uint64_t stream) {
                          return retry_prefix::of(facts[stream - 1].id());
                      };
                      // The newest fact of each stream is of the last round.
                      const auto newest = [&](std::uint64_t stream) {
                          return &facts
                            [(default_retry_depth - 1) * streams + stream - 1];
                      };
                      const auto unknown = [&] {
                          const auto id = facts.front().id();
                          return model::batch_id::make(
                                   id.producer(),
                                   id.epoch(),
                                   id.stream(),
                                   model::batch_sequence{
                                     id.sequence().value() + 100'000})
                            .value();
                      }();
                      require(
                        is(
                          co_await drive.lifecycle(
                            table.find_retry(a, facts.front().id())),
                          retry_answer_state::fact,
                          &facts.front(),
                          retry_holder::appending)
                          && is(
                            co_await drive.lifecycle(
                              table.find_retry(a, unknown)),
                            retry_answer_state::absent,
                            nullptr,
                            retry_holder::appending),
                        "a segment not sealed did not answer from the builder "
                        "its appends feed");
                      const auto sealed = co_await drive.lifecycle(
                        table.seal(a));
                      take(sealed.failure.outcome());
                      require(
                        sealed.retry.has_value(),
                        "the seal published no retry summary");
                      const auto pages = sealed.retry->pages().value();
                      require(
                        pages >= 3, "the summary does not span several pages");
                      // Its seal left the directory: the first lookup reads one
                      // page.
                      require(
                        access::retry_pages_read(table, a) == 0,
                        "the seal's directory was read from the device");
                      require(
                        is(
                          co_await drive.lifecycle(
                            table.find_retry(a, facts[0].id())),
                          retry_answer_state::fact,
                          &facts[0]),
                        "a kept batch was not found");
                      require(
                        access::retry_pages_read(table, a) == 1,
                        "a lookup after the seal read more than one page");
                      const auto handles = budget.snapshot().handles;
                      require(
                        is(
                          co_await drive.lifecycle(
                            table.find_retry(a, unknown)),
                          retry_answer_state::absent)
                          && is(
                            co_await drive.lifecycle(
                              table.find_stream_last(a, stream_of(1))),
                            retry_answer_state::fact,
                            newest(1))
                          && is(
                            co_await drive.lifecycle(
                              table.find_stream_last(a, stream_of(streams))),
                            retry_answer_state::fact,
                            newest(streams)),
                        "a summary answered wrong");
                      {
                          // A stream the segment never took.
                          auto other = stream_of(1);
                          other.stream
                            = model::producer_stream_id::make(999).value();
                          require(
                            is(
                              co_await drive.lifecycle(
                                table.find_stream_last(a, other)),
                              retry_answer_state::absent),
                            "a stream with no fact answered one");
                      }
                      {
                          // Lookups asked together of one page read it at most
                          // once for all of them, and every lookup asked
                          // together of it once it is read reads nothing: a
                          // lookup that did not join the read in flight
                          // reads the page again.
                          const auto* middle = newest(streams / 2);
                          bool every = true;
                          std::uint64_t first_reads = 0, again = 0;
                          for (const bool warm : {false, true}) {
                              const auto before = access::retry_pages_read(
                                table, a);
                              const auto loads
                                = access::cache(table).snapshot().loads;
                              std::vector<
                                seastar::future<runtime::result<retry_answer>>>
                                asked;
                              asked.reserve(streams);
                              for (std::uint64_t n = 0; n != streams; ++n)
                                  asked.push_back(
                                    table.find_retry(a, middle->id()));
                              for (auto& one : asked)
                                  every = every
                                          && is(
                                            co_await drive.lifecycle(
                                              std::move(one)),
                                            retry_answer_state::fact,
                                            middle);
                              const auto read = access::retry_pages_read(
                                                  table, a)
                                                - before;
                              every = every
                                      && access::cache(table).snapshot().loads
                                             - loads
                                           == read;
                              (warm ? again : first_reads) = read;
                          }
                          require(
                            every && first_reads <= 1 && again == 0,
                            "lookups asked together of one page read it more "
                            "than once");
                      }
                      require(
                        budget.snapshot().handles == handles
                          && access::generation_pins(table, a) != 0,
                        "a lookup opened a generation of its own");
                      // Brought cold, from what its caller holds it to be.
                      const auto kept = table.expectation(a);
                      require(
                        kept.has_value(),
                        "a sealed segment has no expectation");
                      take(co_await drive.lifecycle(table.close_segment(a)));
                      require(!table.life(a), "a closed sealed owner stayed");
                      const auto expected = *kept;
                      std::vector<
                        seastar::future<runtime::result<retry_answer>>>
                        asked;
                      asked.reserve(together);
                      runtime::deadline_abort_source leaving;
                      std::uint32_t peak_root = 0;
                      const auto sample = [&] {
                          peak_root = std::max(
                            peak_root, access::retry_root_pins(table, a));
                      };
                      for (std::size_t n = 0; n != together; ++n) {
                          const auto& fact = facts[n % facts.size()];
                          asked.push_back(table.find_retry(
                            a,
                            fact.id(),
                            &expected,
                            n == 1 ? &leaving : nullptr));
                          sample();
                      }
                      leaving.request_abort();
                      // The environment runs in small steps, and the pins are
                      // looked at between them, while the reads are in flight.
                      // Few enough steps for a simulated timer's trace.
                      constexpr runtime::monotonic_duration step{1'000'000};
                      for (unsigned steps = 0; steps != 1'000; ++steps) {
                          if (std::ranges::all_of(asked, [](const auto& one) {
                                  return one.available();
                              }))
                              break;
                          co_await appends::probe(
                            drive,
                            timer,
                            Clock::now().checked_add(step).value());
                          sample();
                      }
                      std::size_t answered = 0, left = 0;
                      for (std::size_t n = 0; n != together; ++n) {
                          const auto& fact = facts[n % facts.size()];
                          const auto answer = co_await drive.lifecycle(
                            std::move(asked[n]));
                          if (n == 1) {
                              if (
                                !answer
                                && answer.error().code() == errc::aborted)
                                  ++left;
                              continue;
                          }
                          if (is(answer, retry_answer_state::fact, &fact))
                              ++answered;
                      }
                      std::printf(
                        "sealed retry lookups: %zu asked together, peak retry "
                        "root pins "
                        "%" PRIu32 " of %" PRIu32 " load slots\n",
                        together,
                        peak_root,
                        default_cache_load_slots);
                      require(
                        answered == together - 1 && left == 1
                          && peak_root <= default_cache_load_slots
                          && access::retry_pages_read(table, a) == pages
                          && access::retry_root_pins(table, a) == 0,
                        "a cold summary's lookups asked together read a page "
                        "twice, "
                        "or held more pins of its root than the cache runs "
                        "loads");
                  });
}

// Every batch read carries the broker time its block was stamped with when
// it was appended, and the records it holds among the segment's: read from
// the segment while it is appended to, from what its writer fed and from the
// device, and from its sealed extent once it is sealed. Along the segment's
// reads the times never decrease.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> reads_carry_append_times(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto first = segments::logical_origin().value();
          // Fed from its first group.
          auto counted = creation(spec, 1);
          counted.readers = 1;
          const auto target = take(
            co_await drive.lifecycle(table.create(counted, work)));
          constexpr std::uint64_t requests = 12;
          std::vector<local_append_receipt> receipts;
          receipts.reserve(requests);
          for (std::uint64_t i = 0; i != requests; ++i) {
              auto request = co_await appends::request(
                appends::child_wire(first + i, 1), budget, work);
              // Times that tell every block apart, two of them equal.
              request.append_time = runtime::wall_time{
                static_cast<runtime::wall_time::rep>(1'000 + 10 * (i / 2 * 2))};
              receipts.push_back(
                appends::durable(
                  co_await appends::settle(
                    append.append(target, std::move(request), work), drive)));
          }
          co_await appends::covered<Clock>(append, drive, timer);
          // Whether `read` holds every request in order, each with its
          // stamp and its records, its times never decreasing.
          const auto carries = [&](const segment_read& read) {
              if (read.batches.size() != receipts.size()) return false;
              runtime::wall_time newest{};
              for (std::size_t i = 0; i != receipts.size(); ++i) {
                  const auto& batch = read.batches[i];
                  const auto& receipt = receipts[i];
                  if (
                    batch.logical != receipt.block.records.logical()
                    || batch.physical != receipt.block.records.physical()
                    || batch.append_time != receipt.stamps.append_time
                    || batch.append_time != receipt.block.append_time
                    || batch.append_time < newest)
                      return false;
                  newest = batch.append_time;
              }
              return true;
          };
          std::optional<segment_reader> active, sealed_session;
          runtime::first_failure failed;
          try {
              active.emplace(take(
                co_await drive.lifecycle(
                  table.open_session(a, sight(first + 64), budget, work))));
              const auto appended = co_await read_all(*active, first, drive);
              require(
                carries(appended),
                "a read of a segment that is appended to did not carry each "
                "batch's append time and records");
              const auto sealed = co_await drive.lifecycle(table.seal(a));
              take(sealed.failure.outcome());
              sealed_session.emplace(take(
                co_await drive.lifecycle(
                  table.open_session(a, sight(first + 64), budget, work))));
              const auto whole = co_await read_all(
                *sealed_session, first, drive);
              require(
                carries(whole)
                  && whole.stop == segment_read_stop::end_of_segment,
                "a read of a sealed segment did not carry each batch's "
                "append time and records");
          } catch (...) {
              failed.observe(std::current_exception());
          }
          active.reset();
          sealed_session.reset();
          take(failed.outcome());
      });
}

// One step of an environment whose device completes on its own: the reactor
// runs once more. False once `pending` has completed.
struct reactor_step final {
    template<typename T>
    seastar::future<bool> operator()(seastar::future<T>& pending) const {
        if (pending.available()) co_return false;
        co_await seastar::yield();
        co_return true;
    }
};

// Lookups of a segment's completed results from before its seal's detach to
// after its sealed publication. Looked at between the environment's steps
// while it seals, and asked of the table at each look, every answer is the
// fact, from the builder its appends feed, from the source its seal reads or
// from its sealed summary, never from nothing, and the same fact from each:
// what is in memory answers with no wait for the publication. A failed
// segment's facts answer from the builder it kept once it was let go. What
// is kept in memory is read with nothing allocated, the allocator's
// injector armed to fail the first allocation.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Step>
seastar::future<> retry_lookups_through_seal(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Step step) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          const auto b = appends::context(2);
          // Four streams' facts in each segment, as many as a segment
          // keeps of one.
          constexpr std::uint64_t streams = 4;
          const auto fill =
            [&](
              const local_append_target& target,
              std::uint64_t generation,
              std::vector<completed_retry>& facts) -> seastar::future<> {
              std::uint64_t logical = 100;
              for (std::uint64_t round = 0; round != default_retry_depth;
                   ++round)
                  for (std::uint64_t stream = 1; stream <= streams; ++stream) {
                      auto stages = append.append(
                        target,
                        co_await appends::request(
                          appends::child_wire(logical++, generation, stream),
                          budget,
                          work),
                        work);
                      facts.push_back(
                        appends::completed_fact(
                          appends::durable(
                            co_await appends::settle(
                              std::move(stages), drive))));
                  }
              co_await appends::covered<Clock>(append, drive, timer);
          };
          std::vector<completed_retry> facts, failed_facts;
          facts.reserve(streams * default_retry_depth);
          failed_facts.reserve(streams * default_retry_depth);
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          co_await fill(target, 1, facts);
          // What is kept in memory, read with the injector armed.
          {
              auto& injector = seastar::memory::local_failure_injector();
              const auto before = seastar::memory::stats().mallocs();
              injector.fail_after(0);
              std::size_t right = 0;
              for (const auto& fact : facts) {
                  const auto kept = table.retained_retries(a);
                  const auto prefix = retry_prefix::of(fact.id());
                  bool entry = false;
                  for (std::uint32_t k = 0; k != kept.facts.size(prefix); ++k)
                      if (
                        const auto at = kept.facts.at(prefix, k);
                        at && at->sequence == fact.id().sequence()
                        && at->digest == fact.submitted_digest()
                        && at->span == fact.returned_span())
                          entry = true;
                  if (
                    kept.from == retry_holder::appending && entry
                    && kept.facts.find(fact.id()) == std::optional{fact})
                      ++right;
              }
              const bool failed = injector.failed();
              injector.cancel();
              const auto allocated = seastar::memory::stats().mallocs()
                                     - before;
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
              // The system allocator keeps no count.
              const bool counted = false;
#else
              const bool counted = true;
#endif
              require(
                right == facts.size() && !failed
                  && (!counted || allocated == 0),
                "what an attached segment keeps of its facts was not read "
                "as its appends made them, or allocated");
          }
          // Its seal, looked at between the environment's steps.
          std::array<std::uint32_t, 5> seen{};
          std::size_t looks = 0, wrong = 0;
          std::vector<seastar::future<runtime::result<retry_answer>>> asked;
          asked.reserve(512);
          const auto look = [&] {
              const auto& fact = facts[looks % facts.size()];
              ++looks;
              const auto kept = table.retained_retries(a);
              if (kept.facts) {
                  ++seen[static_cast<std::size_t>(kept.from)];
                  if (kept.facts.find(fact.id()) != std::optional{fact})
                      ++wrong;
              } else if (table.life(a) != segment_life::sealed) {
                  ++wrong;
              }
              // One place is kept for the lookup after the seal.
              if (asked.size() + 1 < asked.capacity())
                  asked.push_back(table.find_retry(a, fact.id()));
          };
          // Before the seal is asked: a seal may detach in the step it is
          // asked in, before anything else runs.
          look();
          auto sealing = table.seal(a);
          look();
          for (std::uint32_t steps = 0;
               steps != 1'000'000 && co_await step(sealing);
               ++steps)
              look();
          const auto sealed = co_await drive.lifecycle(std::move(sealing));
          take(sealed.failure.outcome());
          look();
          asked.push_back(
            table.find_retry(a, facts[(asked.size()) % facts.size()].id()));
          std::array<std::uint32_t, 5> answered{};
          for (std::size_t n = 0; n != asked.size(); ++n) {
              const auto& fact = facts[n % facts.size()];
              const auto answer = co_await drive.lifecycle(std::move(asked[n]));
              if (
                !answer || answer->state != retry_answer_state::fact
                || answer->fact != std::optional{fact}
                || answer->from == retry_holder::none
                || answer->from == retry_holder::failed)
                  ++wrong;
              else
                  ++answered[static_cast<std::size_t>(answer->from)];
          }
          std::printf(
            "retry lookups through a seal: %zu looks, %zu wrong; kept by the "
            "builder %" PRIu32 ", the seal's source %" PRIu32 "; answered by "
            "the builder %" PRIu32 ", the source %" PRIu32 ", the summary "
            "%" PRIu32 "\n",
            looks,
            wrong,
            seen[static_cast<std::size_t>(retry_holder::appending)],
            seen[static_cast<std::size_t>(retry_holder::sealing)],
            answered[static_cast<std::size_t>(retry_holder::appending)],
            answered[static_cast<std::size_t>(retry_holder::sealing)],
            answered[static_cast<std::size_t>(retry_holder::sealed)]);
          require(
            wrong == 0
              && seen[static_cast<std::size_t>(retry_holder::appending)] != 0
              && seen[static_cast<std::size_t>(retry_holder::sealing)] != 0
              && answered[static_cast<std::size_t>(retry_holder::sealed)] != 0
              && !table.retained_retries(a).facts,
            "a lookup during a seal answered other than the fact, or from "
            "nothing, or a holder never answered");
          // A segment that failed, once it was let go: its kept builder.
          const auto failing = take(
            co_await drive.lifecycle(table.create(creation(spec, 2), work)));
          co_await fill(failing, 2, failed_facts);
          static_cast<void>(
            table.fail(b, failure_of(errc::resource_exhausted)));
          static_cast<void>(
            co_await released_end<Clock>(table, b, drive, timer));
          const auto kept = table.retained_retries(b);
          std::size_t found = 0;
          for (const auto& fact : failed_facts) {
              const auto answer = co_await drive.lifecycle(
                table.find_retry(b, fact.id()));
              if (
                answer && answer->state == retry_answer_state::fact
                && answer->fact == std::optional{fact}
                && answer->from == retry_holder::failed
                && kept.facts.find(fact.id()) == std::optional{fact})
                  ++found;
          }
          const auto newest = co_await drive.lifecycle(table.find_stream_last(
            b, retry_prefix::of(failed_facts.back().id())));
          require(
            kept.from == retry_holder::failed && found == failed_facts.size()
              && newest && newest->fact == std::optional{failed_facts.back()},
            "a failed segment's facts were not answered from the builder it "
            "kept");
          take(co_await drive.lifecycle(table.close_segment(b)));
      });
}

// A seal that fails after its detach, at the flush that makes what it wrote
// durable: the segment is failed, nothing marks it, and its facts answer
// from the source the seal took, as a failed generation's, with no wait.
// `done(data)` is asked once the seal returned and says whether that flush
// was set to fail; otherwise the segment is sealed.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer,
  typename Done>
seastar::future<> seal_failed_after_detach(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  Done done) {
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      configuration(),
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          const auto a = appends::context(1);
          constexpr std::uint64_t streams = 4;
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          std::vector<completed_retry> facts;
          facts.reserve(streams);
          for (std::uint64_t stream = 1; stream <= streams; ++stream) {
              auto stages = append.append(
                target,
                co_await appends::request(
                  appends::child_wire(99 + stream, 1, stream), budget, work),
                work);
              facts.push_back(
                appends::completed_fact(
                  appends::durable(
                    co_await appends::settle(std::move(stages), drive))));
          }
          co_await appends::covered<Clock>(append, drive, timer);
          const auto sealed = co_await drive.lifecycle(table.seal(a));
          const auto data = take(
            take(local_paths::make(spec.root))
              .segment_file(
                0, {a.segment(), a.generation()}, local_segment_file::data));
          if (!done(data)) {
              take(sealed.failure.outcome());
              require(
                sealed.mark && table.life(a) == segment_life::sealed,
                "a seal with nothing set to fail did not seal");
              co_return;
          }
          // Read before any other call into the table.
          const auto kept = table.retained_retries(a);
          std::size_t held = 0;
          for (const auto& fact : facts)
              if (kept.facts.find(fact.id()) == std::optional{fact}) ++held;
          const auto from = kept.from;
          std::size_t answered = 0;
          for (const auto& fact : facts) {
              const auto answer = co_await drive.lifecycle(
                table.find_retry(a, fact.id()));
              if (
                answer && answer->state == retry_answer_state::fact
                && answer->fact == std::optional{fact}
                && answer->from == retry_holder::failed)
                  ++answered;
          }
          require(
            sealed.failure.failed() && !sealed.mark
              && table.life(a) == segment_life::failed
              && from == retry_holder::failed && held == facts.size()
              && answered == facts.size(),
            "a seal that failed after its detach did not leave its facts "
            "with the failed segment");
          take(co_await drive.lifecycle(table.close_segment(a)));
      });
}

// Places among the sealed segments a restart names, as many as the restart
// catalog has room for beside what it lists unsealed. Each seal takes one
// before its slot and keeps it as its mark once sealed: a mark of no
// checkpoint here, which the first checkpoint whose cutoff passes the WAL
// position above the segment's last PREPARE passes. Once they are all
// taken, the next seal waits, unsealed, until a told checkpoint passes a
// mark, and seals that wait are granted in arrival order. A tell that passes
// no mark lets none in. A seal whose segment closes while it waits stops
// waiting. A failure seal of a segment listed among what a restart takes in
// waits for no place: it is sealed in that row beside a roll's seal of the
// same segment that waits, which the segment's close ends. The table's close
// refuses the rest.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> named_places_wait(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_restart_catalog = static_cast<std::uint32_t>(
      bounded.listed_unsealed() + 2);
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto named = access::bound::named;
          std::vector<local_append_target> targets;
          for (std::uint64_t generation = 1; generation <= 6; ++generation) {
              targets.push_back(take(
                co_await drive.lifecycle(
                  table.create(creation(spec, generation), work))));
              co_await append_one<Clock>(
                append,
                targets.back(),
                100,
                generation,
                budget,
                work,
                drive,
                timer);
          }
          const auto context = [](std::uint64_t generation) {
              return appends::context(generation);
          };
          require(
            access::available(table, named) == 2
              && segment_table_test_access::unpassed_marks(table) == 0,
            "the table's room for sealed segments a restart names is not its "
            "catalog's");
          const auto first = co_await drive.lifecycle(table.seal(context(1)));
          take(first.failure.outcome());
          // Another PREPARE moves the WAL's end between the two seals.
          co_await append_one<Clock>(
            append, targets[2], 101, 3, budget, work, drive, timer);
          const auto second = co_await drive.lifecycle(table.seal(context(2)));
          take(second.failure.outcome());
          const auto owner_context = spec.shard_owner(0).value();
          const auto order =
            [&](const local_wal_cursor& left, const local_wal_cursor& right) {
                return take(left.compare(owner_context, right, owner_context));
            };
          require(
            first.mark && second.mark && first.mark->cut() == 0
              && second.mark->cut() == 0 && first.mark->quiet()
              && second.mark->quiet()
              && order(*first.mark->quiet(), *second.mark->quiet())
                   == std::strong_ordering::less
              && segment_table_test_access::unpassed_marks(table) == 2
              && access::available(table, named) == 0,
            "a seal's restart mark is not where the WAL ended when it left "
            "the append owner, or its place was not kept for it");
          // Full: the next seals wait, unsealed, in arrival order.
          auto third = table.seal(context(3));
          auto fourth = table.seal(context(4));
          co_await pass<Clock>(drive, timer, 3);
          require(
            !third.available() && !fourth.available()
              && access::waiters(table, named) == 2
              && table.life(context(3)) == segment_life::writable
              && table.life(context(4)) == segment_life::writable,
            "a seal did not wait for a place among the sealed a restart "
            "names, or began before it had one");
          // A checkpoint whose cutoff is where the WAL ended for the first:
          // its mark is passed and the second's is not, so the first seal
          // that waits is let in, and only it.
          table.checkpointed(checkpoint_mark{7, *first.mark->quiet()});
          take((co_await drive.lifecycle(std::move(third))).failure.outcome());
          require(
            segment_table_test_access::unpassed_marks(table) == 2
              && !fourth.available() && access::waiters(table, named) == 1
              && table.life(context(3)) == segment_life::sealed,
            "a told checkpoint that passed one mark did not let the first "
            "waiting seal in, and only it");
          // The same checkpoint again passes nothing more.
          table.checkpointed(checkpoint_mark{7, *first.mark->quiet()});
          co_await pass<Clock>(drive, timer, 2);
          require(
            segment_table_test_access::unpassed_marks(table) == 2
              && !fourth.available() && access::waiters(table, named) == 1,
            "a tell that passed no mark let a seal in");
          // The fourth's segment closes while its seal waits.
          take(co_await drive.lifecycle(table.close_segment(context(4))));
          const auto left = co_await drive.lifecycle(std::move(fourth));
          require(
            left.failure.failed() && !left.mark
              && access::waiters(table, named) == 0,
            "a seal whose segment closed went on waiting for a place");
          // A roll's seal of the sixth waits for a place; the segment fails
          // meanwhile, and the failure seal asked for it takes none: listed
          // among what a restart takes in, it is sealed in that row, its
          // mark kept there, while the roll's seal still waits. The
          // segment's close ends that wait.
          const auto sixth = context(6);
          auto rolled = table.seal(sixth);
          co_await appends::yield_until(
            [&] { return access::waiters(table, named) == 1; },
            "a roll's seal did not wait for a place");
          static_cast<void>(
            table.fail(sixth, failure_of(errc::resource_exhausted)));
          const auto end = co_await released_end<Clock>(
            table, sixth, drive, timer);
          const auto rows = access::available(table, access::bound::adoptable);
          const auto sealed_in_row = co_await drive.lifecycle(
            table.seal_failed(sixth, end, 1));
          take(sealed_in_row.failure.outcome());
          require(
            sealed_in_row.sealed && sealed_in_row.sealed->mark
              && access::waiters(table, named) == 1
              && access::available(table, named) == 0
              && access::available(table, access::bound::adoptable) == rows
              && segment_table_test_access::unpassed_marks(table) == 3,
            "a failure seal of a segment listed among what a restart takes "
            "in waited for a place, or was not sealed in its row");
          take(co_await drive.lifecycle(table.close_segment(sixth)));
          const auto unrolled = co_await drive.lifecycle(std::move(rolled));
          require(
            unrolled.failure.failed() && !unrolled.mark
              && access::waiters(table, named) == 0
              && segment_table_test_access::unpassed_marks(table) == 3,
            "a segment's close left a seal of it waiting for a place");
          // The table's close refuses a seal that waits.
          auto fifth = table.seal(context(5));
          co_await pass<Clock>(drive, timer, 1);
          require(
            !fifth.available() && access::waiters(table, named) == 1,
            "the fifth seal did not wait");
          take(co_await drive.lifecycle(table.close()));
          const auto refused = co_await drive.lifecycle(std::move(fifth));
          require(
            refused.failure.failed() && !refused.mark,
            "the table's close left a seal waiting for a place");
      });
}

// A start whose catalog lists more sealed segments than the table has places
// among them, as a crash leaves after seals that listed their segments
// sealed in the rows those were listed unsealed in, marks every one: those
// beyond the places in rows among what a restart would take in, as many as
// are free. A checkpoint that passes them gives the rows back first, and
// then the places. Neither allocates, nor does asking the append owner
// whether PREPAREs are pinned, the allocator's injector armed to fail the
// first allocation.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> restart_rows_marked(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_restart_catalog = static_cast<std::uint32_t>(
      bounded.listed_unsealed() + 1);
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto&) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto named = access::bound::named;
          const auto adoptable = access::bound::adoptable;
          const auto rows = access::available(table, adoptable);
          const auto quiet = take(append.wal_end());
          const restart_mark mark{1, quiet};
          auto& injector = seastar::memory::local_failure_injector();
          const auto before = seastar::memory::stats().mallocs();
          injector.fail_after(0);
          const auto unheld = table.seed_restart_marks(3, mark, {});
          const auto marked = segment_table_test_access::unpassed_marks(table);
          const auto places_left = access::available(table, named);
          const auto rows_left = access::available(table, adoptable);
          table.checkpointed(checkpoint_mark{1, quiet});
          // What the places sink is told from: whether PREPAREs are pinned.
          const bool pinned = append.holds_pinned();
          const bool failed = injector.failed();
          injector.cancel();
          const auto allocated = seastar::memory::stats().mallocs() - before;
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
          // The system allocator keeps no count.
          const bool counted = false;
#else
          const bool counted = true;
#endif
          require(
            unheld == 0 && marked == 3 && places_left == 0
              && rows_left == rows - 2,
            "a start did not mark the sealed segments its catalog lists "
            "beyond the table's places in rows among what a restart takes "
            "in");
          require(
            segment_table_test_access::unpassed_marks(table) == 0
              && access::available(table, named) == 1
              && access::available(table, adoptable) == rows,
            "a checkpoint that passed the marks did not give back the rows "
            "and the place");
          require(
            !failed && (!counted || allocated == 0) && !pinned,
            "marking a start's sealed segments, passing them, or asking "
            "whether PREPAREs are pinned allocated");
          co_return;
      });
}

// A start whose catalog lists more sealed segments than the places among
// them and the rows among what a restart would take in, as a process that
// kept fewer prepared segments leaves, owes the rest places among the
// prepared and then among those being removed, beside the unsealed, prepared
// and removed segments it takes in after; those beyond even these hold
// nothing and are counted. Nothing the table admits beside them takes a
// place they hold; a checkpoint that passes their mark gives the owed places
// back.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> restart_rows_owed(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer) {
    auto bounded = configuration();
    bounded.maximum_prepared = 2;
    bounded.maximum_deleting = 2;
    bounded.maximum_restart_catalog = static_cast<std::uint32_t>(
      bounded.listed_unsealed() + 1);
    seastar::abort_source never;
    codec::cooperative_work apart{codec::limits::defaults(), never};
    co_await with_segment_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      bounded,
      [&](auto& table, auto& append, auto&) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto named = access::bound::named;
          const auto adoptable = access::bound::adoptable;
          const auto prepared = access::bound::prepared;
          const auto deleting = access::bound::deleting;
          const auto rows = access::available(table, adoptable);
          const auto quiet = take(append.wal_end());
          const restart_mark mark{1, quiet};
          // One unsealed, one prepared and one removed segment taken in
          // after: one row, one prepared place and one removal's place are
          // left for them. The place among the sealed, the other rows, the
          // other prepared place and the other removal's place take as
          // many sealed segments, and two more hold nothing.
          const auto listed = static_cast<std::uint32_t>(rows + 4);
          const auto unheld = table.seed_restart_marks(
            listed, mark, {.unsealed = 1, .prepared = 1, .removing = 1});
          require(
            unheld == 2
              && segment_table_test_access::unpassed_marks(table) == rows
              && access::available(table, named) == 0
              && access::available(table, adoptable) == 1
              && access::available(table, prepared) == 1
              && access::available(table, deleting) == 1,
            "a start did not owe the sealed segments beyond its places and "
            "rows places among the prepared and those being removed, beside "
            "what it takes in");
          // The prepared place left is the one the start's prepared segment
          // takes; a prepare beyond it waits.
          take(
            co_await drive.lifecycle(table.prepare(creation(spec, 1), apart)));
          seastar::abort_source given_up;
          auto waiting = table.prepare(creation(spec, 2), apart, &given_up);
          co_await appends::yield_until(
            [&] {
                return waiting.available()
                       || access::waiters(table, prepared) == 1;
            },
            "a prepare neither ended nor waited for a place among the "
            "prepared");
          const bool waited = !waiting.available();
          table.checkpointed(checkpoint_mark{1, quiet});
          const bool admitted = co_await eventually<Clock>(
            drive, timer, [&] { return waiting.available(); });
          if (!admitted) given_up.request_abort();
          const auto made = co_await drive.lifecycle(std::move(waiting));
          require(
            waited,
            "a prepare took a place among the prepared that a start's owed "
            "sealed segments held");
          require(
            admitted && made,
            "a checkpoint that passed the owed segments' mark did not give "
            "their places back");
          require(
            segment_table_test_access::unpassed_marks(table) == 0
              && access::available(table, named) == 1
              && access::available(table, adoptable) == rows
              && access::available(table, prepared) == 0
              && access::available(table, deleting) == 2,
            "a checkpoint that passed a start's marks did not give back "
            "every place and row they held");
      });
}

// Many streams read one sealed segment at once, each from another run, while
// every one of the cache's load slots is busy: each read waits for a slot
// holding its session's pin of the generation and its fetch's share. Every
// stream reads to the segment's end, none is refused, and the generation's
// pins stay within the bound a shard derives for that many streams: twice
// the streams and the load slots, and eight more. The peaks are printed
// against it, and against the bound of the streams and load slots and eight
// more, which this load passes.
template<
  runtime::monotonic_clock Clock,
  typename Backend,
  typename Owner,
  typename Driver,
  typename Timer>
seastar::future<> read_fan_out(
  Backend& files,
  Owner& owner,
  const local_device_spec& spec,
  workload_budget& budget,
  Driver drive,
  Timer& timer,
  std::size_t streams) {
    constexpr std::uint32_t slots = 2;
    constexpr std::uint64_t batches = 8;
    auto config = configuration();
    // An anchor at every block: each batch is a run of its own.
    config.stride = sparse_index_stride{byte_count{0}};
    const auto bound = static_cast<std::uint32_t>(2 * (streams + slots) + 8);
    config.readers.maximum_pins = bound;
    co_await with_placed_table<Clock>(
      files,
      owner,
      spec,
      budget,
      drive,
      timer,
      config,
      [&](auto& table, auto& append, auto& work) -> seastar::future<> {
          using access = segment_table_test_access;
          const auto a = appends::context(1);
          const auto first = segments::logical_origin().value();
          const auto target = take(
            co_await drive.lifecycle(table.create(creation(spec, 1), work)));
          for (std::uint64_t logical = first; logical != first + batches;
               ++logical)
              co_await append_one<Clock>(
                append, target, logical, 1, budget, work, drive, timer);
          take((co_await drive.lifecycle(table.seal(a))).failure.outcome());
          // Nothing of it kept: its owner goes, and the streams bring it
          // back cold, with its runs unread.
          const auto kept = table.expectation(a);
          require(kept.has_value(), "a sealed segment has no expectation");
          const auto expected = *kept;
          take(co_await drive.lifecycle(table.close_segment(a)));
          std::vector<segment_reader> sessions;
          sessions.reserve(streams);
          // Loads the case holds in flight, one in each of the cache's
          // slots, until it lets them end.
          std::array<cache_slot<std::uint64_t>, slots> busy;
          seastar::promise<> release;
          bool let_go = false;
          seastar::shared_future<> released{release.get_future()};
          std::vector<
            seastar::future<runtime::result<cache_ref<std::uint64_t>>>>
            holding;
          seastar::abort_source never;
          runtime::first_failure failed;
          try {
              for (std::size_t n = 0; n != streams; ++n)
                  sessions.push_back(take(
                    co_await drive.lifecycle(table.open_session(
                      a, sight(first + batches), budget, work, &expected))));
              // The index's pages are read once, and the last run with them.
              {
                  seastar::abort_source asking;
                  const auto last = co_await drive.lifecycle(
                    sessions.front().read(
                      {{model::range_logical_end{first + batches - 1},
                        std::nullopt},
                       byte_count{16_KiB},
                       true},
                      asking));
                  require(
                    begins(last, {first + batches - 1}),
                    "the last run was not read");
              }
              auto& cache = access::cache(table);
              holding.reserve(slots);
              for (auto& slot : busy)
                  holding.push_back(slot.fetch(
                    cache,
                    byte_count{64},
                    [released](seastar::abort_source&) mutable
                      -> seastar::future<runtime::result<std::uint64_t>> {
                        co_await released.get_future();
                        co_return std::uint64_t{1};
                    },
                    never));
              std::vector<seastar::future<segment_read>> reading;
              reading.reserve(streams);
              std::uint32_t peak_generation = 0, peak_root = 0;
              const auto sample = [&] {
                  peak_generation = std::max(
                    peak_generation, access::generation_pins(table, a));
                  peak_root = std::max(
                    peak_root, access::index_root_pins(table, a));
              };
              seastar::abort_source asking;
              for (std::size_t n = 0; n != streams; ++n) {
                  reading.push_back(
                    sessions[n].read(
                      {{model::range_logical_end{first + n % (batches - 1)},
                        std::nullopt},
                       byte_count{16_KiB},
                       true},
                      asking));
                  sample();
              }
              co_await pass<Clock>(drive, timer, 1);
              sample();
              let_go = true;
              release.set_value();
              while (!holding.empty()) {
                  take(co_await drive.lifecycle(std::move(holding.back())));
                  holding.pop_back();
              }
              std::size_t whole = 0;
              for (std::size_t n = 0; n != streams; ++n) {
                  const auto read = co_await drive.lifecycle(
                    std::move(reading[n]));
                  sample();
                  if (
                    !read.error && !read.batches.empty()
                    && read.batches.front().logical.begin().value()
                         == first + n % (batches - 1)
                    && read.stop == segment_read_stop::end_of_segment)
                      ++whole;
              }
              std::printf(
                "read fan-out: %zu streams, %" PRIu32
                " load slots: peak generation pins %" PRIu32
                ", peak index root pins %" PRIu32 ", bound %" PRIu32
                " (streams + slots + 8 = %zu)\n",
                streams,
                slots,
                peak_generation,
                peak_root,
                bound,
                streams + slots + 8);
              require(
                whole == streams,
                "a stream did not read the segment to its end");
              require(
                peak_generation <= bound && peak_root <= bound
                  && peak_generation > streams + slots + 8,
                "a pin bound was passed, or the streams did not hold the "
                "pins a fetch waiting for a slot holds");
          } catch (...) {
              failed.observe(std::current_exception());
          }
          if (!std::exchange(let_go, true)) release.set_value();
          for (auto& one : holding)
              static_cast<void>(co_await drive.lifecycle(std::move(one)));
          sessions.clear();
          take(failed.outcome());
      },
      {.load_slots = slots});
}

} // namespace kwaque::storage::testing::segment_lifecycle_contract
