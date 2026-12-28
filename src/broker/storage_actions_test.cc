#include "src/base/error.h"
#include "src/broker/storage_actions.h"
#include "src/runtime/error.h"
#include "src/runtime/file_error.h"
#include "src/runtime/time.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_append.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_config.h"

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <exception>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

namespace {
using namespace kwaque;
using broker::device_set_aside_action;
using broker::storage_action;
using broker::storage_devices;
using broker::storage_failure_action;
using runtime::file_failure_detail;
using storage::local_storage_failure;
using storage::local_storage_path;

storage::device_store_id device(std::uint8_t byte) {
    std::array<std::uint8_t, 16> bytes{};
    bytes.fill(byte);
    return storage::device_store_id::make(bytes).value();
}

// A WAL and control device, a combined device, and two data devices.
constexpr std::uint8_t control_device = 1;
constexpr std::uint8_t combined_device = 2;
constexpr std::uint8_t data_device = 3;
constexpr std::uint8_t other_data_device = 4;

// With `other_data_aside` and no combined device, the data device is the
// last data device in service.
storage_devices
store(bool other_data_aside = false, bool with_combined = true) {
    storage_devices devices;
    devices.devices[devices.count++] = {
      device(control_device), true, false, false};
    if (with_combined)
        devices.devices[devices.count++] = {
          device(combined_device), true, true, false};
    devices.devices[devices.count++] = {
      device(data_device), false, true, false};
    devices.devices[devices.count++] = {
      device(other_data_device), false, true, other_data_aside};
    return devices;
}

local_storage_failure report(
  local_storage_path path,
  runtime::first_failure failure,
  std::optional<std::uint8_t> on = std::nullopt) {
    local_storage_failure made{path, std::nullopt, std::move(failure)};
    if (on) made.device = device(*on);
    return made;
}
runtime::first_failure failing(runtime::operation_error error) {
    runtime::first_failure failure;
    failure.observe(error);
    return failure;
}
runtime::first_failure throwing(std::exception_ptr thrown) {
    runtime::first_failure failure;
    failure.observe(std::move(thrown));
    return failure;
}
runtime::operation_error file(file_failure_detail detail) {
    return runtime::make_file_error(runtime::file_failure_code(detail), detail);
}

// What a segment failure on `on` asks for, given what its error does to its
// device.
enum class kind { device, space, own, internal };
storage_action
expected(kind what, std::uint8_t on, bool other_aside, bool with_combined) {
    switch (what) {
    case kind::space:
    case kind::own:
        return storage_action::none;
    case kind::internal:
        return storage_action::end_defect;
    case kind::device:
        break;
    }
    if (on == combined_device) return storage_action::end_device;
    if (other_aside && !with_combined) return storage_action::end_device;
    return storage_action::set_aside;
}

// Every file failure detail at its own code, and the unknown detail at
// codes of each family.
struct detail_row final {
    runtime::operation_error error;
    kind what;
};
std::array<detail_row, 12> detail_rows() {
    return {{
      {file(file_failure_detail::no_space), kind::space},
      {file(file_failure_detail::quota), kind::space},
      {file(file_failure_detail::descriptor_limit), kind::own},
      {file(file_failure_detail::admission_not_dispatched), kind::own},
      {file(file_failure_detail::read_only), kind::device},
      {file(file_failure_detail::permission), kind::device},
      {file(file_failure_detail::device_io), kind::device},
      {file(file_failure_detail::device_gone), kind::device},
      {file(file_failure_detail::unknown), kind::device},
      {runtime::make_file_error(errc::timed_out, file_failure_detail::unknown),
       kind::own},
      {runtime::make_file_error(
         errc::invalid_argument, file_failure_detail::unknown),
       kind::internal},
      {runtime::operation_error{
         errc::queue_full, runtime::operation_kind::file},
       kind::own},
    }};
}

TEST(StorageActions, WalControlInternalAndDamageEndAtEveryDetail) {
    for (const auto& row : detail_rows()) {
        for (const bool stopping : {false, true}) {
            EXPECT_EQ(
              storage_failure_action(
                report(local_storage_path::wal, failing(row.error)),
                store(),
                stopping)
                .action,
              stopping && row.error.code() == errc::aborted
                ? storage_action::none
                : storage_action::end_device);
            EXPECT_EQ(
              storage_failure_action(
                report(local_storage_path::control, failing(row.error)),
                store(),
                false)
                .action,
              storage_action::end_device);
            EXPECT_EQ(
              storage_failure_action(
                report(local_storage_path::internal, failing(row.error)),
                store(),
                false)
                .action,
              storage_action::end_defect);
            EXPECT_EQ(
              storage_failure_action(
                report(local_storage_path::damage, failing(row.error)),
                store(),
                stopping)
                .action,
              storage_action::end_damage);
        }
    }
}

TEST(StorageActions, SegmentFailuresByDetailAndDeviceRole) {
    for (const auto& row : detail_rows()) {
        for (const bool with_combined : {true, false}) {
            for (const auto on : {combined_device, data_device}) {
                if (on == combined_device && !with_combined) continue;
                for (const bool other_aside : {false, true}) {
                    const auto verdict = storage_failure_action(
                      report(
                        local_storage_path::segment, failing(row.error), on),
                      store(other_aside, with_combined),
                      false);
                    EXPECT_EQ(
                      verdict.action,
                      expected(row.what, on, other_aside, with_combined))
                      << "detail row code "
                      << static_cast<int>(row.error.code()) << " device "
                      << int{on} << " other aside " << other_aside
                      << " combined " << with_combined;
                }
            }
        }
    }
}

TEST(StorageActions, NamesTheEndsReason) {
    EXPECT_EQ(
      storage_failure_action(
        report(
          local_storage_path::segment,
          failing(file(file_failure_detail::device_io)),
          combined_device),
        store(),
        false)
        .reason,
      "control device");
    EXPECT_EQ(
      storage_failure_action(
        report(
          local_storage_path::segment,
          failing(file(file_failure_detail::device_io)),
          data_device),
        store(true, false),
        false)
        .reason,
      "last data device");
    EXPECT_EQ(
      storage_failure_action(
        report(
          local_storage_path::wal,
          failing(file(file_failure_detail::device_io))),
        store(),
        false)
        .reason,
      "wal");
}

TEST(StorageActions, RecognizedAndUnrecognizedExceptions) {
    // A recognized family is its code's: an allocation refused is the
    // segment's own, an exception of no family takes the invariant path.
    EXPECT_EQ(
      storage_failure_action(
        report(
          local_storage_path::segment,
          throwing(std::make_exception_ptr(std::bad_alloc{})),
          data_device),
        store(),
        false)
        .action,
      storage_action::none);
    EXPECT_EQ(
      storage_failure_action(
        report(
          local_storage_path::segment,
          throwing(std::make_exception_ptr(std::logic_error{"defect"})),
          data_device),
        store(),
        false)
        .action,
      storage_action::end_defect);
    // On a log's path too, a failure of no operational family is a defect, and
    // a recognized one ends with status 1.
    for (const auto path :
         {local_storage_path::wal,
          local_storage_path::control,
          local_storage_path::journal}) {
        EXPECT_EQ(
          storage_failure_action(
            report(
              path,
              throwing(std::make_exception_ptr(std::logic_error{"defect"}))),
            store(),
            false)
            .action,
          storage_action::end_defect);
        EXPECT_EQ(
          storage_failure_action(
            report(
              path,
              failing(
                runtime::operation_error{
                  errc::invariant_violation, runtime::operation_kind::file})),
            store(),
            false)
            .action,
          storage_action::end_defect);
        EXPECT_EQ(
          storage_failure_action(
            report(path, throwing(std::make_exception_ptr(std::bad_alloc{}))),
            store(),
            false)
            .action,
          storage_action::end_device);
    }
}

TEST(StorageActions, AStopsOwnAbortIsNoFailure) {
    const auto aborted = failing(
      runtime::operation_error{errc::aborted, runtime::operation_kind::file});
    const auto closed = failing(
      runtime::operation_error{errc::closed, runtime::operation_kind::file});
    for (const auto path :
         {local_storage_path::wal,
          local_storage_path::control,
          local_storage_path::journal}) {
        EXPECT_EQ(
          storage_failure_action(report(path, aborted), store(), true).action,
          storage_action::none);
        EXPECT_EQ(
          storage_failure_action(report(path, closed), store(), true).action,
          storage_action::none);
        EXPECT_EQ(
          storage_failure_action(report(path, aborted), store(), false).action,
          storage_action::end_device);
    }
    // Only the logs' paths: an internal report is a defect during a stop too.
    EXPECT_EQ(
      storage_failure_action(
        report(local_storage_path::internal, aborted), store(), true)
        .action,
      storage_action::end_defect);
}

// A control record's report that carries its device's error ends the process
// as the device's, during a stop as while serving: only the stop's own abort
// and refusal are a control report a stop passes over.
TEST(StorageActions, AControlRecordsDeviceErrorEndsAsTheDevicesInAStopToo) {
    const auto met = file(file_failure_detail::device_io);
    for (const bool stopping : {false, true})
        EXPECT_EQ(
          storage_failure_action(
            report(local_storage_path::control, failing(met)),
            store(),
            stopping),
          (broker::storage_verdict{storage_action::end_device, "control"}));
    for (const bool stopping : {false, true})
        EXPECT_EQ(
          storage_failure_action(
            report(local_storage_path::journal, failing(met)),
            store(),
            stopping),
          (broker::storage_verdict{storage_action::end_device, "journal"}));
    EXPECT_EQ(broker::end_cause(met), broker::fatal_cause::device);
    EXPECT_EQ(
      broker::end_cause(
        runtime::operation_error{errc::closed, runtime::operation_kind::file}),
      broker::fatal_cause::process);
}

TEST(StorageActions, SegmentReportWithoutDeviceIsADefect) {
    EXPECT_EQ(
      storage_failure_action(
        report(
          local_storage_path::segment,
          failing(file(file_failure_detail::device_io))),
        store(),
        false)
        .action,
      storage_action::end_defect);
}

TEST(StorageActions, DeviceSetAsideByRole) {
    EXPECT_EQ(
      device_set_aside_action(device(control_device), store()).action,
      storage_action::end_device);
    EXPECT_EQ(
      device_set_aside_action(device(combined_device), store()).action,
      storage_action::end_device);
    EXPECT_EQ(
      device_set_aside_action(device(data_device), store()).action,
      storage_action::set_aside);
    EXPECT_EQ(
      device_set_aside_action(device(data_device), store(true)).action,
      storage_action::set_aside);
    EXPECT_EQ(
      device_set_aside_action(device(data_device), store(true, false)).action,
      storage_action::end_device);
    // Already aside: nothing more.
    EXPECT_EQ(
      device_set_aside_action(device(other_data_device), store(true)).action,
      storage_action::none);
    // Not this store's.
    EXPECT_EQ(
      device_set_aside_action(device(9), store()).action, storage_action::none);
}

TEST(StorageActions, DescriptorShortagePersistsForTheWindow) {
    using broker::descriptor_shortage_persists;
    const runtime::monotonic_time since{1'000'000'000};
    const auto at = [&](std::chrono::nanoseconds after) {
        return runtime::monotonic_time{
          since.nanoseconds() + static_cast<std::uint64_t>(after.count())};
    };
    EXPECT_FALSE(descriptor_shortage_persists(
      std::nullopt,
      at(std::chrono::hours{1}),
      broker::descriptor_shortage_window));
    EXPECT_FALSE(descriptor_shortage_persists(
      since, at(std::chrono::seconds{19}), broker::descriptor_shortage_window));
    EXPECT_TRUE(descriptor_shortage_persists(
      since, at(std::chrono::seconds{20}), broker::descriptor_shortage_window));
    EXPECT_FALSE(descriptor_shortage_persists(
      since, runtime::monotonic_time{0}, broker::descriptor_shortage_window));
    EXPECT_TRUE(descriptor_shortage_persists(
      since, at(std::chrono::milliseconds{5}), std::chrono::milliseconds{5}));
}

} // namespace

namespace {
using broker::describe_start;
using broker::start_action;
using broker::start_reason;
using broker::start_verdict;
using broker::storage_start_action;

template<typename Id>
Id id_of(std::uint8_t byte) {
    std::array<std::uint8_t, 16> bytes{};
    bytes.fill(byte);
    return Id::make(bytes).value();
}
storage::segment_context segment(std::uint64_t generation) {
    return storage::segment_context::make(
             id_of<model::cluster_id>(0x11),
             id_of<model::topic_id>(0x22),
             id_of<model::range_id>(0x33),
             id_of<model::segment_id>(0xab),
             model::segment_generation::make(generation).value())
      .value();
}
storage::engine_start
started(storage::engine_state state, runtime::first_failure failure = {}) {
    storage::engine_start made;
    made.state = state;
    made.failure = std::move(failure);
    return made;
}
storage::engine_start stopped_by(storage::recovery_plan_reason reason) {
    auto made = started(storage::engine_state::recovering);
    made.stopped = reason;
    return made;
}
start_verdict failed_with(runtime::operation_error error) {
    return storage_start_action(
      started(storage::engine_state::stopped, failing(error)));
}
} // namespace

// A ready shard serves; every verdict nothing in the process decides is
// damage, which a second reading of the same bytes gives again.
TEST(StorageStartActionTest, VerdictsNobodyDecidesAreDamage) {
    EXPECT_EQ(
      storage_start_action(started(storage::engine_state::ready)).action,
      start_action::serve);
    for (const auto& [reason, told] : {
           std::pair{
             storage::recovery_plan_reason::corruption,
             start_reason::corruption},
           std::pair{
             storage::recovery_plan_reason::conflict, start_reason::conflict},
           std::pair{
             storage::recovery_plan_reason::misplaced, start_reason::misplaced},
         }) {
        const auto verdict = storage_start_action(stopped_by(reason));
        EXPECT_EQ(verdict.action, start_action::damage);
        EXPECT_EQ(verdict.reason, told);
    }
    auto conflicted = started(storage::engine_state::recovering);
    conflicted.conflicts = 2;
    EXPECT_EQ(
      storage_start_action(conflicted),
      (start_verdict{start_action::damage, start_reason::prepared_conflict}));
    auto sealing = started(storage::engine_state::recovering);
    sealing.sealing = 1;
    EXPECT_EQ(
      storage_start_action(sealing),
      (start_verdict{start_action::damage, start_reason::unproved_seal}));
    for (const auto code :
         {errc::corrupt_data,
          errc::malformed_data,
          errc::truncated_data,
          errc::wrong_context,
          errc::is_a_directory,
          errc::not_a_directory})
        EXPECT_EQ(
          failed_with(
            runtime::operation_error{code, runtime::operation_kind::file}),
          (start_verdict{start_action::damage, start_reason::store_content}));
    EXPECT_EQ(
      failed_with(
        runtime::operation_error{
          errc::not_found, runtime::operation_kind::file}),
      (start_verdict{start_action::damage, start_reason::missing}));
    // Whole bytes of a format this build does not know are another build's to
    // read: no damage.
    EXPECT_EQ(
      failed_with(
        runtime::operation_error{
          errc::unsupported_format, runtime::operation_kind::file}),
      (start_verdict{
        start_action::not_configured, start_reason::unsupported_format}));
}

// Each start failure has one action: a device the start could not set aside
// or descriptors end with status 1, what no restart frees refuses with status
// 6, a defect takes the invariant path, and a stop request is the stop's.
TEST(StorageStartActionTest, StartFailuresMapByKind) {
    for (const auto detail :
         {file_failure_detail::device_io,
          file_failure_detail::read_only,
          file_failure_detail::device_gone})
        EXPECT_EQ(
          failed_with(file(detail)),
          (start_verdict{start_action::end_device, start_reason::device}));
    // What failed the device is its verdict, whatever code came with it: one
    // that is gone does not make its store damaged, or its files missing.
    for (const auto detail :
         {file_failure_detail::device_io, file_failure_detail::device_gone})
        for (const auto code :
             {errc::not_found,
              errc::io_failure,
              errc::corrupt_data,
              errc::truncated_data,
              errc::wrong_context})
            EXPECT_EQ(
              failed_with(runtime::make_file_error(code, detail)),
              (start_verdict{start_action::end_device, start_reason::device}));
    EXPECT_EQ(
      failed_with(file(file_failure_detail::descriptor_limit)),
      (start_verdict{start_action::end_device, start_reason::descriptors}));
    EXPECT_EQ(
      failed_with(file(file_failure_detail::permission)),
      (start_verdict{start_action::not_configured, start_reason::permission}));
    // A control publication refused for space: no restart frees it.
    for (const auto detail :
         {file_failure_detail::no_space, file_failure_detail::quota})
        EXPECT_EQ(
          failed_with(file(detail)),
          (start_verdict{start_action::not_configured, start_reason::space}));
    EXPECT_EQ(
      failed_with(
        runtime::operation_error{
          errc::resource_exhausted, runtime::operation_kind::resource}),
      (start_verdict{start_action::not_configured, start_reason::budget}));
    // Nor does one for a fixed bound the store is past.
    EXPECT_EQ(
      failed_with(storage::detail::bound_error(8192)),
      (start_verdict{start_action::not_configured, start_reason::budget}));
    // An allocation that failed, turned into an error, is no budget's refusal.
    EXPECT_EQ(
      failed_with(
        runtime::operation_error{
          errc::resource_exhausted, runtime::operation_kind::file}),
      (start_verdict{start_action::failed, start_reason::start}));
    EXPECT_EQ(
      failed_with(
        runtime::operation_error{
          errc::out_of_range, runtime::operation_kind::runtime}),
      (start_verdict{start_action::not_configured, start_reason::catalog}));
    EXPECT_EQ(
      failed_with(
        runtime::operation_error{
          errc::invariant_violation, runtime::operation_kind::runtime}),
      (start_verdict{start_action::end_defect, start_reason::start}));
    EXPECT_EQ(
      storage_start_action(started(
        storage::engine_state::stopped,
        throwing(std::make_exception_ptr(std::logic_error("defect"))))),
      (start_verdict{start_action::end_defect, start_reason::start}));
    // A stop request's abort is told apart before the mapping runs: an abort
    // nothing asked for is a failed start, which is restarted.
    EXPECT_EQ(
      failed_with(
        runtime::operation_error{
          errc::aborted, runtime::operation_kind::runtime}),
      (start_verdict{start_action::failed, start_reason::start}));
    // An allocation that threw is no refusal of the start's own budget.
    EXPECT_EQ(
      storage_start_action(started(
        storage::engine_state::stopped,
        throwing(std::make_exception_ptr(std::bad_alloc{})))),
      (start_verdict{start_action::failed, start_reason::start}));
    EXPECT_EQ(
      failed_with(
        runtime::operation_error{
          errc::closed, runtime::operation_kind::runtime}),
      (start_verdict{start_action::failed, start_reason::start}));
}

// Each refusal names its place: the stopped segment as its directory is named
// and where in it, the WAL file and position, the first conflict or unproved
// seal, the checkpoint, the decision record, the bound, the device and the
// bytes it needs.
TEST(StorageStartActionTest, DescriptionsNameThePlace) {
    auto in_segment = stopped_by(storage::recovery_plan_reason::corruption);
    in_segment.place = {
      .segment = segment(7), .at = runtime::file_position{12288}};
    const auto segment_text = describe_start(
      in_segment, storage_start_action(in_segment), 2, "/var/lib/kwaque");
    EXPECT_NE(segment_text.find("shard=2 reason=corruption"), std::string::npos)
      << segment_text;
    EXPECT_NE(
      segment_text.find(
        " segment=abababababababababababababababab-0000000000000007"
        " offset=12288"),
      std::string::npos)
      << segment_text;

    auto in_wal = stopped_by(storage::recovery_plan_reason::corruption);
    in_wal.place = {
      .wal = id_of<model::wal_incarnation_id>(0x5c),
      .at = runtime::file_position{8192}};
    const auto wal_text = describe_start(
      in_wal, storage_start_action(in_wal), 0, "/c");
    EXPECT_NE(
      wal_text.find(" wal=5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c.wal position=8192"),
      std::string::npos)
      << wal_text;

    auto conflicted = started(storage::engine_state::recovering);
    conflicted.conflicts = 3;
    conflicted.place = {.segment = segment(4)};
    const auto conflict_text = describe_start(
      conflicted, storage_start_action(conflicted), 1, "/c");
    EXPECT_NE(
      conflict_text.find(
        " conflicts=3 "
        "segment=abababababababababababababababab-0000000000000004"),
      std::string::npos)
      << conflict_text;

    auto sealing = started(storage::engine_state::recovering);
    sealing.sealing = 1;
    sealing.place = {.segment = segment(9), .at = runtime::file_position{8192}};
    sealing.unproved_gap = storage::recovered_seal_gap::unproved;
    const auto sealing_text = describe_start(
      sealing, storage_start_action(sealing), 1, "/c");
    EXPECT_NE(
      sealing_text.find(
        " sealing=1 segment=abababababababababababababababab-0000000000000009"
        " offset=8192 gap=unproved"),
      std::string::npos)
      << sealing_text;

    // A start that failed over one file's content names it; one refused for its
    // own budget names the bound, and not the place it had reached.
    auto in_checkpoint = started(
      storage::engine_state::stopped,
      failing(
        runtime::operation_error{
          errc::corrupt_data, runtime::operation_kind::file}));
    in_checkpoint.place.checkpoint
      = storage::local_object_sequence::make(18).value();
    const auto checkpoint_text = describe_start(
      in_checkpoint, storage_start_action(in_checkpoint), 0, "/c");
    EXPECT_NE(
      checkpoint_text.find("reason=store content checkpoint=0000000000000012"),
      std::string::npos)
      << checkpoint_text;
    in_checkpoint.place.segment = segment(4);
    const auto entry_text = describe_start(
      in_checkpoint, storage_start_action(in_checkpoint), 0, "/c");
    EXPECT_NE(
      entry_text.find(
        " checkpoint=0000000000000012"
        " segment=abababababababababababababababab-0000000000000004"),
      std::string::npos)
      << entry_text;
    auto past_bound = started(
      storage::engine_state::stopped,
      failing(storage::detail::bound_error(8192)));
    past_bound.place = {.segment = segment(4)};
    const auto bound_text = describe_start(
      past_bound, storage_start_action(past_bound), 0, "/c");
    EXPECT_NE(bound_text.find("reason=budget limit=8192 "), std::string::npos)
      << bound_text;
    EXPECT_EQ(bound_text.find("segment="), std::string::npos) << bound_text;

    auto decision = runtime::operation_error{
      errc::corrupt_data, runtime::operation_kind::file};
    static_cast<void>(
      decision.add_context(runtime::operation_context_key::sequence, 42));
    const auto in_decision = started(
      storage::engine_state::stopped, failing(decision));
    const auto decision_text = describe_start(
      in_decision, storage_start_action(in_decision), 0, "/c");
    EXPECT_NE(
      decision_text.find(" decision=000000000000002a"), std::string::npos)
      << decision_text;

    auto space = file(file_failure_detail::no_space);
    static_cast<void>(
      space.add_context(runtime::operation_context_key::expected, 4096));
    const auto short_of_space = started(
      storage::engine_state::stopped, failing(space));
    const auto space_text = describe_start(
      short_of_space,
      storage_start_action(short_of_space),
      0,
      "/var/lib/kwaque");
    EXPECT_NE(
      space_text.find(" needs=4096 control=/var/lib/kwaque"), std::string::npos)
      << space_text;

    const auto budget = started(
      storage::engine_state::stopped,
      failing(
        runtime::operation_error{
          errc::resource_exhausted, runtime::operation_kind::resource}));
    const auto budget_text = describe_start(
      budget, storage_start_action(budget), 0, "/c");
    EXPECT_NE(budget_text.find(" class=foreground"), std::string::npos)
      << budget_text;
    EXPECT_EQ(budget_text.find("catalog="), std::string::npos) << budget_text;
}

// A refusal at the retained-WAL limit names its files and limit, the segment
// whose first PREPARE holds the oldest file and where it begins, the device a
// start set aside when it holds that segment, and the reclaim's error.
TEST(StorageStartActionTest, ARetentionRefusalNamesWhatHoldsTheWal) {
    storage::local_retention_pressure held{.retained = 4, .limit = 4};
    EXPECT_EQ(
      broker::describe_retention(held, std::nullopt), "retained=4 limit=4");
    held.segment = segment(9);
    held.first = storage::local_wal_cursor::make(
                   id_of<model::wal_incarnation_id>(0x5c),
                   runtime::file_position{4096})
                   .value();
    held.reclaim = runtime::operation_error{
      errc::closed, runtime::operation_kind::file};
    const auto text = broker::describe_retention(held, 2U);
    EXPECT_EQ(
      text,
      "retained=4 limit=4"
      " segment=abababababababababababababababab-0000000000000009"
      " first=5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c.wal@4096 device_aside=2"
      " reclaim="
        + make_error_code(errc::closed).message());
}
