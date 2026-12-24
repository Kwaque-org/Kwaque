#include "src/base/error.h"
#include "src/broker/identity_text.h"
#include "src/broker/start_verdict.h"
#include "src/broker/store_judgement.h"
#include "src/runtime/error.h"
#include "src/runtime/file_error.h"

#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace {
using kwaque::errc;
using kwaque::broker::identity_text;
using kwaque::broker::judge_found_store;
using kwaque::broker::judge_opened_store;
using kwaque::broker::judge_store_failures;
using kwaque::broker::parse_cluster_id;
using kwaque::broker::start_action;
using kwaque::broker::start_call;
using kwaque::broker::start_reason;
using kwaque::broker::start_verdict;
using kwaque::broker::store_device;
using kwaque::broker::store_judgement;
using kwaque::broker::store_purpose;
using kwaque::model::broker_id;
using kwaque::model::cluster_id;
using kwaque::runtime::file_failure_detail;
using kwaque::runtime::operation_error;
using kwaque::storage::device_store_id;
using kwaque::storage::local_device_role;
using kwaque::storage::local_found_identity;
using kwaque::storage::local_store_context;
using kwaque::storage::local_store_identity;
using kwaque::storage::local_store_shard;
using kwaque::storage::storage_alignment;

template<typename Id>
Id id(std::uint8_t seed) {
    std::array<std::uint8_t, 16> octets{};
    octets.fill(seed);
    return Id::make(octets).value();
}

constexpr std::uint64_t alignment = 4096;

local_found_identity found(
  std::uint8_t cluster,
  std::uint8_t broker,
  std::uint8_t device,
  local_device_role role,
  std::uint32_t shards = 4,
  std::uint64_t made_alignment = alignment) {
    return {
      .owner = local_store_context::make(
                 id<cluster_id>(cluster),
                 id<broker_id>(broker),
                 id<device_store_id>(device),
                 local_store_shard)
                 .value(),
      .identity = local_store_identity{
        .layout_version = 1,
        .metadata_alignment
        = storage_alignment::make(kwaque::byte_count{made_alignment}).value(),
        .shard_count = shards,
        .role = role}};
}

store_device device(
  std::string path,
  local_device_role role,
  std::optional<local_found_identity> identity) {
    return {
      .path = std::move(path),
      .role = role,
      .mount_marker = std::nullopt,
      .found = identity};
}

operation_error coded(errc code) {
    return operation_error{code, kwaque::runtime::operation_kind::file};
}
operation_error budget_refused() {
    return operation_error{
      errc::resource_exhausted, kwaque::runtime::operation_kind::resource};
}
operation_error detailed(file_failure_detail detail) {
    return kwaque::runtime::make_file_error(
      kwaque::runtime::file_failure_code(detail), detail);
}

store_device failed(
  std::string path,
  local_device_role role,
  operation_error error,
  start_call at = start_call::identity) {
    return {
      .path = std::move(path),
      .role = role,
      .mount_marker = std::nullopt,
      .found = kwaque::runtime::failure(error),
      .at = at};
}

// A judgement with neither of a command's arguments.
store_judgement judged(
  std::span<const store_device> devices,
  std::uint32_t shards = 4,
  store_purpose purpose = store_purpose::start) {
    return judge_found_store(
      devices, shards, alignment, purpose, std::nullopt, std::nullopt);
}

bool names(const store_judgement& judgement, const std::string& text) {
    return std::any_of(
      judgement.reasons.begin(),
      judgement.reasons.end(),
      [&text](const std::string& reason) {
          return reason.find(text) != std::string::npos;
      });
}

constexpr auto all = local_device_role::all;
constexpr auto data = local_device_role::data;

} // namespace

BOOST_AUTO_TEST_CASE(store_judgement_names_identities_in_canonical_text) {
    const auto made = id<cluster_id>(0xab);
    const auto text = identity_text(made.bytes());
    BOOST_CHECK_EQUAL(text, "abababab-abab-abab-abab-abababababab");
    const auto parsed = parse_cluster_id(
      "ABABABAB-ABAB-ABAB-ABAB-ABABABABABAB");
    BOOST_REQUIRE(parsed.has_value());
    BOOST_CHECK(*parsed == made);
    BOOST_CHECK(!parse_cluster_id("00000000-0000-0000-0000-000000000000"));
    BOOST_CHECK(!parse_cluster_id("abababab-abab-abab-abab-ababababab"));
    BOOST_CHECK(!parse_cluster_id("abababababababababababababababababab"));
    BOOST_CHECK(!parse_cluster_id("abababab-abab-abab-abab-abababababag"));
}

BOOST_AUTO_TEST_CASE(store_judgement_opens_a_complete_matching_store) {
    const std::vector devices{
      device("/a", all, found(1, 2, 3, all)),
      device("/b", data, found(1, 2, 4, data))};
    const auto judgement = judged(devices, 4);
    BOOST_CHECK(judgement.proceeds());
    BOOST_CHECK(judgement.reasons.empty());
    BOOST_CHECK(judgement.published);
    BOOST_CHECK(*judgement.devices[1] == id<device_store_id>(4));
}

// A store is laid out per shard: its count is compared before anything
// else, both counts and the --smp value to start with named, in either
// direction.
BOOST_AUTO_TEST_CASE(store_judgement_refuses_another_shard_count_first) {
    for (const std::uint32_t running : {3U, 5U}) {
        const std::vector devices{
          device("/a", all, found(1, 2, 3, all)),
          // Another broker's device too: the count is named alone.
          device("/b", data, found(9, 9, 4, data))};
        const auto judgement = judged(devices, running);
        BOOST_CHECK(judgement.verdict.action == start_action::not_configured);
        BOOST_REQUIRE_EQUAL(judgement.reasons.size(), 2U);
        BOOST_CHECK(names(
          judgement,
          "/a holds a store made with 4 shards and this process runs "
            + std::to_string(running) + ": start with --smp 4"));
        BOOST_CHECK(!names(judgement, "belongs to"));
    }
}

BOOST_AUTO_TEST_CASE(store_judgement_refuses_another_cluster_or_broker) {
    {
        const std::vector devices{
          device("/a", all, found(1, 2, 3, all)),
          device("/b", data, found(7, 2, 4, data))};
        const auto judgement = judged(devices, 4);
        BOOST_CHECK(judgement.verdict.action == start_action::not_configured);
        BOOST_CHECK(names(judgement, "/b belongs to cluster"));
    }
    {
        const std::vector devices{
          device("/a", all, found(1, 2, 3, all)),
          device("/b", data, found(1, 8, 4, data))};
        const auto judgement = judged(devices, 4);
        BOOST_CHECK(judgement.verdict.action == start_action::not_configured);
        BOOST_CHECK(names(judgement, "/b belongs to broker"));
    }
}

BOOST_AUTO_TEST_CASE(store_judgement_refuses_a_copied_device) {
    const std::vector devices{
      device("/a", all, found(1, 2, 3, all)),
      device("/b", data, found(1, 2, 3, data))};
    const auto judgement = judged(devices, 4);
    BOOST_CHECK(judgement.verdict.action == start_action::not_configured);
    BOOST_CHECK(names(judgement, "hold the same device"));
}

BOOST_AUTO_TEST_CASE(store_judgement_refuses_a_contradicted_role_or_alignment) {
    {
        const std::vector devices{
          device("/a", all, found(1, 2, 3, all)),
          device("/b", data, found(1, 2, 4, all))};
        const auto judgement = judged(devices, 4);
        BOOST_CHECK(judgement.verdict.action == start_action::not_configured);
        BOOST_CHECK(names(
          judgement, "/b was made with role all and is configured as data"));
    }
    {
        const std::vector devices{
          device("/a", all, found(1, 2, 3, all, 4, 8192))};
        const auto judgement = judged(devices, 4);
        BOOST_CHECK(judgement.verdict.action == start_action::not_configured);
        BOOST_CHECK(names(judgement, "metadata alignment of 8192 bytes"));
    }
}

// A start opens only a store --initialize-store made; a data device beside
// one is pointed at --add-device.
BOOST_AUTO_TEST_CASE(store_judgement_start_refuses_a_missing_store) {
    {
        const std::vector devices{
          device("/a", all, std::nullopt), device("/b", data, std::nullopt)};
        const auto judgement = judged(devices, 4);
        BOOST_CHECK(judgement.verdict.action == start_action::not_configured);
        BOOST_CHECK(
          names(judgement, "/a holds no store: run kwaque --initialize-store"));
        BOOST_CHECK(
          names(judgement, "/b holds no store: run kwaque --initialize-store"));
        BOOST_CHECK(!names(judgement, "--add-device"));
    }
    {
        const std::vector devices{
          device("/a", all, found(1, 2, 3, all)),
          device("/b", data, std::nullopt)};
        const auto judgement = judged(devices, 4);
        BOOST_CHECK(judgement.verdict.action == start_action::not_configured);
        BOOST_CHECK(names(
          judgement,
          "/b holds no store: run kwaque --initialize-store --add-device /b"));
    }
}

// An identity that does not decode is damage to a start, which reads it as a
// store it would serve; to a command it is no store it finishes. The verdict
// says which device and file it is of.
BOOST_AUTO_TEST_CASE(store_judgement_sends_an_undecodable_identity_by_purpose) {
    auto undecodable = failed("/b", data, coded(errc::corrupt_data));
    undecodable.file
      = kwaque::runtime::file_path::make("/b/store.meta").value();
    const std::vector devices{
      device("/a", all, found(1, 2, 3, all)), undecodable};
    const auto started = judged(devices);
    BOOST_CHECK(
      (started.verdict
       == start_verdict{start_action::damage, start_reason::store_content}));
    BOOST_CHECK(started.device == std::size_t{1});
    BOOST_CHECK(started.file == undecodable.file);
    BOOST_REQUIRE(started.error.has_value());
    BOOST_CHECK(started.error->code() == errc::corrupt_data);
    BOOST_CHECK(
      judged(devices, 4, store_purpose::initialize).verdict.action
      == start_action::not_configured);
}

namespace {
constexpr std::array every_call{
  start_call::root,
  start_call::mount_marker,
  start_call::lock,
  start_call::probe,
  start_call::identity,
  start_call::contents};
constexpr std::array device_failures{
  file_failure_detail::device_io,
  file_failure_detail::device_gone,
  file_failure_detail::read_only,
  file_failure_detail::permission};
} // namespace

// Whichever call met it, a start goes on without a data device that failed
// while another holds data, and ends for the last one and for the device that
// holds the control records: status 6 for a permission, which is the host's to
// grant, and status 1 for the rest, each naming the device. A command never
// goes on without one.
BOOST_AUTO_TEST_CASE(store_judgement_decides_a_failed_device_at_every_call) {
    for (const auto at : every_call) {
        for (const auto detail : device_failures) {
            const auto error = detailed(detail);
            const auto ends
              = detail == file_failure_detail::permission
                  ? start_verdict{start_action::not_configured, start_reason::permission}
                  : start_verdict{
                      start_action::end_device, start_reason::device};
            const std::vector spared{
              device("/a", all, found(1, 2, 3, all)),
              failed("/b", data, error, at)};
            const auto goes_on = judged(spared);
            BOOST_CHECK(goes_on.proceeds());
            BOOST_CHECK(goes_on.reasons.empty());
            BOOST_CHECK(goes_on.set_aside == std::vector<std::size_t>{1});
            const auto commanded = judged(spared, 4, store_purpose::initialize);
            BOOST_CHECK(commanded.verdict == ends);
            BOOST_CHECK(commanded.set_aside.empty());

            const std::vector last{
              device(
                "/a",
                local_device_role::wal_control,
                found(1, 2, 3, local_device_role::wal_control)),
              failed("/b", data, error, at)};
            const auto without = judged(last);
            BOOST_CHECK(without.verdict == ends);
            BOOST_CHECK(without.device == std::size_t{1});
            BOOST_CHECK(without.set_aside.empty());
            BOOST_CHECK(names(without, "/b: "));

            const std::vector control{
              failed("/a", all, error, at),
              device("/b", data, found(1, 2, 4, data))};
            const auto uncontrolled = judged(control);
            BOOST_CHECK(uncontrolled.verdict == ends);
            BOOST_CHECK(uncontrolled.device == std::size_t{0});
        }
    }
}

// Two data devices that fail leave none where the first two were all: the start
// ends for the second, and names both.
BOOST_AUTO_TEST_CASE(store_judgement_keeps_one_data_device) {
    const auto error = detailed(file_failure_detail::device_io);
    const std::vector devices{
      failed("/b", data, error, start_call::root),
      device(
        "/a",
        local_device_role::wal_control,
        found(1, 2, 3, local_device_role::wal_control)),
      failed("/c", data, error, start_call::contents)};
    const auto judgement = judge_store_failures(devices, store_purpose::start);
    BOOST_CHECK(judgement.verdict.action == start_action::end_device);
    BOOST_CHECK(judgement.device == std::size_t{2});
    BOOST_CHECK(names(judgement, "/b: the storage device root cannot be read"));
    BOOST_CHECK(names(judgement, "/c: its store cannot be read"));
}

// Space and quota set no device aside at any call: a device set aside is not
// read, so nothing there could be freed (one with no room for its lock's file
// is used without it before it is judged). Descriptors are the process's, a
// budget the configuration's, and none of them is any device's.
BOOST_AUTO_TEST_CASE(store_judgement_sets_aside_only_for_the_device) {
    const auto with = [](operation_error error, start_call at) {
        return judged(
          std::vector{
            device("/a", all, found(1, 2, 3, all)),
            failed("/b", data, error, at),
            device("/c", data, found(1, 2, 5, data))});
    };
    for (const auto at : every_call) {
        for (const auto detail :
             {file_failure_detail::no_space, file_failure_detail::quota}) {
            const auto full = with(detailed(detail), at);
            BOOST_CHECK(
              (full.verdict
               == start_verdict{
                 start_action::not_configured, start_reason::space}));
            BOOST_CHECK(full.set_aside.empty());
        }
        const auto short_of = with(
          detailed(file_failure_detail::descriptor_limit), at);
        BOOST_CHECK(
          (short_of.verdict
           == start_verdict{
             start_action::end_device, start_reason::descriptors}));
        BOOST_CHECK(short_of.set_aside.empty());
        const auto budget = with(budget_refused(), at);
        BOOST_CHECK(
          (budget.verdict
           == start_verdict{
             start_action::not_configured, start_reason::budget}));
        BOOST_CHECK(
          with(coded(errc::timed_out), at).verdict.action
          == start_action::failed);
    }
}

// A root or a marker that is not what the configuration names refuses with
// status 6 whatever else is there, names itself and says what to do.
BOOST_AUTO_TEST_CASE(store_judgement_refuses_what_the_configuration_misnames) {
    auto missing = failed("/b", data, coded(errc::not_found), start_call::root);
    const auto refused = [](
                           const store_device& wrong, const std::string& text) {
        const std::vector devices{
          device("/a", all, found(1, 2, 3, all)),
          wrong,
          device("/c", data, found(1, 2, 5, data))};
        const auto judgement = judged(devices);
        BOOST_CHECK(
          (judgement.verdict
           == start_verdict{
             start_action::not_configured, start_reason::configuration}));
        BOOST_CHECK(judgement.set_aside.empty());
        BOOST_CHECK_MESSAGE(
          names(judgement, text), judgement.reasons.front() << " / " << text);
    };
    refused(
      missing,
      "/b: the storage device root is missing; a start creates none: run "
      "kwaque --initialize-store");
    missing.mount_marker = "mounted";
    refused(missing, "its mount marker is configured: mount the device");
    missing.at = start_call::mount_marker;
    refused(
      missing, "/b: its mount marker /b/mounted is missing: mount the device");
    for (const auto& [at, text] : std::array{
           std::pair{start_call::root, "not the configured directory"},
           std::pair{start_call::mount_marker, "no regular file on the device"},
           std::pair{start_call::lock, "its kwaque.pid is no regular file"}}) {
        auto wrong = failed("/b", data, coded(errc::wrong_context), at);
        wrong.mount_marker = "mounted";
        refused(wrong, text);
    }
}

// An initialization keeps every ID it finds, mints only where nothing is
// found, and refuses a --cluster-id the found store contradicts.
BOOST_AUTO_TEST_CASE(store_judgement_initialization_keeps_what_it_finds) {
    const std::vector devices{
      device("/a", all, found(1, 2, 3, all)), device("/b", data, std::nullopt)};
    const auto judgement = judged(devices, 4, store_purpose::initialize);
    BOOST_CHECK(judgement.proceeds());
    BOOST_CHECK(*judgement.cluster == id<cluster_id>(1));
    BOOST_CHECK(*judgement.broker == id<broker_id>(2));
    BOOST_CHECK(*judgement.devices[0] == id<device_store_id>(3));
    BOOST_CHECK(!judgement.devices[1]);
    BOOST_CHECK(!judgement.published);
    const auto other = judge_found_store(
      devices, 4, alignment, store_purpose::initialize, id<cluster_id>(5), {});
    BOOST_CHECK(other.verdict.action == start_action::not_configured);
    BOOST_CHECK(names(other, "--cluster-id names"));
    const std::vector nothing{
      device("/a", all, std::nullopt), device("/b", data, std::nullopt)};
    const auto fresh = judge_found_store(
      nothing, 4, alignment, store_purpose::initialize, id<cluster_id>(5), {});
    BOOST_CHECK(fresh.proceeds());
    BOOST_CHECK(*fresh.cluster == id<cluster_id>(5));
    BOOST_CHECK(!fresh.broker);
}

BOOST_AUTO_TEST_CASE(store_judgement_adds_only_a_pristine_data_device) {
    const std::vector devices{
      device("/a", all, found(1, 2, 3, all)), device("/b", data, std::nullopt)};
    BOOST_CHECK(
      judge_found_store(devices, 4, alignment, store_purpose::add_device, {}, 1)
        .proceeds());
    const auto control = judge_found_store(
      devices, 4, alignment, store_purpose::add_device, {}, 0);
    BOOST_CHECK(control.verdict.action == start_action::not_configured);
    BOOST_CHECK(names(control, "/a is not a data device"));
    const std::vector unfinished{
      device("/a", all, std::nullopt), device("/b", data, std::nullopt)};
    const auto incomplete = judge_found_store(
      unfinished, 4, alignment, store_purpose::add_device, {}, 1);
    BOOST_CHECK(incomplete.verdict.action == start_action::not_configured);
    BOOST_CHECK(names(incomplete, "/a is not part of a complete store"));
    // An addition cut after its identity was published is finished with the
    // ID it holds; one naming another store is refused.
    const std::vector held{
      device("/a", all, found(1, 2, 3, all)),
      device("/b", data, found(1, 2, 4, data))};
    const auto resumed = judge_found_store(
      held, 4, alignment, store_purpose::add_device, {}, 1);
    BOOST_CHECK(resumed.proceeds());
    BOOST_CHECK(*resumed.devices[1] == id<device_store_id>(4));
    const std::vector foreign{
      device("/a", all, found(1, 2, 3, all)),
      device("/b", data, found(1, 9, 4, data))};
    BOOST_CHECK(
      judge_found_store(foreign, 4, alignment, store_purpose::add_device, {}, 1)
        .verdict.action
      == start_action::not_configured);
}

namespace {
using kwaque::runtime::file_path;
using kwaque::storage::local_bootstrap_outcome;
using kwaque::storage::local_store_report;
using kwaque::storage::local_store_state;

local_store_report report(
  local_store_state state,
  std::optional<errc> reason = std::nullopt,
  std::string place = {}) {
    local_store_report made;
    made.state = state;
    if (reason) made.reason = coded(*reason);
    if (!place.empty()) made.place = file_path::make(place).value();
    return made;
}
// An opening that failed with `error`: each device's report, in order, and the
// one it failed on.
local_bootstrap_outcome ended(
  std::vector<local_store_report> reports,
  operation_error error,
  std::optional<std::size_t> on = std::nullopt) {
    local_bootstrap_outcome outcome;
    for (auto& each : reports)
        outcome.reports[outcome.inspected++] = each;
    outcome.failure.observe(error);
    outcome.failed_on = on;
    return outcome;
}
} // namespace

// What an opening found of each device, as a start and as the commands answer
// it.
BOOST_AUTO_TEST_CASE(store_judgement_tells_why_a_store_was_not_opened) {
    const std::vector devices{
      device("/a", all, found(1, 2, 3, all)),
      device("/b", data, found(1, 2, 4, data))};
    const std::array<std::size_t, 2> opened{0, 1};
    const auto existing = report(local_store_state::existing);
    auto holding = report(
      local_store_state::incomplete, std::nullopt, "/b/shards/0/segments");
    holding.has_payload = true;
    struct row final {
        local_bootstrap_outcome outcome;
        start_verdict start;
        start_action command;
        std::optional<std::size_t> device;
        std::string place, text;
    };
    const start_verdict misconfigured{
      start_action::not_configured, start_reason::configuration};
    const std::array rows{
      row{
        ended(
          {existing,
           report(
             local_store_state::corrupt, errc::corrupt_data, "/b/shards/0/x")},
          coded(errc::corrupt_data),
          1),
        {start_action::damage, start_reason::store_content},
        start_action::not_configured,
        1,
        "/b/shards/0/x",
        "/b: its store does not decode or names another store (corrupt data)"},
      row{
        ended(
          {report(
            local_store_state::unsupported,
            errc::unsupported_format,
            "/a/shards/0/control")},
          coded(errc::unsupported_format),
          0),
        {start_action::not_configured, start_reason::unsupported_format},
        start_action::not_configured,
        0,
        "/a/shards/0/control",
        "/a: it holds a name or format this build does not know"},
      row{
        ended({existing, holding}, coded(errc::not_found)),
        {start_action::damage, start_reason::missing},
        start_action::not_configured,
        1,
        "/b/shards/0/segments",
        "/b: store structure is missing while it holds data"},
      row{
        ended(
          {existing, report(local_store_state::incomplete)},
          coded(errc::not_found)),
        misconfigured,
        start_action::not_configured,
        1,
        "",
        "/b: holds an unfinished addition: run kwaque --initialize-store "
        "--add-device /b"},
      row{
        ended(
          {report(local_store_state::incomplete),
           report(local_store_state::incomplete)},
          coded(errc::not_found)),
        misconfigured,
        start_action::not_configured,
        0,
        "",
        "/a: holds an unfinished initialization: run kwaque "
        "--initialize-store"},
      row{
        ended(
          {existing, report(local_store_state::pristine)},
          coded(errc::not_found)),
        misconfigured,
        start_action::not_configured,
        1,
        "",
        "/b holds no store: run kwaque --initialize-store --add-device /b"},
      row{
        ended({existing, existing}, coded(errc::wrong_context)),
        misconfigured,
        start_action::not_configured,
        std::nullopt,
        "",
        "the devices hold something other than this store"},
      row{
        ended({}, budget_refused()),
        {start_action::not_configured, start_reason::budget},
        start_action::not_configured,
        std::nullopt,
        "",
        "the store cannot be "},
      row{
        ended({}, detailed(file_failure_detail::descriptor_limit), 0),
        {start_action::end_device, start_reason::descriptors},
        start_action::end_device,
        0,
        "",
        "/a: its store cannot be read"},
      row{
        ended({}, detailed(file_failure_detail::device_io), 0),
        {start_action::end_device, start_reason::device},
        start_action::end_device,
        0,
        "",
        "/a: its store cannot be read"},
    };
    for (const auto& each : rows) {
        const auto start = judge_opened_store(
          each.outcome, devices, opened, store_purpose::start, std::nullopt);
        BOOST_CHECK_MESSAGE(start.verdict == each.start, each.text);
        BOOST_CHECK(start.device == each.device);
        BOOST_CHECK_EQUAL(start.file ? start.file->value() : "", each.place);
        BOOST_CHECK_MESSAGE(
          names(start, each.text), start.reasons.front() << " / " << each.text);
        const auto command = judge_opened_store(
          each.outcome,
          devices,
          opened,
          store_purpose::initialize,
          std::nullopt);
        BOOST_CHECK_MESSAGE(command.verdict.action == each.command, each.text);
    }
}

// The device being added holds nothing yet, or what an interrupted addition
// left: neither is why the store was not opened.
BOOST_AUTO_TEST_CASE(store_judgement_does_not_blame_the_device_it_adds) {
    const std::vector devices{
      device("/a", all, found(1, 2, 3, all)),
      device("/b", data, found(1, 2, 4, data)),
      device("/c", data, std::nullopt)};
    const std::array<std::size_t, 3> opened{0, 1, 2};
    auto begun = report(local_store_state::incomplete);
    begun.bootstrap_compatible = true;
    for (const auto& adding : {report(local_store_state::pristine), begun}) {
        const auto judgement = judge_opened_store(
          ended(
            {report(local_store_state::existing),
             report(
               local_store_state::unsupported,
               errc::unsupported_format,
               "/b/shards/0/segments/x"),
             adding},
            coded(errc::unsupported_format),
            1),
          devices,
          opened,
          store_purpose::add_device,
          std::size_t{2});
        BOOST_CHECK(judgement.device == std::size_t{1});
        BOOST_CHECK_EQUAL(judgement.reasons.size(), 1U);
    }
}

// The device an opening failed on is set aside as one whose identity failed is,
// by its configured index and beside those set aside before it; the last data
// device left ends the start.
BOOST_AUTO_TEST_CASE(store_judgement_sets_aside_what_fails_as_it_is_opened) {
    const auto error = detailed(file_failure_detail::device_io);
    std::vector devices{
      failed("/b", data, error, start_call::root),
      device("/a", all, found(1, 2, 3, all)),
      device("/c", data, found(1, 2, 5, data))};
    const std::array<std::size_t, 2> opened{1, 2};
    const auto outcome = ended({report(local_store_state::existing)}, error, 1);
    const auto judgement = judge_opened_store(
      outcome, devices, opened, store_purpose::start, std::nullopt);
    BOOST_CHECK(judgement.proceeds());
    BOOST_CHECK((judgement.set_aside == std::vector<std::size_t>{0, 2}));
    devices[1].role = local_device_role::wal_control;
    const auto last = judge_opened_store(
      outcome, devices, opened, store_purpose::start, std::nullopt);
    BOOST_CHECK(last.verdict.action == start_action::end_device);
    BOOST_CHECK(last.device == std::size_t{2});
}

// A command that failed on a device says so, and not that the initialization
// or the addition it is finishing is unfinished.
BOOST_AUTO_TEST_CASE(store_judgement_tells_a_command_what_failed_it) {
    const std::vector devices{
      device("/a", all, found(1, 2, 3, all)), device("/b", data, std::nullopt)};
    const std::array<std::size_t, 2> opened{0, 1};
    auto unfinished = report(local_store_state::incomplete);
    unfinished.bootstrap_compatible = true;
    const auto failing = judge_opened_store(
      ended(
        {unfinished, report(local_store_state::pristine)},
        detailed(file_failure_detail::device_io),
        1),
      devices,
      opened,
      store_purpose::initialize,
      std::nullopt);
    BOOST_CHECK(failing.verdict.action == start_action::end_device);
    BOOST_CHECK(!names(failing, "unfinished"));
    // The device being added is no reason for another's refusal.
    const auto adding = judge_opened_store(
      ended(
        {report(local_store_state::incomplete),
         report(local_store_state::pristine)},
        coded(errc::not_found)),
      devices,
      opened,
      store_purpose::add_device,
      1);
    BOOST_CHECK(adding.verdict.action == start_action::not_configured);
    BOOST_CHECK(names(adding, "/a: holds an unfinished initialization"));
    BOOST_CHECK(!names(adding, "/b"));
}
