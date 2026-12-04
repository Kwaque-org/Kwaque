#include "src/base/units.h"
#include "src/runtime/file.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/fault_schedule.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/storage_fault_key.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/memory.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/later.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <exception>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace {
using namespace kwaque;
using namespace kwaque::simulation;
using kwaque::simulation::testing::pump_until;
using runtime::builtin_fault_point;
using runtime::fault_action;
using runtime::fault_decision;
using runtime::file_failure_detail;
constexpr std::uint64_t seed = 71;

template<typename T, typename Error>
T checked(std::expected<T, Error> result) {
    BOOST_REQUIRE(result.has_value());
    return std::move(*result);
}
template<typename Error>
void checked(std::expected<void, Error> result) {
    BOOST_REQUIRE(result.has_value());
}

scheduler_limits scheduler_budget() {
    return checked(
      scheduler_limits::make(
        {.pending_events = 512,
         .events_per_pump = 64,
         .total_events = 100000,
         .maximum_deadline = runtime::monotonic_time{1000000}}));
}
trace_limits trace_budget(std::uint32_t entries = 65536) {
    return checked(
      trace_limits::make(
        {.entries = entries,
         .encoded_bytes = canonical_header_encoded_size
                          + static_cast<std::uint64_t>(entries)
                              * canonical_entry_encoded_size,
         .line_bytes = 1_KiB}));
}
fake_file_system_config config(
  std::optional<fake_crash_policy> policy = std::nullopt,
  std::uint64_t scope = 1) {
    fake_file_system_config result;
    result.logical_capacity = byte_count{16_MiB};
    result.maximum_objects = 256;
    result.maximum_open_handles = 16;
    result.maximum_pending_operations = 16;
    result.crash_policy = policy;
    result.device_scope = scope;
    return result;
}
trace_header
header(const scheduler_limits& scheduling, const trace_limits& tracing) {
    return trace_header::current(
      seed,
      deterministic_random_algorithm_version,
      deterministic_random_coordinate_version,
      simulation::trace_budget(scheduling),
      tracing,
      {},
      {});
}
struct fixture final {
    trace_limits limits;
    event_trace owned_trace;
    scheduler events;
    std::unique_ptr<fault_schedule> faults;
    std::unique_ptr<fake_file_system> files;
    explicit fixture(
      fake_file_system_config configuration = config(),
      seastar::chunked_vector<fault_rule> rules = {},
      std::uint32_t entries = 65536,
      event_trace* replay = nullptr)
      : limits(trace_budget(entries))
      , owned_trace(header(scheduler_budget(), limits), limits)
      , events(scheduler_budget(), replay ? replay : &owned_trace) {
        faults = checked(
          fault_schedule::make(
            events, replay ? *replay : owned_trace, seed, std::move(rules)));
        files = checked(
          fake_file_system::make(std::move(configuration), events, *faults));
    }
    template<typename T>
    seastar::future<T> drive(seastar::future<T> waiting) {
        co_await pump_until(events, waiting);
        co_return co_await std::move(waiting);
    }
    canonical_fake_path path(std::string_view name) {
        return checked(
          fake_file_test_access::resolve(
            *files, std::string{"/kwaque/"} + std::string{name}));
    }
    runtime::file_path public_path(std::string_view name) {
        return checked(
          runtime::file_path::make(
            std::string{"/kwaque/"} + std::string{name}));
    }
    void create(std::string_view name) {
        static_cast<void>(
          checked(fake_file_test_access::create_file(*files, path(name))));
    }
    void write(std::string_view name, char value, std::uint64_t position = 0) {
        const std::string data(4096, value);
        static_cast<void>(checked(
          fake_file_test_access::write(
            *files,
            path(name),
            position,
            std::as_bytes(std::span{data.data(), data.size()}))));
    }
    void sync(std::string_view name) {
        checked(fake_file_test_access::flush(*files, path(name)));
    }
    void sync_root() {
        checked(fake_file_test_access::sync_directory(*files, path("")));
    }
    std::string read(
      std::string_view name,
      std::uint64_t position = 0,
      std::size_t length = 4096) {
        std::array<std::byte, 8192> data{};
        BOOST_REQUIRE_LE(length, data.size());
        const auto bytes = checked(
          fake_file_test_access::read(
            *files,
            path(name),
            position,
            std::span<std::byte>{data.data(), length}));
        return std::string{
          reinterpret_cast<const char*>(data.data()),
          static_cast<std::size_t>(bytes.value())};
    }
    std::set<std::string> names() {
        auto entries = checked(fake_file_test_access::list(*files, path("")));
        std::set<std::string> result;
        for (const auto& entry : entries)
            result.insert(entry.name);
        return result;
    }
};

fault_rule rule(
  builtin_fault_point point,
  fault_decision decision,
  std::optional<runtime::fault_object_key> object = std::nullopt) {
    return checked(
      fault_rule::make(
        checked(fault_rule_id::make(1)),
        point,
        object,
        runtime::fault_occurrence::first(),
        runtime::fault_occurrence::first(),
        fault_selector::once(),
        decision));
}
// The first flush, of `object` or of any, fails before its effect.
fault_rule
failed_flush(std::optional<runtime::fault_object_key> object = std::nullopt) {
    return rule(
      builtin_fault_point::file_flush,
      checked(
        fault_decision::make_file_failure(
          fault_action::file_failure_before_effect,
          file_failure_detail::device_io)),
      object);
}
bytes::fragmented_buffer payload(char value) {
    const std::string data(4096, value);
    return checked(
      bytes::fragmented_buffer::copy_of(std::span{data.data(), data.size()}));
}
void stable_file(fixture& test, std::string_view name, char value) {
    test.create(name);
    test.write(name, value);
    test.sync(name);
    test.sync_root();
}
} // namespace

SEASTAR_TEST_CASE(
  selective_crash_preserves_synced_bytes_and_zero_full_endpoints) {
    for (const auto percent : {std::uint8_t{0}, std::uint8_t{100}}) {
        fixture test{config(
          fake_crash_policy{
            .data_percent = percent,
            .namespace_percent = percent,
            .eof_percent = percent})};
        stable_file(test, "file", 'a');
        test.write("file", 'b');
        test.write("file", 'c', 4096);
        checked(co_await test.drive(test.files->crash()));
        BOOST_CHECK_EQUAL(
          test.read("file"), std::string(4096, percent == 0 ? 'a' : 'b'));
        BOOST_CHECK_EQUAL(
          test.read("file", 4096),
          percent == 0 ? std::string{} : std::string(4096, 'c'));
        const auto first = checked(
          fake_file_test_access::snapshot(*test.files));
        checked(co_await test.drive(test.files->crash()));
        const auto second = checked(
          fake_file_test_access::snapshot(*test.files));
        BOOST_CHECK_EQUAL(
          test.read("file"), std::string(4096, percent == 0 ? 'a' : 'b'));
        BOOST_CHECK_EQUAL(first.namespace_groups, 0U);
        BOOST_CHECK_EQUAL(second.namespace_groups, 0U);
        BOOST_CHECK_EQUAL(second.crash_epoch, first.crash_epoch + 1U);
    }
}

SEASTAR_TEST_CASE(selective_crash_separates_eof_from_bytes_and_cleared_tail) {
    fixture test{config(
      fake_crash_policy{
        .data_percent = 100, .namespace_percent = 0, .eof_percent = 100})};
    stable_file(test, "file", 'a');
    checked(
      fake_file_test_access::truncate(*test.files, test.path("file"), 1000));
    checked(
      fake_file_test_access::truncate(*test.files, test.path("file"), 4096));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(
      test.read("file"), std::string(1000, 'a') + std::string(3096, '\0'));
    checked(
      fake_file_test_access::truncate(*test.files, test.path("file"), 700));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(700, 'a'));
    checked(
      fake_file_test_access::truncate(*test.files, test.path("file"), 4096));
    BOOST_CHECK_EQUAL(
      test.read("file"), std::string(700, 'a') + std::string(3396, '\0'));

    fixture length_only{config(
      fake_crash_policy{
        .data_percent = 0, .namespace_percent = 100, .eof_percent = 100})};
    length_only.create("file");
    length_only.write("file", 'x');
    checked(co_await length_only.drive(length_only.files->crash()));
    BOOST_CHECK_EQUAL(length_only.read("file"), std::string(4096, '\0'));
}

SEASTAR_TEST_CASE(
  selective_crash_granules_are_partial_stable_and_device_scoped) {
    std::array<std::string, 3> observed;
    for (std::size_t run = 0; run < observed.size(); ++run) {
        fixture test{config(
          fake_crash_policy{
            .data_percent = 50, .eof_percent = 0, .granule_bytes = 64},
          run == 2 ? 2 : 1)};
        stable_file(test, "file", 'a');
        if (run == 1) {
            deterministic_random unrelated{seed};
            auto stream = checked(
              unrelated.stream(random_domain::runtime_stream, 987));
            for (unsigned index = 0; index < 1000; ++index)
                static_cast<void>(stream.next_u64());
        }
        test.write("file", 'b');
        checked(co_await test.drive(test.files->crash()));
        observed[run] = test.read("file");
        for (std::size_t offset = 0; offset < observed[run].size();
             offset += 64) {
            const auto granule = observed[run].substr(offset, 64);
            BOOST_CHECK(
              granule == std::string(64, 'a')
              || granule == std::string(64, 'b'));
        }
        BOOST_CHECK(observed[run].find('a') != std::string::npos);
        BOOST_CHECK(observed[run].find('b') != std::string::npos);
    }
    BOOST_CHECK_EQUAL(observed[0], observed[1]);
    BOOST_CHECK(observed[0] != observed[2]);
}

SEASTAR_TEST_CASE(
  selective_namespace_rename_keeps_before_images_and_atomic_endpoints) {
    for (const auto percent : {std::uint8_t{0}, std::uint8_t{100}}) {
        fixture test{config(fake_crash_policy{.namespace_percent = percent})};
        stable_file(test, "a", 'a');
        stable_file(test, "b", 'b');
        checked(
          co_await test.drive(
            test.files->rename(test.public_path("a"), test.public_path("b"))));
        checked(co_await test.drive(test.files->crash()));
        BOOST_CHECK_EQUAL(
          test.read("b"), std::string(4096, percent == 0 ? 'b' : 'a'));
        BOOST_CHECK(
          test.names()
          == (percent == 0 ? std::set<std::string>{"a", "b"} : std::set<std::string>{"b"}));
        checked(co_await test.drive(test.files->crash()));
        BOOST_CHECK_EQUAL(
          test.read("b"), std::string(4096, percent == 0 ? 'b' : 'a'));
        const auto snapshot = checked(
          fake_file_test_access::snapshot(*test.files));
        for (const auto& object : snapshot.objects)
            BOOST_CHECK_EQUAL(object.history_references, 0U);
        BOOST_CHECK_EQUAL(snapshot.objects.size(), percent == 0 ? 3U : 2U);
    }
}

SEASTAR_TEST_CASE(
  selective_namespace_independent_names_and_parent_dependencies) {
    fixture test{config(fake_crash_policy{.namespace_percent = 50})};
    for (unsigned index = 0; index < 32; ++index)
        test.create("f" + std::to_string(index));
    checked(
      co_await test.drive(
        test.files->create_directories(test.public_path("parent/child"))));
    test.create("parent/child/file");
    checked(co_await test.drive(test.files->crash()));
    const auto names = test.names();
    BOOST_CHECK(!names.empty());
    BOOST_CHECK_LT(names.size(), 33U);
    const auto snapshot = checked(fake_file_test_access::snapshot(*test.files));
    for (const auto& object : snapshot.objects) {
        BOOST_CHECK_EQUAL(object.history_references, 0U);
        BOOST_CHECK(object.id == 1 || object.visible_links != 0);
        BOOST_CHECK(object.visible_entries == object.durable_entries);
    }
}

// A device that is down takes nothing: a submission is refused and changes
// nothing, and the device holds what it held when it is brought back.
SEASTAR_TEST_CASE(a_device_that_is_down_refuses_every_submission) {
    fixture test{config()};
    stable_file(test, "a", 'a');
    fake_file_test_access::set_down(*test.files, true);
    const auto refused = co_await test.drive(
      test.files->rename(test.public_path("a"), test.public_path("b")));
    BOOST_REQUIRE(!refused.has_value());
    BOOST_CHECK(refused.error().code() == errc::unavailable);
    BOOST_CHECK(test.names() == std::set<std::string>{"a"});
    BOOST_CHECK_EQUAL(test.files->pending_operations(), 0U);
    fake_file_test_access::set_down(*test.files, false);
    checked(
      co_await test.drive(
        test.files->rename(test.public_path("a"), test.public_path("b"))));
    BOOST_CHECK(test.names() == std::set<std::string>{"b"});
}

// Every crash leaves the device down: the one asked for, one a crash policy
// selects from, a crash fault on an operation, and a test's synchronous
// crash. While it is down every submission but another crash is refused as
// unavailable and changes nothing, so what the crashed process still runs
// changes nothing; another crash is taken, and leaves it down. power_on()
// brings it back, and schedules and traces nothing.
SEASTAR_TEST_CASE(a_crash_leaves_the_device_down_until_power_on) {
    enum class way : std::uint8_t { asked, selective, fault, synchronous };
    for (const auto crash :
         {way::asked, way::selective, way::fault, way::synchronous}) {
        seastar::chunked_vector<fault_rule> rules;
        if (crash == way::fault)
            rules.push_back(rule(
              builtin_fault_point::file_write, fault_decision::make_crash()));
        fixture test{
          config(
            crash == way::selective
              ? std::optional{fake_crash_policy{.namespace_percent = 100}}
              : std::nullopt),
          std::move(rules)};
        stable_file(test, "a", 'a');
        if (crash == way::fault) {
            auto owner = checked(
              co_await test.drive(test.files->open(
                test.public_path("a"),
                {.access = runtime::file_access::read_write})));
            BOOST_REQUIRE(!(co_await test.drive(owner.write(
                              runtime::file_position{}, payload('b'))))
                             .has_value());
            static_cast<void>(co_await test.drive(owner.close()));
        } else if (crash == way::synchronous) {
            fake_file_test_access::crash(*test.files);
        } else {
            checked(co_await test.drive(test.files->crash()));
        }
        const auto changes = fake_file_test_access::device_changes(*test.files);
        const auto renamed = co_await test.drive(
          test.files->rename(test.public_path("a"), test.public_path("b")));
        BOOST_REQUIRE(!renamed.has_value());
        BOOST_CHECK(renamed.error().code() == errc::unavailable);
        const auto created = co_await test.drive(test.files->open(
          test.public_path("c"),
          {.access = runtime::file_access::read_write, .create = true}));
        BOOST_REQUIRE(!created.has_value());
        BOOST_CHECK(created.error().code() == errc::unavailable);
        BOOST_CHECK(test.names() == std::set<std::string>{"a"});
        BOOST_CHECK_EQUAL(test.files->pending_operations(), 0U);
        BOOST_CHECK_EQUAL(
          fake_file_test_access::device_changes(*test.files), changes);
        checked(co_await test.drive(test.files->crash()));
        const auto looked = co_await test.drive(
          test.files->exists(test.public_path("a")));
        BOOST_REQUIRE(!looked.has_value());
        BOOST_CHECK(looked.error().code() == errc::unavailable);
        const auto traced = test.owned_trace.entries().size();
        const auto scheduled = test.events.pending_events();
        test.files->power_on();
        BOOST_CHECK_EQUAL(test.owned_trace.entries().size(), traced);
        BOOST_CHECK_EQUAL(test.events.pending_events(), scheduled);
        checked(
          co_await test.drive(
            test.files->rename(test.public_path("a"), test.public_path("b"))));
        BOOST_CHECK(test.names() == std::set<std::string>{"b"});
    }
}

// The device counts the operations it applied that may have changed it, and
// no other: a sweep of crashes takes one cut after each.
SEASTAR_TEST_CASE(device_changes_count_what_may_change_the_device) {
    fixture test{config()};
    const auto before = fake_file_test_access::device_changes(*test.files);
    BOOST_CHECK(
      !checked(co_await test.drive(test.files->exists(test.public_path("d")))));
    BOOST_CHECK_EQUAL(
      fake_file_test_access::device_changes(*test.files), before);
    checked(
      co_await test.drive(
        test.files->create_directories(test.public_path("d"))));
    BOOST_CHECK_EQUAL(
      fake_file_test_access::device_changes(*test.files), before + 1);
    checked(
      co_await test.drive(
        test.files->rename(test.public_path("d"), test.public_path("e"))));
    BOOST_CHECK_EQUAL(
      fake_file_test_access::device_changes(*test.files), before + 2);
    // A device that is down applies nothing.
    fake_file_test_access::set_down(*test.files, true);
    BOOST_CHECK(!(co_await test.drive(test.files->rename(
                    test.public_path("e"), test.public_path("f"))))
                   .has_value());
    BOOST_CHECK_EQUAL(
      fake_file_test_access::device_changes(*test.files), before + 2);
    fake_file_test_access::set_down(*test.files, false);
}

// Unsynced names chosen one by one: of the groups pending at the crash,
// oldest first, those the policy names survive and no other does.
SEASTAR_TEST_CASE(selective_namespace_survivors_are_the_ones_named) {
    for (const std::uint64_t named :
         {std::uint64_t{0},
          std::uint64_t{0b010},
          std::uint64_t{0b101},
          std::uint64_t{0b111}}) {
        fixture test{config(fake_crash_policy{.namespace_survivors = named})};
        std::set<std::string> expected;
        for (unsigned index = 0; index < 3; ++index) {
            const auto name = "f" + std::to_string(index);
            test.create(name);
            if (((named >> index) & 1U) != 0) expected.insert(name);
        }
        BOOST_CHECK_EQUAL(
          fake_file_test_access::pending_namespace_groups(*test.files), 3U);
        checked(co_await test.drive(test.files->crash()));
        BOOST_CHECK(test.names() == expected);
        BOOST_CHECK_EQUAL(
          fake_file_test_access::pending_namespace_groups(*test.files), 0U);
        // A second crash decides nothing again.
        checked(co_await test.drive(test.files->crash()));
        BOOST_CHECK(test.names() == expected);
    }
    // A dependency still forces a group the policy did not name: a file's
    // name keeps the directory it is in.
    fixture nested{config(fake_crash_policy{.namespace_survivors = 0b10})};
    checked(
      co_await nested.drive(
        nested.files->create_directories(nested.public_path("parent"))));
    nested.create("parent/file");
    checked(co_await nested.drive(nested.files->crash()));
    BOOST_CHECK(nested.names() == std::set<std::string>{"parent"});
}

SEASTAR_TEST_CASE(
  selective_crash_cannot_undo_successful_file_or_directory_sync) {
    fixture test{config(fake_crash_policy{})};
    stable_file(test, "a", 'a');
    test.write("a", 'b');
    test.sync("a");
    checked(
      co_await test.drive(
        test.files->rename(test.public_path("a"), test.public_path("b"))));
    test.sync_root();
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK(test.names() == std::set<std::string>{"b"});
    BOOST_CHECK_EQUAL(test.read("b"), std::string(4096, 'b'));
}

SEASTAR_TEST_CASE(typed_write_failures_report_no_partial_and_complete_effects) {
    for (const auto action :
         {fault_action::file_failure_before_effect,
          fault_action::file_failure_after_prefix,
          fault_action::file_failure_after_effect}) {
        seastar::chunked_vector<fault_rule> rules;
        rules.push_back(rule(
          builtin_fault_point::file_write,
          checked(
            fault_decision::make_file_failure(
              action,
              file_failure_detail::no_space,
              byte_count{
                action == fault_action::file_failure_after_prefix ? 512U
                                                                  : 0U}))));
        fixture test{config(), std::move(rules)};
        stable_file(test, "file", 'a');
        auto owner = checked(
          co_await test.drive(test.files->open(
            test.public_path("file"),
            {.access = runtime::file_access::read_write})));
        const auto failed = co_await test.drive(
          owner.write(runtime::file_position{}, payload('b')));
        const auto reflush = co_await test.drive(owner.flush());
        const auto closed = co_await test.drive(owner.close());
        BOOST_REQUIRE(!failed.has_value());
        BOOST_REQUIRE(!closed.has_value());
        BOOST_CHECK(closed.error() == failed.error());
        BOOST_CHECK(failed.error().code() == errc::resource_exhausted);
        BOOST_CHECK(
          checked(runtime::file_detail(failed.error()))
          == file_failure_detail::no_space);
        BOOST_REQUIRE(!reflush.has_value());
        const auto bytes = action == fault_action::file_failure_before_effect
                             ? 0U
                           : action == fault_action::file_failure_after_prefix
                             ? 512U
                             : 4096U;
        BOOST_CHECK_EQUAL(
          test.read("file"),
          std::string(bytes, 'b') + std::string(4096U - bytes, 'a'));
        checked(co_await test.drive(test.files->crash()));
        BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
    }
}

SEASTAR_TEST_CASE(
  failed_flush_notification_does_not_prove_loss_or_allow_healing) {
    for (const auto action :
         {fault_action::file_failure_before_effect,
          fault_action::file_failure_after_effect}) {
        seastar::chunked_vector<fault_rule> rules;
        rules.push_back(rule(
          builtin_fault_point::file_flush,
          checked(
            fault_decision::make_file_failure(
              action, file_failure_detail::device_io))));
        fixture test{config(), std::move(rules)};
        stable_file(test, "file", 'a');
        auto owner = checked(
          co_await test.drive(test.files->open(
            test.public_path("file"),
            {.access = runtime::file_access::read_write})));
        static_cast<void>(checked(
          co_await test.drive(
            owner.write(runtime::file_position{}, payload('b')))));
        const auto failed = co_await test.drive(owner.flush());
        const auto attempts = fake_file_test_access::submitted(
          *test.files, fake_submission_kind::flush);
        const auto repeated = co_await test.drive(owner.flush());
        const auto closed = co_await test.drive(owner.close());
        BOOST_REQUIRE(!failed.has_value());
        BOOST_REQUIRE(!repeated.has_value());
        BOOST_CHECK(repeated.error() == failed.error());
        BOOST_REQUIRE(!closed.has_value());
        BOOST_CHECK(closed.error() == failed.error());
        BOOST_CHECK_EQUAL(
          fake_file_test_access::submitted(
            *test.files, fake_submission_kind::flush),
          attempts);
        checked(co_await test.drive(test.files->crash()));
        BOOST_CHECK_EQUAL(
          test.read("file"),
          std::string(
            4096,
            action == fault_action::file_failure_after_effect ? 'b' : 'a'));
    }
}

SEASTAR_TEST_CASE(
  typed_native_transport_preserves_every_cause_and_a_broad_failure) {
    for (const auto cause :
         {file_failure_detail::unknown,
          file_failure_detail::no_space,
          file_failure_detail::descriptor_limit,
          file_failure_detail::read_only,
          file_failure_detail::permission,
          file_failure_detail::device_io,
          file_failure_detail::quota}) {
        seastar::chunked_vector<fault_rule> rules;
        rules.push_back(rule(
          builtin_fault_point::file_flush,
          checked(
            fault_decision::make_file_failure(
              fault_action::file_failure_before_effect, cause))));
        fixture test{config(), std::move(rules)};
        stable_file(test, "file", 'a');
        auto owner = checked(
          co_await test.drive(test.files->open(test.public_path("file"), {})));
        const auto failed = co_await test.drive(owner.flush());
        const auto closed = co_await test.drive(owner.close());
        BOOST_REQUIRE(!failed.has_value());
        BOOST_REQUIRE(!closed.has_value());
        BOOST_CHECK(closed.error() == failed.error());
        BOOST_CHECK(checked(runtime::file_detail(failed.error())) == cause);
        BOOST_CHECK(failed.error().code() == runtime::file_failure_code(cause));
        BOOST_REQUIRE_EQUAL(failed.error().context_size(), 4U);
        BOOST_CHECK(
          failed.error().context_at(0)->key
          == runtime::operation_context_key::detail);
        BOOST_CHECK(
          failed.error().context_at(1)->key
          == runtime::operation_context_key::bytes);
        BOOST_CHECK_EQUAL(failed.error().context_at(1)->value, 0U);
        BOOST_CHECK_EQUAL(failed.error().context_at(2)->value, 2U);
        BOOST_CHECK_EQUAL(failed.error().context_at(3)->value, 2U);
    }
    // A failure without a cause is still a failed flush: it fences the file
    // as a typed one does, so a retry cannot report the data durable.
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(
      rule(builtin_fault_point::file_flush, fault_decision::make_error()));
    fixture broad{config(), std::move(rules)};
    stable_file(broad, "file", 'a');
    auto owner = checked(
      co_await broad.drive(broad.files->open(broad.public_path("file"), {})));
    const auto flushes = fake_file_test_access::submitted(
      *broad.files, fake_submission_kind::flush);
    auto failed = co_await broad.drive(owner.flush());
    auto retried = co_await broad.drive(owner.flush());
    const auto closed = co_await broad.drive(owner.close());
    BOOST_REQUIRE(!failed.has_value());
    BOOST_CHECK(failed.error().code() == errc::io_failure);
    BOOST_CHECK(
      checked(runtime::file_detail(failed.error()))
      == file_failure_detail::unknown);
    BOOST_REQUIRE(!retried.has_value());
    BOOST_CHECK(retried.error() == failed.error());
    BOOST_CHECK_EQUAL(
      fake_file_test_access::submitted(
        *broad.files, fake_submission_kind::flush),
      flushes + 1U);
    BOOST_REQUIRE(!closed.has_value());
    BOOST_CHECK(closed.error() == failed.error());
}

SEASTAR_TEST_CASE(
  selective_crash_rejects_insufficient_scratch_and_trace_before_effect) {
    for (const bool trace_pressure : {false, true}) {
        auto policy = fake_crash_policy{
          .data_percent = 100, .namespace_percent = 100, .eof_percent = 100};
        if (!trace_pressure) policy.maximum_scratch_bytes = byte_count{16_KiB};
        fixture test{config(policy), {}, trace_pressure ? 32U : 65536U};
        stable_file(test, "file", 'a');
        test.write("file", 'b');
        const auto before = checked(
          fake_file_test_access::snapshot(*test.files));
        const auto failed = co_await test.drive(test.files->crash());
        const auto after = checked(
          fake_file_test_access::snapshot(*test.files));
        BOOST_REQUIRE(!failed.has_value());
        BOOST_CHECK(failed.error().code() == errc::resource_exhausted);
        BOOST_CHECK_EQUAL(before.crash_epoch, after.crash_epoch);
        BOOST_CHECK_EQUAL(before.retained_capacity, after.retained_capacity);
        BOOST_CHECK(before.objects == after.objects);
        BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'b'));
        BOOST_CHECK(test.files->state() == fake_file_system_state::open);
        // A crash refused before its effect crashed nothing: the device is
        // still up.
        if (!trace_pressure)
            BOOST_CHECK(checked(
              co_await test.drive(
                test.files->exists(test.public_path("file")))));
    }
}

SEASTAR_TEST_CASE(
  selective_crash_stop_joins_suspended_work_and_rolls_back_preparation) {
    fixture test{config(
      fake_crash_policy{
        .data_percent = 50, .eof_percent = 100, .granule_bytes = 64})};
    stable_file(test, "file", 'a');
    for (std::uint64_t page = 0; page < 64; ++page)
        test.write("file", 'b', page * 4096U);
    auto crashing = test.files->crash();
    checked(test.events.advance_to_next());
    BOOST_REQUIRE(checked(test.events.step()));
    BOOST_REQUIRE(checked(test.events.step()));
    const bool suspended = !crashing.available()
                           && test.files->state()
                                == fake_file_system_state::crashing;
    auto during = co_await test.files->stat(test.public_path("file"));
    auto stopping = test.files->stop();
    const auto stopped = co_await test.drive(std::move(stopping));
    const auto crashed = co_await std::move(crashing);
    BOOST_CHECK(suspended);
    BOOST_REQUIRE(!during.has_value());
    BOOST_CHECK(during.error().code() == errc::unavailable);
    BOOST_REQUIRE(stopped.has_value());
    BOOST_REQUIRE(!crashed.has_value());
    BOOST_CHECK(crashed.error().code() == errc::aborted);
    BOOST_CHECK(test.files->state() == fake_file_system_state::stopped);
    BOOST_CHECK_EQUAL(
      checked(
        fake_file_test_access::volatile_page_count(
          *test.files, test.path("file"))),
      64U);
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'b'));
    BOOST_CHECK_EQUAL(test.files->pending_operations(), 0U);
}

SEASTAR_TEST_CASE(selective_crash_allocation_failure_preserves_both_versions) {
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
    fixture test{
      config(fake_crash_policy{.data_percent = 50, .granule_bytes = 64})};
    stable_file(test, "file", 'a');
    test.write("file", 'b');
    const auto before = checked(fake_file_test_access::snapshot(*test.files));
    auto crashing = test.files->crash();
    checked(test.events.advance_to_next());
    BOOST_REQUIRE(checked(test.events.step()));
    auto& injector = seastar::memory::local_failure_injector();
    injector.fail_after(0);
    const auto stepped = test.events.step();
    const bool injected = injector.failed();
    injector.cancel();
    bool allocation_failure = false;
    try {
        static_cast<void>(co_await test.drive(std::move(crashing)));
    } catch (const std::bad_alloc&) {
        allocation_failure = true;
    } catch (const std::runtime_error& error) {
        // The C allocator returns null; the digest wrapper reports that
        // failure as an exception at its own boundary.
        allocation_failure = std::string_view{error.what()}
                             == "failed to allocate SHA-256 context";
        BOOST_CHECK_MESSAGE(allocation_failure, error.what());
    }
    BOOST_REQUIRE(stepped.has_value());
    BOOST_CHECK(injected && allocation_failure);
    const auto after = checked(fake_file_test_access::snapshot(*test.files));
    BOOST_CHECK(before.objects == after.objects);
    BOOST_CHECK_EQUAL(before.retained_capacity, after.retained_capacity);
    BOOST_CHECK_EQUAL(after.crash_epoch, 0U);
    BOOST_CHECK(test.files->state() == fake_file_system_state::open);
    BOOST_CHECK_EQUAL(test.files->pending_operations(), 0U);
#endif
    co_return;
}

SEASTAR_TEST_CASE(
  recursive_create_allocation_failures_roll_back_staged_inodes) {
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
    for (const bool history : {false, true}) {
        bool reached_success = false;
        unsigned failures = 0;
        for (unsigned allocation = 0; allocation < 256 && !reached_success;
             ++allocation) {
            fixture test{config(
              history ? std::optional{fake_crash_policy{}} : std::nullopt)};
            const auto before = checked(
              fake_file_test_access::snapshot(*test.files));
            auto creating = test.files->create_directories(test.public_path(
              std::string(96, 'a') + "/" + std::string(96, 'b') + "/c"));
            checked(test.events.advance_to_next());
            auto& injector = seastar::memory::local_failure_injector();
            injector.fail_after(allocation);
            const auto stepped = test.events.step();
            const bool injected = injector.failed();
            injector.cancel();
            bool failed = false;
            try {
                checked(co_await test.drive(std::move(creating)));
            } catch (const std::bad_alloc&) {
                failed = true;
                ++failures;
            }
            BOOST_REQUIRE(stepped.has_value() && *stepped);
            const auto after = checked(
              fake_file_test_access::snapshot(*test.files));
            BOOST_CHECK_EQUAL(after.pending_operations, 0U);
            BOOST_CHECK_EQUAL(after.open_handles, 0U);
            if (failed) {
                BOOST_CHECK(injected);
                BOOST_REQUIRE(before.objects == after.objects);
                BOOST_CHECK(
                  before.namespace_history == after.namespace_history);
                BOOST_CHECK_EQUAL(before.next_object_id, after.next_object_id);
                BOOST_CHECK_EQUAL(
                  before.next_namespace_sequence,
                  after.next_namespace_sequence);
                BOOST_CHECK_EQUAL(
                  before.history_name_bytes, after.history_name_bytes);
                BOOST_CHECK_EQUAL(
                  before.retained_path_bytes, after.retained_path_bytes);
            } else {
                reached_success = !injected;
                BOOST_CHECK_EQUAL(
                  after.objects.size(), before.objects.size() + 3U);
                BOOST_CHECK_EQUAL(after.namespace_groups, history ? 3U : 0U);
            }
        }
        BOOST_CHECK(reached_success);
        BOOST_CHECK_GT(failures, 0U);
    }
#endif
    co_return;
}

SEASTAR_TEST_CASE(typed_namespace_failure_can_have_a_complete_atomic_effect) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_rename,
      checked(
        fault_decision::make_file_failure(
          fault_action::file_failure_after_effect,
          file_failure_detail::permission))));
    fixture test{config(fake_crash_policy{}), std::move(rules)};
    stable_file(test, "a", 'a');
    stable_file(test, "b", 'b');
    const auto failed = co_await test.drive(
      test.files->rename(test.public_path("a"), test.public_path("b")));
    BOOST_REQUIRE(!failed.has_value());
    BOOST_CHECK(
      checked(runtime::file_detail(failed.error()))
      == file_failure_detail::permission);
    BOOST_CHECK(test.names() == std::set<std::string>{"b"});
    BOOST_CHECK_EQUAL(test.read("b"), std::string(4096, 'a'));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK(test.names() == (std::set<std::string>{"a", "b"}));
    BOOST_CHECK_EQUAL(test.read("b"), std::string(4096, 'b'));
}

SEASTAR_TEST_CASE(
  typed_partial_truncate_has_an_intermediate_effect_without_a_barrier) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_truncate,
      checked(
        fault_decision::make_file_failure(
          fault_action::file_failure_after_prefix,
          file_failure_detail::device_io,
          byte_count{2_KiB}))));
    fixture test{config(), std::move(rules)};
    stable_file(test, "file", 'a');
    auto owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    auto failed = co_await test.drive(owner.truncate(1024));
    const auto size = co_await test.drive(owner.size());
    const auto closed = co_await test.drive(owner.close());
    BOOST_REQUIRE(!failed.has_value());
    BOOST_REQUIRE(!closed.has_value());
    BOOST_CHECK(closed.error() == failed.error());
    BOOST_CHECK(
      checked(runtime::file_detail(failed.error()))
      == file_failure_detail::device_io);
    BOOST_CHECK_EQUAL(checked(size), 2048U);
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
}

SEASTAR_TEST_CASE(
  contextual_fault_selector_distinguishes_position_without_changing_inode_authority) {
    const auto point
      = runtime::descriptor_for(builtin_fault_point::file_write)->id;
    const auto key = storage_fault_key(
      {(UINT64_C(1) << 8U) | point.value(), 2, 1, 0, 0});
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(checked(
      fault_rule::make(
        checked(fault_rule_id::make(1)),
        builtin_fault_point::file_write,
        key,
        runtime::fault_occurrence::first(),
        checked(runtime::fault_occurrence::make(2)),
        fault_selector::bounded_range(),
        checked(
          fault_decision::make_file_failure(
            fault_action::file_failure_before_effect,
            file_failure_detail::permission)))));
    fixture test{config(), std::move(rules)};
    stable_file(test, "file", 'a');
    auto first = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    auto rejected = co_await test.drive(
      first.write(runtime::file_position{}, payload('b')));
    const auto first_closed = co_await test.drive(first.close());
    auto second = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    auto written = co_await test.drive(
      second.write(runtime::file_position{4096}, payload('c')));
    checked(co_await test.drive(second.close()));
    BOOST_REQUIRE(!rejected.has_value());
    BOOST_REQUIRE(!first_closed.has_value());
    BOOST_CHECK(first_closed.error() == rejected.error());
    BOOST_REQUIRE(written.has_value());
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
    BOOST_CHECK_EQUAL(test.read("file", 4096), std::string(4096, 'c'));
}

namespace {
seastar::future<std::string> replay_scenario(fixture& test) {
    stable_file(test, "a", 'a');
    stable_file(test, "b", 'b');
    test.write("a", 'x');
    checked(
      co_await test.drive(
        test.files->rename(test.public_path("a"), test.public_path("b"))));
    checked(co_await test.drive(test.files->crash()));
    co_return test.read("b");
}
} // namespace

SEASTAR_TEST_CASE(
  selective_crash_capture_replays_exactly_and_rejects_plan_tampering_before_commit) {
    const auto configuration = config(
      fake_crash_policy{
        .data_percent = 50, .namespace_percent = 100, .granule_bytes = 64});
    fixture capture{configuration};
    const auto expected = co_await replay_scenario(capture);
    const auto encoded = checked(capture.owned_trace.encode());
    auto decoded = checked(event_trace::decode(encoded, capture.limits));
    auto replay = checked(
      event_trace::replay(
        header(scheduler_budget(), capture.limits),
        capture.limits,
        std::move(decoded)));
    fixture repeated{configuration, {}, 65536, replay.get()};
    BOOST_CHECK_EQUAL(co_await replay_scenario(repeated), expected);
    checked(replay->finish_replay());
    BOOST_CHECK(checked(replay->encode()) == encoded);

    decoded = checked(event_trace::decode(encoded, capture.limits));
    auto selected = std::ranges::find(
      decoded.entries, trace_action::crash_selection, &trace_entry::action);
    BOOST_REQUIRE(selected != decoded.entries.end());
    const auto selection_sequence = selected->sequence;
    selected->context[0].value ^= 1U;
    auto invalid = checked(
      event_trace::replay(
        header(scheduler_budget(), capture.limits),
        capture.limits,
        std::move(decoded)));
    fixture target{configuration, {}, 65536, invalid.get()};
    stable_file(target, "a", 'a');
    stable_file(target, "b", 'b');
    target.write("a", 'x');
    checked(
      co_await target.drive(target.files->rename(
        target.public_path("a"), target.public_path("b"))));
    auto crashing = target.files->crash();
    std::exception_ptr pump_failure;
    try {
        // Use the capture driver's ready-before-advance ordering in replay.
        co_await pump_until(target.events, crashing);
    } catch (...) {
        pump_failure = std::current_exception();
    }
    const bool diverged = target.events.trace_failed();
    // Join cleanup before asserting: a failed trace resumes rollback through
    // the native reactor, and stop discards any remaining simulation events.
    auto stopping = target.files->stop();
    if (!diverged) co_await pump_until(target.events, stopping);
    const auto failed = co_await std::move(crashing);
    const auto stopped = co_await std::move(stopping);
    if (pump_failure) {
        try {
            std::rethrow_exception(pump_failure);
        } catch (const std::system_error& error) {
            BOOST_CHECK(
              error.code() == make_error_code(errc::replay_divergence));
        }
    }
    BOOST_REQUIRE(diverged);
    BOOST_CHECK_EQUAL(invalid->next_sequence(), selection_sequence);
    BOOST_REQUIRE(!failed.has_value());
    BOOST_CHECK(failed.error().code() == errc::replay_divergence);
    BOOST_REQUIRE(!stopped.has_value());
    BOOST_CHECK(stopped.error().code() == errc::replay_divergence);
    BOOST_CHECK_EQUAL(target.files->pending_operations(), 0U);
    BOOST_CHECK_EQUAL(target.events.pending_events(), 0U);
    BOOST_CHECK_EQUAL(target.read("b"), std::string(4096, 'x'));
    const auto snapshot = checked(
      fake_file_test_access::snapshot(*target.files));
    BOOST_CHECK_EQUAL(snapshot.crash_epoch, 0U);
}

SEASTAR_TEST_CASE(
  storage_fault_key_has_canonical_bytes_and_full_context_separation) {
    const storage_fault_context context{263, 2, 1, 0, 0};
    const auto key = storage_fault_key(context);
    constexpr std::array<std::uint8_t, 32> expected{
      0x1e, 0x4a, 0x49, 0xa9, 0xeb, 0x03, 0x81, 0xea, 0x3f, 0x49, 0xe4,
      0xf1, 0xe8, 0xc2, 0x1b, 0x98, 0xfd, 0x30, 0xec, 0xd9, 0x4e, 0xd2,
      0x73, 0x25, 0xef, 0xbc, 0x37, 0x73, 0x41, 0x17, 0x22, 0x4f};
    BOOST_REQUIRE_EQUAL(key.bytes().size(), expected.size());
    for (std::size_t index = 0; index < expected.size(); ++index)
        BOOST_CHECK_EQUAL(
          std::to_integer<std::uint8_t>(key.bytes()[index]), expected[index]);
    for (const auto changed : std::array{
           storage_fault_context{264, 2, 1, 0, 0},
           storage_fault_context{263, 3, 1, 0, 0},
           storage_fault_context{263, 2, 2, 0, 0},
           storage_fault_context{263, 2, 1, 1, 0},
           storage_fault_context{263, 2, 1, 0, 1}}) {
        BOOST_CHECK(changed != context);
        BOOST_CHECK(storage_fault_key(changed) != key);
    }
    // A deliberately shared selector can choose a rule for distinct requests;
    // it never replaces either request's owning object or full context.
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_write,
      checked(
        fault_decision::make_file_failure(
          fault_action::file_failure_before_effect,
          file_failure_detail::unknown)),
      key));
    fixture test{config(), std::move(rules)};
    const auto point
      = runtime::descriptor_for(builtin_fault_point::file_write)->id;
    for (const auto object : {2U, 3U}) {
        const runtime::fault_request request{
          point,
          runtime::fault_occurrence::first(),
          runtime::fault_object_key::from_u64(object)};
        auto prepared = checked(test.faults->prepare_contextual(request, key));
        BOOST_CHECK(prepared.preview().file_failure());
        static_cast<void>(checked(prepared.commit()));
        BOOST_CHECK(
          request.object == runtime::fault_object_key::from_u64(object));
    }
    co_return;
}

SEASTAR_TEST_CASE(selective_crash_trace_ignores_hash_capacity_noise) {
    const auto configuration = config(
      fake_crash_policy{
        .data_percent = 50, .namespace_percent = 100, .granule_bytes = 64});
    fixture ordinary{configuration};
    const auto first = co_await replay_scenario(ordinary);
    const auto trace = checked(ordinary.owned_trace.encode());
    fixture perturbed{configuration};
    fake_file_test_access::reserve_object_slots(*perturbed.files, 8192);
    BOOST_CHECK_EQUAL(co_await replay_scenario(perturbed), first);
    BOOST_CHECK(checked(perturbed.owned_trace.encode()) == trace);
}

SEASTAR_TEST_CASE(
  storage_configuration_mismatch_rejects_before_a_backend_is_published) {
    auto configuration = config(fake_crash_policy{.data_percent = 50});
    fixture captured{configuration};
    auto wire = checked(captured.owned_trace.encode());
    auto parsed = checked(event_trace::decode(wire, captured.limits));
    auto replay = checked(
      event_trace::replay(
        header(scheduler_budget(), captured.limits),
        captured.limits,
        std::move(parsed)));
    scheduler events{scheduler_budget(), replay.get()};
    auto faults = checked(fault_schedule::make(events, *replay, seed, {}));
    configuration.crash_policy->data_percent = 100;
    const auto rejected = fake_file_system::make(
      configuration, events, *faults);
    BOOST_REQUIRE(!rejected.has_value());
    BOOST_CHECK(rejected.error().code() == errc::replay_divergence);
    BOOST_CHECK_EQUAL(events.pending_events(), 0U);
    co_return;
}

SEASTAR_TEST_CASE(
  selective_policy_rejects_invalid_geometry_limits_and_missing_driver) {
    const auto valid = config(fake_crash_policy{});
    BOOST_CHECK(fake_file_system::validate_config(valid).has_value());
    BOOST_CHECK(!fake_file_system::make(valid).has_value());
    for (unsigned field = 0; field < 7; ++field) {
        auto invalid = valid;
        switch (field) {
        case 0:
            invalid.crash_policy->data_percent = 101;
            break;
        case 5:
            // Survivors are named or drawn, never both.
            invalid.crash_policy->namespace_percent = 50;
            invalid.crash_policy->namespace_survivors = 1;
            break;
        case 1:
            invalid.crash_policy->namespace_percent = 101;
            break;
        case 2:
            invalid.crash_policy->granule_bytes = 3;
            break;
        case 3:
            invalid.crash_policy->maximum_namespace_groups = 4097;
            break;
        case 4:
            invalid.crash_policy->maximum_scratch_bytes = byte_count{};
            break;
        default:
            invalid.device_scope = 0;
            break;
        }
        BOOST_CHECK(!fake_file_system::validate_config(invalid).has_value());
    }
    co_return;
}

SEASTAR_TEST_CASE(
  selective_cross_directory_rename_retains_synced_endpoint_dependencies) {
    for (const bool sync_destination : {false, true}) {
        fixture test{config(fake_crash_policy{})};
        checked(
          co_await test.drive(
            test.files->create_directories(test.public_path("left"))));
        checked(
          co_await test.drive(
            test.files->create_directories(test.public_path("right"))));
        test.sync_root();
        stable_file(test, "left/a", 'a');
        stable_file(test, "right/b", 'b');
        checked(
          fake_file_test_access::sync_directory(
            *test.files, test.path("left")));
        checked(
          fake_file_test_access::sync_directory(
            *test.files, test.path("right")));
        checked(
          co_await test.drive(test.files->rename(
            test.public_path("left/a"), test.public_path("right/b"))));
        if (sync_destination)
            checked(
              fake_file_test_access::sync_directory(
                *test.files, test.path("right")));
        checked(co_await test.drive(test.files->crash()));
        test.files->power_on();
        const auto source = co_await test.drive(
          test.files->exists(test.public_path("left/a")));
        BOOST_CHECK(checked(source) == !sync_destination);
        BOOST_CHECK_EQUAL(
          test.read("right/b"),
          std::string(4096, sync_destination ? 'a' : 'b'));
    }
}

SEASTAR_TEST_CASE(
  namespace_history_pressure_does_not_publish_a_partial_create) {
    fixture test{config(fake_crash_policy{.maximum_namespace_groups = 1})};
    auto first = checked(
      co_await test.drive(test.files->open(
        test.public_path("a"),
        {.access = runtime::file_access::read_write, .create = true})));
    checked(co_await test.drive(first.close()));
    const auto before = checked(fake_file_test_access::snapshot(*test.files));
    auto rejected = co_await test.drive(test.files->open(
      test.public_path("b"),
      {.access = runtime::file_access::read_write, .create = true}));
    const auto after = checked(fake_file_test_access::snapshot(*test.files));
    BOOST_REQUIRE(!rejected.has_value());
    BOOST_CHECK(rejected.error().code() == errc::resource_exhausted);
    BOOST_CHECK(
      checked(runtime::file_detail(rejected.error()))
      == file_failure_detail::unknown);
    BOOST_CHECK(before.objects == after.objects);
    BOOST_CHECK_EQUAL(before.next_object_id, after.next_object_id);
    BOOST_CHECK_EQUAL(after.open_handles, 0U);
    BOOST_CHECK(test.names() == std::set<std::string>{"a"});
}

SEASTAR_TEST_CASE(fake_close_retains_cause_and_releases_failed_handles) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_close,
      checked(
        fault_decision::make_file_failure(
          fault_action::file_failure_before_effect,
          file_failure_detail::no_space))));
    fixture test{config(), std::move(rules)};
    stable_file(test, "file", 'a');
    auto owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    const auto first = co_await test.drive(owner.close());
    const auto second = co_await owner.close();
    BOOST_REQUIRE(!first.has_value());
    BOOST_REQUIRE(!second.has_value());
    BOOST_CHECK(first.error() == second.error());
    BOOST_CHECK(
      checked(runtime::file_detail(first.error()))
      == file_failure_detail::no_space);
    const auto state = checked(fake_file_test_access::snapshot(*test.files));
    BOOST_CHECK_EQUAL(state.open_handles, 0U);
    BOOST_CHECK_EQUAL(test.files->pending_operations(), 0U);
}

SEASTAR_TEST_CASE(fake_close_lost_notification_joins_backend_stop) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_close, fault_decision::make_drop_completion()));
    fixture test{config(), std::move(rules)};
    stable_file(test, "file", 'a');
    auto owner = checked(
      co_await test.drive(test.files->open(test.public_path("file"), {})));
    auto closing = owner.close();
    auto parked = fake_file_test_access::wait_parked(
      *test.files, fake_submission_kind::close, 1);
    co_await test.drive(std::move(parked));
    const bool waiting = !closing.available();
    const auto duplicate = co_await owner.close();
    auto stopping = test.files->stop();
    checked(co_await test.drive(std::move(stopping)));
    const auto closed = co_await std::move(closing);
    BOOST_CHECK(waiting);
    BOOST_CHECK(!duplicate.has_value());
    BOOST_CHECK(!closed.has_value());
    BOOST_CHECK_EQUAL(
      checked(fake_file_test_access::snapshot(*test.files)).open_handles, 0U);
    BOOST_CHECK_EQUAL(test.files->pending_operations(), 0U);
}

SEASTAR_TEST_CASE(fake_directory_close_failure_is_its_cached_outcome) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::directory_cursor_close,
      checked(
        fault_decision::make_file_failure(
          fault_action::file_failure_before_effect,
          file_failure_detail::device_io))));
    fixture test{config(), std::move(rules)};
    auto cursor = checked(
      co_await test.drive(test.files->open_directory(test.public_path(""))));
    const auto synced = co_await test.drive(cursor.sync());
    const auto closed = co_await test.drive(cursor.close());
    const auto repeated = co_await cursor.close();
    BOOST_CHECK(synced.has_value());
    BOOST_REQUIRE(!closed.has_value());
    BOOST_REQUIRE(!repeated.has_value());
    BOOST_CHECK(closed.error() == repeated.error());
    BOOST_CHECK(
      checked(runtime::file_detail(closed.error()))
      == file_failure_detail::device_io);
    BOOST_CHECK_EQUAL(
      checked(fake_file_test_access::snapshot(*test.files)).open_handles, 0U);
    BOOST_CHECK_EQUAL(test.files->pending_operations(), 0U);
}

// A pathname sync is one operation: a failure after its effect stands for a
// directory whose close failed after its flush, and the flush still holds.
SEASTAR_TEST_CASE(fake_pathname_sync_failure_after_its_effect_keeps_the_flush) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::directory_sync,
      checked(
        fault_decision::make_file_failure(
          fault_action::file_failure_after_effect,
          file_failure_detail::device_io))));
    fixture test{config(), std::move(rules)};
    test.create("file");
    const auto result = co_await test.drive(
      test.files->sync_directory(test.public_path("")));
    checked(co_await test.drive(test.files->crash()));
    BOOST_REQUIRE(!result.has_value());
    BOOST_CHECK(
      checked(runtime::file_detail(result.error()))
      == file_failure_detail::device_io);
    BOOST_CHECK(test.names() == std::set<std::string>{"file"});
    BOOST_CHECK_EQUAL(
      checked(fake_file_test_access::snapshot(*test.files)).open_handles, 0U);
    BOOST_CHECK_EQUAL(test.files->pending_operations(), 0U);
}

// A cursor flushes the directory it opened: renaming that directory away and
// putting a new one in its place before the flush does not move the barrier.
SEASTAR_TEST_CASE(fake_cursor_sync_flushes_the_directory_it_opened) {
    fixture test{config()};
    static_cast<void>(checked(
      fake_file_test_access::create_directory(*test.files, test.path("d"))));
    test.sync_root();
    auto cursor = checked(
      co_await test.drive(test.files->open_directory(test.public_path("d"))));
    test.create("d/file");
    checked(
      fake_file_test_access::rename(
        *test.files, test.path("d"), test.path("e")));
    static_cast<void>(checked(
      fake_file_test_access::create_directory(*test.files, test.path("d"))));
    const auto synced = co_await test.drive(cursor.sync());
    const auto closed = co_await test.drive(cursor.close());
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK(synced.has_value());
    BOOST_CHECK(closed.has_value());
    // The root was not flushed again, so its durable "d" is the directory the
    // cursor opened, and that flush kept "file" in it.
    const auto entries = checked(
      fake_file_test_access::list(*test.files, test.path("d")));
    BOOST_REQUIRE_EQUAL(entries.size(), 1U);
    BOOST_CHECK_EQUAL(entries[0].name, "file");
}

namespace {
// A configuration whose writes take longer than any other operation, so a
// crash or a flush asked for after a write completes before it.
fake_file_system_config
slow_writes(std::optional<fake_crash_policy> policy = std::nullopt) {
    auto result = config(policy);
    result.write_latency_min = runtime::monotonic_duration{1000};
    result.write_latency_mean = runtime::monotonic_duration{1000};
    return result;
}
} // namespace

// A flush covers the writes applied when it was asked for, not one still in
// flight then: the device may take that write after its cache flush.
SEASTAR_TEST_CASE(a_flush_does_not_cover_a_write_in_flight_when_it_was_asked) {
    fixture test{config()};
    stable_file(test, "file", 'a');
    auto owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    const auto writes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::write);
    auto writing = owner.write(runtime::file_position{}, payload('b'));
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::write, writes + 1U));
    const auto flushes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::flush);
    auto flushing = owner.flush();
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::flush, flushes + 1U));
    // Both were asked for before either completed.
    BOOST_REQUIRE_EQUAL(test.files->pending_writes(), 1U);
    BOOST_REQUIRE_EQUAL(test.files->pending_operations(), 2U);
    static_cast<void>(checked(co_await test.drive(std::move(writing))));
    checked(co_await test.drive(std::move(flushing)));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'b'));
    checked(co_await test.drive(owner.close()));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
}

// A flush asked for after a write completed covers it.
SEASTAR_TEST_CASE(a_flush_covers_a_write_completed_before_it_was_asked) {
    fixture test{config()};
    stable_file(test, "file", 'a');
    auto owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    static_cast<void>(checked(
      co_await test.drive(
        owner.write(runtime::file_position{}, payload('b')))));
    checked(co_await test.drive(owner.flush()));
    checked(co_await test.drive(owner.close()));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'b'));
}

// A flush that completes late makes durable only what it covered, and never
// undoes newer bytes or a newer size a later flush already made durable.
SEASTAR_TEST_CASE(a_late_flush_keeps_what_a_newer_flush_made_durable) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_flush,
      fault_decision::make_delay(runtime::monotonic_duration{5000})));
    fixture test{config(), std::move(rules)};
    stable_file(test, "file", 'a');
    auto late = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    auto prompt = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    static_cast<void>(checked(
      co_await test.drive(late.write(runtime::file_position{}, payload('b')))));
    const auto flushes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::flush);
    // The first flush of the file is delayed; it covers 'b' at page 0.
    auto delayed = late.flush();
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::flush, flushes + 1U));
    static_cast<void>(checked(
      co_await test.drive(
        prompt.write(runtime::file_position{}, payload('c')))));
    static_cast<void>(checked(
      co_await test.drive(
        prompt.write(runtime::file_position{4096}, payload('d')))));
    checked(co_await test.drive(prompt.flush()));
    BOOST_REQUIRE(!delayed.available());
    checked(co_await test.drive(std::move(delayed)));
    checked(co_await test.drive(late.close()));
    checked(co_await test.drive(prompt.close()));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'c'));
    BOOST_CHECK_EQUAL(test.read("file", 4096), std::string(4096, 'd'));
}

// A truncation applied while a flush is in flight is not covered by it: the
// flush makes the size and bytes it was asked for durable, and a crash keeps
// them, not the truncation.
SEASTAR_TEST_CASE(a_flush_does_not_cover_a_truncation_applied_after_it) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_flush,
      fault_decision::make_delay(runtime::monotonic_duration{5000})));
    fixture test{config(), std::move(rules)};
    stable_file(test, "file", 'a');
    auto owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    static_cast<void>(checked(
      co_await test.drive(
        owner.write(runtime::file_position{4096}, payload('b')))));
    const auto flushes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::flush);
    auto flushing = owner.flush();
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::flush, flushes + 1U));
    checked(co_await test.drive(owner.truncate(1024)));
    BOOST_REQUIRE(!flushing.available());
    checked(co_await test.drive(std::move(flushing)));
    BOOST_CHECK_EQUAL(test.read("file", 0, 8192), std::string(1024, 'a'));
    checked(co_await test.drive(owner.close()));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(
      test.read("file", 0, 8192),
      std::string(4096, 'a') + std::string(4096, 'b'));
}

// A flush asked for through a handle opened for synchronized writes makes
// nothing durable: what another handle wrote and did not flush stays
// volatile, and no flush reaches the device.
SEASTAR_TEST_CASE(a_flush_through_a_synchronized_handle_syncs_nothing) {
    fixture test{config()};
    stable_file(test, "file", 'a');
    auto plain = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    auto synced = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write, .synchronous = true})));
    static_cast<void>(checked(
      co_await test.drive(
        plain.write(runtime::file_position{}, payload('b')))));
    const auto flushes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::flush);
    checked(co_await test.drive(synced.flush()));
    BOOST_CHECK_EQUAL(
      fake_file_test_access::submitted(
        *test.files, fake_submission_kind::flush),
      flushes);
    checked(co_await test.drive(plain.close()));
    checked(co_await test.drive(synced.close()));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
}

// A directory sync covers the names changed when it was asked for. A rename
// asked for after a delayed sync, which completes first, stays unsynced: the
// sync makes the name the rename replaced durable, and a crash keeps it.
SEASTAR_TEST_CASE(a_directory_sync_does_not_cover_a_rename_asked_after_it) {
    for (const bool cursor : {false, true}) {
        seastar::chunked_vector<fault_rule> rules;
        rules.push_back(rule(
          builtin_fault_point::directory_sync,
          fault_decision::make_delay(runtime::monotonic_duration{5000})));
        fixture test{config(), std::move(rules)};
        std::optional<fake_directory_cursor> opened;
        if (cursor)
            opened.emplace(checked(
              co_await test.drive(
                test.files->open_directory(test.public_path("")))));
        test.create("a");
        test.write("a", 'a');
        test.sync("a");
        auto syncing = cursor
                         ? opened->sync()
                         : test.files->sync_directory(test.public_path(""));
        checked(
          co_await test.drive(
            test.files->rename(test.public_path("a"), test.public_path("b"))));
        BOOST_REQUIRE(!syncing.available());
        checked(co_await test.drive(std::move(syncing)));
        if (opened) checked(co_await test.drive(opened->close()));
        BOOST_CHECK(test.names() == std::set<std::string>{"b"});
        checked(co_await test.drive(test.files->crash()));
        const auto names = test.names();
        BOOST_CHECK_MESSAGE(
          names == std::set<std::string>{"a"},
          (cursor ? "cursor" : "pathname") << " sync covered a later rename");
        if (names.contains("a"))
            BOOST_CHECK_EQUAL(test.read("a"), std::string(4096, 'a'));
    }
}

// A directory sync covers a rename completed before it was asked for.
SEASTAR_TEST_CASE(a_directory_sync_covers_a_rename_completed_before_it) {
    fixture test{config()};
    test.create("a");
    test.write("a", 'a');
    test.sync("a");
    checked(
      co_await test.drive(
        test.files->rename(test.public_path("a"), test.public_path("b"))));
    checked(
      co_await test.drive(test.files->sync_directory(test.public_path(""))));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK(test.names() == std::set<std::string>{"b"});
    BOOST_CHECK_EQUAL(test.read("b"), std::string(4096, 'a'));
}

// A crash while the device takes a write may leave any of its granules; with
// every candidate kept, all of it and the size it reaches. A write through a
// synchronized handle is torn by a crash as any other write is.
SEASTAR_TEST_CASE(selective_crash_may_keep_the_write_it_interrupted) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(
      rule(builtin_fault_point::file_write, fault_decision::make_crash()));
    fixture test{
      config(fake_crash_policy{.data_percent = 100, .eof_percent = 100}),
      std::move(rules)};
    stable_file(test, "file", 'a');
    auto owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write, .synchronous = true})));
    const auto written = co_await test.drive(
      owner.write(runtime::file_position{4096}, payload('b')));
    BOOST_REQUIRE(!written.has_value());
    static_cast<void>(co_await test.drive(owner.close()));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
    BOOST_CHECK_EQUAL(test.read("file", 4096), std::string(4096, 'b'));
}

// A crash may leave a write the device was still taking: with every
// candidate kept, all of it; with half, a granule-by-granule mix of it and
// what the file held, as for a completed write that was never flushed. A
// default crash keeps none of it.
SEASTAR_TEST_CASE(selective_crash_may_keep_part_of_a_write_in_flight) {
    for (const auto percent :
         {std::uint8_t{0}, std::uint8_t{50}, std::uint8_t{100}}) {
        fixture test{slow_writes(
          fake_crash_policy{
            .data_percent = percent,
            .eof_percent = percent == 0 ? std::uint8_t{0} : std::uint8_t{100},
            .granule_bytes = 64})};
        stable_file(test, "file", 'a');
        // A handle serializes its own writes, so each write has its own.
        auto first_owner = checked(
          co_await test.drive(test.files->open(
            test.public_path("file"),
            {.access = runtime::file_access::read_write})));
        auto second_owner = checked(
          co_await test.drive(test.files->open(
            test.public_path("file"),
            {.access = runtime::file_access::read_write})));
        const auto writes = fake_file_test_access::submitted(
          *test.files, fake_submission_kind::write);
        auto overwriting = first_owner.write(
          runtime::file_position{}, payload('b'));
        auto growing = second_owner.write(
          runtime::file_position{4096}, payload('c'));
        co_await test.drive(
          fake_file_test_access::wait_submitted(
            *test.files, fake_submission_kind::write, writes + 2U));
        BOOST_REQUIRE_EQUAL(test.files->pending_writes(), 2U);
        checked(co_await test.drive(test.files->crash()));
        const auto overwritten = co_await test.drive(std::move(overwriting));
        const auto grown = co_await test.drive(std::move(growing));
        BOOST_CHECK(!overwritten.has_value());
        BOOST_CHECK(!grown.has_value());
        static_cast<void>(co_await test.drive(first_owner.close()));
        static_cast<void>(co_await test.drive(second_owner.close()));
        const auto first = test.read("file");
        const auto second = test.read("file", 4096);
        if (percent == 0) {
            BOOST_CHECK_EQUAL(first, std::string(4096, 'a'));
            BOOST_CHECK_EQUAL(second, std::string{});
        } else if (percent == 100) {
            BOOST_CHECK_EQUAL(first, std::string(4096, 'b'));
            BOOST_CHECK_EQUAL(second, std::string(4096, 'c'));
        } else if (first.size() != 4096U || second.size() != 4096U) {
            BOOST_ERROR(
              "half of the writes in flight: sizes " << first.size() << ", "
                                                     << second.size());
        } else {
            for (std::size_t offset = 0; offset < 4096; offset += 64) {
                const auto old = first.substr(offset, 64);
                BOOST_CHECK(
                  old == std::string(64, 'a') || old == std::string(64, 'b'));
                const auto grown = second.substr(offset, 64);
                BOOST_CHECK(
                  grown == std::string(64, '\0')
                  || grown == std::string(64, 'c'));
            }
            BOOST_CHECK(first.find('a') != std::string::npos);
            BOOST_CHECK(first.find('b') != std::string::npos);
            BOOST_CHECK(second.find('c') != std::string::npos);
        }
    }
}

// A crash may leave a file's size anywhere its unsynced writes took it: each
// granule boundary past the synced end survives while its own draw keeps it.
SEASTAR_TEST_CASE(selective_crash_may_keep_an_intermediate_end) {
    std::set<std::uint64_t> sizes;
    for (std::uint64_t scope = 1; scope <= 32; ++scope) {
        fixture test{config(fake_crash_policy{.eof_percent = 50}, scope)};
        stable_file(test, "file", 'a');
        for (std::uint64_t page = 1; page < 16; ++page)
            test.write("file", 'b', page * 4096U);
        checked(co_await test.drive(test.files->crash()));
        test.files->power_on();
        const auto size = checked(
                            co_await test.drive(
                              test.files->stat(test.public_path("file"))))
                            .size.value();
        BOOST_CHECK(size >= 4096U && size <= 65536U);
        BOOST_CHECK_EQUAL(size % 512U, 0U);
        sizes.insert(size);
    }
    BOOST_CHECK(sizes.contains(4096U));
    BOOST_CHECK(sizes.contains(65536U));
    BOOST_CHECK(std::ranges::any_of(sizes, [](std::uint64_t size) {
        return size > 4096U && size < 65536U;
    }));
}

// A device that forgets on a failed flush never makes what that flush
// covered durable: a later flush, through a new handle, succeeds and leaves
// it out, and no crash keeps it. It stays readable until the crash. A write
// applied after the failed flush was asked for is not forgotten. A device
// that keeps them lets the later flush make them durable.
SEASTAR_TEST_CASE(a_failed_flush_that_forgets_is_not_repaired_by_a_later_one) {
    for (const auto mode :
         {fake_failed_flush::retain, fake_failed_flush::forget_file}) {
        for (const bool selective : {false, true}) {
            seastar::chunked_vector<fault_rule> rules;
            rules.push_back(failed_flush());
            auto configuration = config(
              selective ? std::optional{fake_crash_policy{
                            .data_percent = 100, .eof_percent = 100}}
                        : std::nullopt);
            configuration.failed_flush = mode;
            fixture test{configuration, std::move(rules)};
            stable_file(test, "file", 'a');
            auto failing = checked(
              co_await test.drive(test.files->open(
                test.public_path("file"),
                {.access = runtime::file_access::read_write})));
            static_cast<void>(checked(
              co_await test.drive(
                failing.write(runtime::file_position{}, payload('b')))));
            BOOST_REQUIRE(!(co_await test.drive(failing.flush())).has_value());
            BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'b'));
            auto later = checked(
              co_await test.drive(test.files->open(
                test.public_path("file"),
                {.access = runtime::file_access::read_write})));
            static_cast<void>(checked(
              co_await test.drive(
                later.write(runtime::file_position{4096}, payload('c')))));
            checked(co_await test.drive(later.flush()));
            BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'b'));
            static_cast<void>(co_await test.drive(failing.close()));
            checked(co_await test.drive(later.close()));
            checked(co_await test.drive(test.files->crash()));
            BOOST_CHECK_MESSAGE(
              test.read("file")
                == std::string(
                  4096, mode == fake_failed_flush::retain ? 'b' : 'a'),
              "mode " << static_cast<int>(mode) << ", selective " << selective);
            BOOST_CHECK_EQUAL(test.read("file", 4096), std::string(4096, 'c'));
        }
    }
}

// A device that loses its cache on a failed flush loses every file's writes
// not yet durable, not only the failed flush's file's; a write through a
// synchronized handle was durable when it completed, and is kept.
SEASTAR_TEST_CASE(a_failed_flush_that_forgets_the_device_forgets_every_file) {
    for (const auto mode :
         {fake_failed_flush::forget_file, fake_failed_flush::forget_device}) {
        seastar::chunked_vector<fault_rule> rules;
        // Only the first file's flush fails: objects are numbered from 2 as
        // they are made, after the root.
        rules.push_back(failed_flush(runtime::fault_object_key::from_u64(2)));
        auto configuration = config();
        configuration.failed_flush = mode;
        fixture test{configuration, std::move(rules)};
        stable_file(test, "first", 'a');
        stable_file(test, "second", 'x');
        auto first = checked(
          co_await test.drive(test.files->open(
            test.public_path("first"),
            {.access = runtime::file_access::read_write})));
        auto second = checked(
          co_await test.drive(test.files->open(
            test.public_path("second"),
            {.access = runtime::file_access::read_write})));
        auto synced = checked(
          co_await test.drive(test.files->open(
            test.public_path("second"),
            {.access = runtime::file_access::read_write,
             .synchronous = true})));
        static_cast<void>(checked(
          co_await test.drive(
            first.write(runtime::file_position{}, payload('b')))));
        static_cast<void>(checked(
          co_await test.drive(
            second.write(runtime::file_position{}, payload('y')))));
        static_cast<void>(checked(
          co_await test.drive(
            synced.write(runtime::file_position{4096}, payload('z')))));
        BOOST_REQUIRE(!(co_await test.drive(first.flush())).has_value());
        checked(co_await test.drive(second.flush()));
        BOOST_CHECK_EQUAL(test.read("second"), std::string(4096, 'y'));
        static_cast<void>(co_await test.drive(first.close()));
        checked(co_await test.drive(second.close()));
        checked(co_await test.drive(synced.close()));
        checked(co_await test.drive(test.files->crash()));
        BOOST_CHECK_EQUAL(test.read("first"), std::string(4096, 'a'));
        BOOST_CHECK_MESSAGE(
          test.read("second")
            == std::string(
              4096, mode == fake_failed_flush::forget_device ? 'x' : 'y'),
          "mode " << static_cast<int>(mode));
        BOOST_CHECK_EQUAL(test.read("second", 4096), std::string(4096, 'z'));
    }
}

// A failed flush that reverts makes what it covered read back at once as the
// file's durable content, its size included when it covered every change of
// the file. A later partial write over a reverted page starts from those
// durable bytes, where under forget_file it starts from the forgotten ones
// that stay readable; either way a later flush makes durable only what was
// written after the failure, and the crash keeps that.
SEASTAR_TEST_CASE(a_failed_flush_that_reverts_reads_back_durable_content) {
    for (const auto mode :
         {fake_failed_flush::forget_file, fake_failed_flush::revert}) {
        const bool reverts = mode == fake_failed_flush::revert;
        seastar::chunked_vector<fault_rule> rules;
        rules.push_back(failed_flush());
        auto configuration = config();
        configuration.failed_flush = mode;
        configuration.memory_dma_alignment = 512;
        configuration.disk_read_dma_alignment = 512;
        configuration.disk_write_dma_alignment = 512;
        configuration.disk_overwrite_dma_alignment = 512;
        fixture test{configuration, std::move(rules)};
        stable_file(test, "file", 'a');
        auto failing = checked(
          co_await test.drive(test.files->open(
            test.public_path("file"),
            {.access = runtime::file_access::read_write})));
        static_cast<void>(checked(
          co_await test.drive(
            failing.write(runtime::file_position{}, payload('b')))));
        static_cast<void>(checked(
          co_await test.drive(
            failing.write(runtime::file_position{4096}, payload('b')))));
        BOOST_REQUIRE(!(co_await test.drive(failing.flush())).has_value());
        BOOST_CHECK_MESSAGE(
          test.read("file") == std::string(4096, reverts ? 'a' : 'b'),
          "mode " << static_cast<int>(mode));
        auto later = checked(
          co_await test.drive(test.files->open(
            test.public_path("file"),
            {.access = runtime::file_access::read_write})));
        BOOST_CHECK_MESSAGE(
          checked(co_await test.drive(later.size()))
            == (reverts ? 4096U : 8192U),
          "mode " << static_cast<int>(mode));
        const std::string part(512, 'c');
        static_cast<void>(checked(
          co_await test.drive(later.write(
            runtime::file_position{},
            checked(
              bytes::fragmented_buffer::copy_of(
                std::span{part.data(), part.size()}))))));
        const auto written = part + std::string(3584, reverts ? 'a' : 'b');
        BOOST_CHECK_EQUAL(test.read("file"), written);
        checked(co_await test.drive(later.flush()));
        static_cast<void>(co_await test.drive(failing.close()));
        checked(co_await test.drive(later.close()));
        checked(co_await test.drive(test.files->crash()));
        BOOST_CHECK_MESSAGE(
          test.read("file") == written, "mode " << static_cast<int>(mode));
        // The page past the old end was forgotten either way: the reverted
        // file never grew again, and the forgetting one keeps the size its
        // later flush made durable with nothing durable there.
        BOOST_CHECK_MESSAGE(
          test.read("file", 4096)
            == (reverts ? std::string{} : std::string(4096, '\0')),
          "mode " << static_cast<int>(mode));
    }
}

// The failed-flush mode is part of the recorded configuration: a replay
// under another refuses before a backend is published.
SEASTAR_TEST_CASE(failed_flush_mode_is_part_of_the_recorded_configuration) {
    auto configuration = config();
    configuration.failed_flush = fake_failed_flush::forget_device;
    fixture captured{configuration};
    auto wire = checked(captured.owned_trace.encode());
    auto parsed = checked(event_trace::decode(wire, captured.limits));
    auto replay = checked(
      event_trace::replay(
        header(scheduler_budget(), captured.limits),
        captured.limits,
        std::move(parsed)));
    scheduler events{scheduler_budget(), replay.get()};
    auto faults = checked(fault_schedule::make(events, *replay, seed, {}));
    configuration.failed_flush = fake_failed_flush::forget_file;
    const auto rejected = fake_file_system::make(
      configuration, events, *faults);
    BOOST_REQUIRE(!rejected.has_value());
    BOOST_CHECK(rejected.error().code() == errc::replay_divergence);
    auto invalid = config();
    invalid.failed_flush = static_cast<fake_failed_flush>(4);
    BOOST_CHECK(!fake_file_system::validate_config(invalid).has_value());
    co_return;
}

namespace {
// A rule for the `occurrence`th operation at `point`, under its own id.
fault_rule rule_at(
  std::uint64_t id,
  builtin_fault_point point,
  std::uint64_t occurrence,
  fault_decision decision) {
    const auto at = checked(runtime::fault_occurrence::make(occurrence));
    return checked(
      fault_rule::make(
        checked(fault_rule_id::make(id)),
        point,
        std::nullopt,
        at,
        at,
        fault_selector::once(),
        decision));
}
} // namespace

// A flush asked for before a synchronized write grew the file, completing
// after it, keeps the size the write made durable: the write was
// acknowledged, and a crash keeps all of it.
SEASTAR_TEST_CASE(a_late_flush_keeps_the_size_a_synchronized_write_made) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_flush,
      fault_decision::make_delay(runtime::monotonic_duration{5000})));
    fixture test{config(), std::move(rules)};
    stable_file(test, "file", 'a');
    auto plain = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    auto synced = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write, .synchronous = true})));
    static_cast<void>(checked(
      co_await test.drive(
        plain.write(runtime::file_position{}, payload('b')))));
    const auto flushes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::flush);
    // Asked for at 4096 bytes; it completes after the write below.
    auto late = plain.flush();
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::flush, flushes + 1U));
    static_cast<void>(checked(
      co_await test.drive(
        synced.write(runtime::file_position{4096}, payload('c')))));
    BOOST_REQUIRE(!late.available());
    checked(co_await test.drive(std::move(late)));
    checked(co_await test.drive(plain.close()));
    checked(co_await test.drive(synced.close()));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'b'));
    BOOST_CHECK_EQUAL(test.read("file", 4096), std::string(4096, 'c'));
}

// A flush that covers a truncation drops the durable bytes it cut, though a
// write past the cut, applied while the flush was in flight, keeps the file
// changed: once the file grows again, the cut range reads as zeros, never
// as the bytes the truncation removed.
SEASTAR_TEST_CASE(a_late_flush_drops_what_its_covered_truncation_cut) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_flush,
      fault_decision::make_delay(runtime::monotonic_duration{5000})));
    fixture test{config(), std::move(rules)};
    stable_file(test, "file", 'a');
    test.write("file", 'a', 4096);
    test.sync("file");
    auto owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    checked(co_await test.drive(owner.truncate(1024)));
    const auto flushes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::flush);
    auto flushing = owner.flush();
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::flush, flushes + 1U));
    auto other = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    static_cast<void>(checked(
      co_await test.drive(
        other.write(runtime::file_position{4096}, payload('b')))));
    BOOST_REQUIRE(!flushing.available());
    checked(co_await test.drive(std::move(flushing)));
    checked(co_await test.drive(owner.close()));
    checked(co_await test.drive(other.close()));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(test.read("file", 0, 8192), std::string(1024, 'a'));
    checked(
      fake_file_test_access::truncate(*test.files, test.path("file"), 8192));
    BOOST_CHECK_EQUAL(test.read("file", 4096), std::string(4096, '\0'));
}

// A write in flight that carries a delay is not laid by a crash, which
// keeps every other candidate: the rule names writes the device takes at
// its own pace.
SEASTAR_TEST_CASE(selective_crash_does_not_lay_a_delayed_write) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_write,
      fault_decision::make_delay(runtime::monotonic_duration{5000})));
    fixture test{
      config(fake_crash_policy{.data_percent = 100, .eof_percent = 100}),
      std::move(rules)};
    stable_file(test, "file", 'a');
    auto owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    const auto writes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::write);
    auto delayed = owner.write(runtime::file_position{4096}, payload('b'));
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::write, writes + 1U));
    BOOST_REQUIRE_EQUAL(test.files->pending_writes(), 1U);
    checked(co_await test.drive(test.files->crash()));
    const auto dropped = co_await test.drive(std::move(delayed));
    BOOST_CHECK(!dropped.has_value());
    static_cast<void>(co_await test.drive(owner.close()));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
    BOOST_CHECK_EQUAL(test.read("file", 4096), std::string{});
}

// A write in flight past what the device can hold is not laid: the crash
// commits, and the file keeps its synced size.
SEASTAR_TEST_CASE(selective_crash_does_not_lay_a_write_the_device_cannot_hold) {
    fixture test{
      slow_writes(fake_crash_policy{.data_percent = 100, .eof_percent = 100})};
    stable_file(test, "file", 'a');
    auto owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    const auto writes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::write);
    // The device holds 16 MiB.
    auto beyond = owner.write(runtime::file_position{32_MiB}, payload('b'));
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::write, writes + 1U));
    BOOST_REQUIRE_EQUAL(test.files->pending_writes(), 1U);
    const auto crashed = co_await test.drive(test.files->crash());
    BOOST_CHECK_MESSAGE(
      crashed.has_value(),
      "the crash failed: " << (crashed ? "" : crashed.error().render()));
    static_cast<void>(co_await test.drive(std::move(beyond)));
    static_cast<void>(co_await test.drive(owner.close()));
    BOOST_CHECK_EQUAL(
      checked(
        fake_file_test_access::visible_size(*test.files, test.path("file"))),
      4096U);
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
}

// A flush asked for while a partial resize is prepared, between the
// resize's completion and its commit, takes its cover then: the commit
// cannot copy one, and the flush covers the size it was asked for at.
SEASTAR_TEST_CASE(a_flush_asked_during_a_partial_resize_covers_what_was_then) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule(
      builtin_fault_point::file_truncate,
      fault_decision::make_partial_resize()));
    fixture test{config(), std::move(rules)};
    stable_file(test, "file", 'a');
    test.write("file", 'a', 4096);
    test.sync("file");
    auto resizing = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    auto flushing_owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    const auto truncates = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::truncate);
    auto truncating = resizing.truncate(10);
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::truncate, truncates + 1U));
    // The truncation's completion alone: it prepares the partial resize and
    // schedules its commit as an event of its own.
    BOOST_REQUIRE(checked(test.events.advance_to_next()));
    BOOST_REQUIRE_EQUAL(checked(test.events.run_ready_batch(1)), 1U);
    BOOST_REQUIRE(!truncating.available());
    BOOST_REQUIRE_EQUAL(
      checked(
        fake_file_test_access::visible_size(*test.files, test.path("file"))),
      8192U);
    const auto flushes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::flush);
    auto flushing = flushing_owner.flush();
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::flush, flushes + 1U));
    BOOST_REQUIRE(!truncating.available());
    const auto resized_result = co_await test.drive(std::move(truncating));
    BOOST_CHECK(!resized_result.has_value());
    const auto resized = checked(
      fake_file_test_access::visible_size(*test.files, test.path("file")));
    BOOST_CHECK(resized > 10U && resized < 8192U);
    checked(co_await test.drive(std::move(flushing)));
    BOOST_CHECK_EQUAL(
      checked(
        fake_file_test_access::durable_size(*test.files, test.path("file"))),
      8192U);
    static_cast<void>(co_await test.drive(resizing.close()));
    checked(co_await test.drive(flushing_owner.close()));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(
      test.read("file", 0, 8192),
      std::string(4096, 'a') + std::string(4096, 'a'));
}

// A synchronized write makes durable what it wrote when it completed, not
// what a write applied after it, before its caller is answered, put in the
// same pages; with a truncation pending, it makes durable what was applied
// up to its own completion, and nothing applied after it.
SEASTAR_TEST_CASE(a_synchronized_write_makes_durable_only_what_it_wrote) {
    for (const bool truncated : {false, true}) {
        fixture test{config()};
        stable_file(test, "file", 'a');
        test.write("file", 'a', 4096);
        test.sync("file");
        auto synced = checked(
          co_await test.drive(test.files->open(
            test.public_path("file"),
            {.access = runtime::file_access::read_write,
             .synchronous = true})));
        auto plain = checked(
          co_await test.drive(test.files->open(
            test.public_path("file"),
            {.access = runtime::file_access::read_write})));
        if (truncated) checked(co_await test.drive(plain.truncate(4096)));
        const auto writes = fake_file_test_access::submitted(
          *test.files, fake_submission_kind::write);
        // Both are asked for before either completes, the synchronized one
        // first: both complete in one turn of the device, before either
        // caller is answered.
        auto first = synced.write(runtime::file_position{}, payload('b'));
        auto second = plain.write(
          runtime::file_position{truncated ? 4096U : 0U}, payload('c'));
        co_await test.drive(
          fake_file_test_access::wait_submitted(
            *test.files, fake_submission_kind::write, writes + 2U));
        BOOST_REQUIRE_EQUAL(test.files->pending_writes(), 2U);
        static_cast<void>(checked(co_await test.drive(std::move(first))));
        static_cast<void>(checked(co_await test.drive(std::move(second))));
        checked(co_await test.drive(synced.close()));
        checked(co_await test.drive(plain.close()));
        checked(co_await test.drive(test.files->crash()));
        BOOST_CHECK_MESSAGE(
          test.read("file") == std::string(4096, 'b'),
          "truncated " << truncated << ": a synchronized write lost");
        BOOST_CHECK_MESSAGE(
          test.read("file", 4096, 4096)
            == (truncated ? std::string{} : std::string(4096, 'a')),
          "truncated " << truncated
                       << ": a plain write applied after a synchronized one "
                          "was made durable by it");
    }
}

// Under revert, a flush asked for before a failed flush reverted every
// change it covered, completing after it, makes nothing of them durable,
// their size included: the file stays clean at its durable size, and a
// crash and a later flush leave it there.
SEASTAR_TEST_CASE(a_late_flush_keeps_a_reverted_file_at_its_durable_size) {
    seastar::chunked_vector<fault_rule> rules;
    rules.push_back(rule_at(
      1,
      builtin_fault_point::file_flush,
      1,
      fault_decision::make_delay(runtime::monotonic_duration{5000})));
    rules.push_back(rule_at(
      2,
      builtin_fault_point::file_flush,
      2,
      checked(
        fault_decision::make_file_failure(
          fault_action::file_failure_before_effect,
          file_failure_detail::device_io))));
    auto configuration = config();
    configuration.failed_flush = fake_failed_flush::revert;
    fixture test{configuration, std::move(rules)};
    stable_file(test, "file", 'a');
    auto first = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    auto second = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    static_cast<void>(checked(
      co_await test.drive(
        first.write(runtime::file_position{4096}, payload('b')))));
    const auto flushes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::flush);
    auto late = first.flush();
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::flush, flushes + 1U));
    static_cast<void>(checked(
      co_await test.drive(
        second.write(runtime::file_position{8192}, payload('c')))));
    BOOST_REQUIRE(!(co_await test.drive(second.flush())).has_value());
    const auto file = test.path("file");
    BOOST_REQUIRE_EQUAL(
      checked(fake_file_test_access::visible_size(*test.files, file)), 4096U);
    BOOST_REQUIRE(!late.available());
    checked(co_await test.drive(std::move(late)));
    BOOST_CHECK_EQUAL(
      checked(fake_file_test_access::durable_size(*test.files, file)), 4096U);
    BOOST_CHECK_EQUAL(
      checked(fake_file_test_access::visible_size(*test.files, file)), 4096U);
    checked(co_await test.drive(first.close()));
    static_cast<void>(co_await test.drive(second.close()));
    checked(co_await test.drive(test.files->crash()));
    BOOST_CHECK_EQUAL(
      checked(fake_file_test_access::visible_size(*test.files, file)), 4096U);
    BOOST_CHECK_EQUAL(
      checked(fake_file_test_access::durable_size(*test.files, file)), 4096U);
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
}

// A crash lays a write in flight far past a file's end, whatever lies
// between: its walk of the pages up to it fits the work it reserved.
SEASTAR_TEST_CASE(selective_crash_lays_a_write_in_flight_far_past_the_end) {
    auto configuration = slow_writes(
      fake_crash_policy{.data_percent = 100, .eof_percent = 100});
    configuration.logical_capacity = byte_count{128_MiB};
    fixture test{configuration};
    stable_file(test, "file", 'a');
    auto owner = checked(
      co_await test.drive(test.files->open(
        test.public_path("file"),
        {.access = runtime::file_access::read_write})));
    const auto writes = fake_file_test_access::submitted(
      *test.files, fake_submission_kind::write);
    auto far = owner.write(runtime::file_position{64_MiB}, payload('b'));
    co_await test.drive(
      fake_file_test_access::wait_submitted(
        *test.files, fake_submission_kind::write, writes + 1U));
    BOOST_REQUIRE_EQUAL(test.files->pending_writes(), 1U);
    const auto crashed = co_await test.drive(test.files->crash());
    static_cast<void>(co_await test.drive(std::move(far)));
    static_cast<void>(co_await test.drive(owner.close()));
    BOOST_REQUIRE_MESSAGE(
      crashed.has_value(),
      "the crash failed: " << (crashed ? "" : crashed.error().render()));
    BOOST_CHECK_EQUAL(
      checked(
        fake_file_test_access::visible_size(*test.files, test.path("file"))),
      64_MiB + 4096U);
    BOOST_CHECK_EQUAL(test.read("file", 64_MiB), std::string(4096, 'b'));
    BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
}

// A write in flight that carries a torn or corrupting fault is a candidate
// as any other, and lays what its fault lets it: a torn one its prefix, a
// corrupting one its bytes with one bit flipped.
SEASTAR_TEST_CASE(selective_crash_lays_a_faulted_write_with_its_fault) {
    for (const bool torn : {true, false}) {
        seastar::chunked_vector<fault_rule> rules;
        rules.push_back(rule(
          builtin_fault_point::file_write,
          torn ? fault_decision::make_torn_write()
               : fault_decision::make_corrupt()));
        fixture test{
          slow_writes(
            fake_crash_policy{.data_percent = 100, .eof_percent = 100}),
          std::move(rules)};
        stable_file(test, "file", 'a');
        auto owner = checked(
          co_await test.drive(test.files->open(
            test.public_path("file"),
            {.access = runtime::file_access::read_write})));
        const auto writes = fake_file_test_access::submitted(
          *test.files, fake_submission_kind::write);
        auto faulted = owner.write(runtime::file_position{4096}, payload('b'));
        co_await test.drive(
          fake_file_test_access::wait_submitted(
            *test.files, fake_submission_kind::write, writes + 1U));
        BOOST_REQUIRE_EQUAL(test.files->pending_writes(), 1U);
        checked(co_await test.drive(test.files->crash()));
        static_cast<void>(co_await test.drive(std::move(faulted)));
        static_cast<void>(co_await test.drive(owner.close()));
        BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
        const auto laid = test.read("file", 4096);
        if (torn) {
            BOOST_CHECK_MESSAGE(
              !laid.empty() && laid.size() < 4096U
                && laid == std::string(laid.size(), 'b'),
              "a torn write in flight laid " << laid.size() << " bytes");
            continue;
        }
        BOOST_REQUIRE_EQUAL(laid.size(), 4096U);
        const auto flipped = std::ranges::count_if(
          laid, [](char value) { return value != 'b'; });
        BOOST_CHECK_EQUAL(flipped, 1);
        const auto at = laid.find_first_not_of('b');
        if (at != std::string::npos) {
            const auto bits = static_cast<unsigned>(
              static_cast<unsigned char>(laid[at] ^ 'b'));
            BOOST_CHECK_EQUAL(std::popcount(bits), 1);
        }
    }
}

namespace {
// Whether a replay of a run recorded under `recorded` refuses to make the
// device under `replayed` before a backend is published.
bool replay_refused(
  const fake_file_system_config& recorded,
  const fake_file_system_config& replayed) {
    fixture captured{recorded};
    auto wire = checked(captured.owned_trace.encode());
    auto parsed = checked(event_trace::decode(wire, captured.limits));
    auto replay = checked(
      event_trace::replay(
        header(scheduler_budget(), captured.limits),
        captured.limits,
        std::move(parsed)));
    scheduler events{scheduler_budget(), replay.get()};
    auto faults = checked(fault_schedule::make(events, *replay, seed, {}));
    const auto made = fake_file_system::make(replayed, events, *faults);
    return !made.has_value() && made.error().code() == errc::replay_divergence;
}
} // namespace

// Every field of the configuration that changes what the device does is
// part of the recorded configuration: a replay whose space override differs
// only in its inode counts, or whose crash policy differs only in the chance
// it corrupts a write in flight, refuses before a backend is published.
SEASTAR_TEST_CASE(
  space_override_inodes_are_part_of_the_recorded_configuration) {
    auto overridden = config();
    overridden.space_override = checked(
      runtime::file_system_space::make(
        byte_count{16_MiB},
        byte_count{8_MiB},
        byte_count{8_MiB},
        false,
        100,
        50));
    auto fewer = overridden;
    fewer.space_override = checked(
      runtime::file_system_space::make(
        byte_count{16_MiB},
        byte_count{8_MiB},
        byte_count{8_MiB},
        false,
        100,
        49));
    BOOST_CHECK(replay_refused(overridden, fewer));
    const auto sampled = config(fake_crash_policy{.data_percent = 50});
    const auto corrupting = config(
      fake_crash_policy{.data_percent = 50, .corrupt_percent = 50});
    BOOST_CHECK(replay_refused(sampled, corrupting));
    co_return;
}

// A device whose configuration sets no crash policy, a scope of one, no
// zero-written spare, the retaining failed flush and no space override still
// records it: a replay whose device differs only in its size refuses before a
// backend is published.
SEASTAR_TEST_CASE(logical_capacity_is_part_of_the_recorded_configuration) {
    const auto recorded = config();
    auto larger = recorded;
    larger.logical_capacity = byte_count{32_MiB};
    BOOST_CHECK(replay_refused(recorded, larger));
    co_return;
}

// A crash may lay a write in flight with no fault of its own with one bit
// flipped, by the policy's chance: at a chance of 100 the write it lays
// differs from the write in exactly one bit, and at 0 it is the write.
SEASTAR_TEST_CASE(selective_crash_may_corrupt_a_write_in_flight) {
    for (const auto percent : {std::uint8_t{0}, std::uint8_t{100}}) {
        fixture test{slow_writes(
          fake_crash_policy{
            .data_percent = 100,
            .eof_percent = 100,
            .corrupt_percent = percent})};
        stable_file(test, "file", 'a');
        auto owner = checked(
          co_await test.drive(test.files->open(
            test.public_path("file"),
            {.access = runtime::file_access::read_write})));
        const auto writes = fake_file_test_access::submitted(
          *test.files, fake_submission_kind::write);
        auto writing = owner.write(runtime::file_position{4096}, payload('b'));
        co_await test.drive(
          fake_file_test_access::wait_submitted(
            *test.files, fake_submission_kind::write, writes + 1U));
        BOOST_REQUIRE_EQUAL(test.files->pending_writes(), 1U);
        checked(co_await test.drive(test.files->crash()));
        static_cast<void>(co_await test.drive(std::move(writing)));
        static_cast<void>(co_await test.drive(owner.close()));
        BOOST_CHECK_EQUAL(test.read("file"), std::string(4096, 'a'));
        const auto laid = test.read("file", 4096);
        BOOST_REQUIRE_EQUAL(laid.size(), 4096U);
        const auto flipped = std::ranges::count_if(
          laid, [](char value) { return value != 'b'; });
        BOOST_CHECK_MESSAGE(
          flipped == (percent == 0 ? 0 : 1),
          "corrupt " << static_cast<unsigned>(percent) << ": " << flipped
                     << " bytes differ");
        const auto at = laid.find_first_not_of('b');
        if (at != std::string::npos)
            BOOST_CHECK_EQUAL(
              std::popcount(
                static_cast<unsigned>(
                  static_cast<unsigned char>(laid[at] ^ 'b'))),
              1);
    }
}
