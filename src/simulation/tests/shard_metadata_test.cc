#include "src/base/error.h"
#include "src/base/units.h"
#include "src/broker/log_capture_test_support.h"
#include "src/broker/metadata_start.h"
#include "src/broker/shard_metadata.h"
#include "src/broker/start_verdict.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/xxh3.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_pages.h"
#include "src/raft/snapshot_source.h"
#include "src/raft/tests/journal_contract.h"
#include "src/raft/tests/journal_harness.h"
#include "src/raft/tests/journal_machine.h"
#include "src/runtime/fault.h"
#include "src/runtime/file.h"
#include "src/runtime/testing/allocation_failures.h"
#include "src/runtime/time.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/fault_schedule.h"
#include "src/simulation/tests/journal_simulation.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/simulation/tests/shard_metadata_store.h"
#include "src/storage/local_paths.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/thread.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/defer.hh>

#include <boost/test/unit_test.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace {
using namespace kwaque;
using broker::metadata_refusal;
using broker::start_action;
using broker::start_reason;
using broker::start_verdict;
using raft::testing::must;
namespace journal_simulation = raft::testing::journal_simulation;
using raft::testing::journal_simulation::device_changes;
using raft::testing::journal_simulation::simulate;
using raft::testing::journal_simulation::simulated;
using raft::testing::journal_simulation::unit;
using simulation::fake_file_test_access;
using simulation::testing::metadata_store;
namespace fixture = simulation::testing::local_store_fixture;

constexpr start_verdict unfinished{
  start_action::not_configured, start_reason::unfinished_initialization};
constexpr start_verdict other_ring{
  start_action::not_configured, start_reason::ring_size};
constexpr start_verdict content{
  start_action::damage, start_reason::store_content};
constexpr start_verdict missing{start_action::damage, start_reason::missing};
constexpr start_verdict groups{start_action::damage, start_reason::groups};
constexpr start_verdict newer{
  start_action::not_configured, start_reason::unsupported_format};
constexpr start_verdict refused_command{
  start_action::not_configured, start_reason::refused_command};

// The refusal is that verdict, and its text says each of these.
void refused(
  const std::optional<metadata_refusal>& what,
  const start_verdict& verdict,
  const std::vector<std::string>& said) {
    BOOST_REQUIRE(what);
    BOOST_TEST_MESSAGE(what->text);
    BOOST_CHECK(what->verdict == verdict);
    for (const auto& one : said)
        BOOST_CHECK_MESSAGE(
          what->text.find(one) != std::string::npos,
          "\"" << what->text << "\" does not say \"" << one << "\"");
}
// What each group of a shard was made as.
std::vector<metadata::group_state>
states(metadata_store& store, std::uint32_t shard, std::uint32_t shards) {
    std::vector<metadata::group_state> found;
    for (const auto& group : broker::groups_of(
           {.cluster = {},
            .broker = {},
            .shard = shard,
            .shards = shards,
            .ring_size = store.config.ring_size})) {
        const auto* state = store.at(shard).machine().find(group);
        BOOST_REQUIRE(state != nullptr);
        if (state != nullptr) found.push_back(*state);
    }
    return found;
}
// A command that any group takes at any time.
std::string tick(std::uint8_t id = 1, std::uint64_t at = 1) {
    return raft::testing::text_of(must(
      metadata::encode_command(
        {.id = raft::testing::numbered<model::command_id>(id),
         .proposed_at = model::served_time{at},
         .wall_at = metadata_store::clock,
         .body = metadata::tick{}})));
}
// The first command of a vnode that is not 0.
std::string vnode_command(
  const metadata_store& store, std::uint32_t vnode, std::uint64_t at) {
    return raft::testing::text_of(must(
      metadata::encode_command(
        {.id = raft::testing::numbered<model::command_id>(5),
         .proposed_at = model::served_time{at},
         .wall_at = {},
         .body = metadata::vnode_bootstrap{
           vnode,
           {store.with.owner.cluster(),
            store.config.ring_size,
            std::nullopt}}})));
}
constexpr raft::group_id vnode(std::uint32_t number) {
    return {raft::group_kind::vnode, number};
}
constexpr raft::group_id catalog(std::uint32_t shard) {
    return {raft::group_kind::shard_catalog, shard};
}
using driver = metadata_store::metadata_type::driver;
seastar::future<driver::answer> propose(
  metadata_store::metadata_type& one,
  raft::group_id group,
  const std::string& wire,
  raft::journal_lane lane = raft::journal_lane::ordinary) {
    return one.groups()->propose(
      {must(one.log()->group(group)), raft::testing::bytes_of(wire)}, lane);
}
bool applied(const driver::answer& told) {
    return told
           && *told == metadata::command_verdict{metadata::command_answer{}};
}
bool ends_applied(
  metadata_store& store, seastar::future<driver::answer>& answer) {
    const auto told = store.done(std::move(answer));
    return applied(told);
}
// Puts a command in a group's log as no proposer does: its machine is not asked
// of it before the next start reads it.
void write_past(
  metadata_store& store, raft::group_id id, const std::string& wire) {
    auto& log = *store.at(0).log();
    const auto group = must(log.group(id));
    raft::testing::staged_batch batch;
    batch.append(
      group,
      std::nullopt,
      {{log.start_number(), raft::entry_kind::command, wire}});
    auto reported = batch.batch.reported();
    must(store.done(log.write(batch.batch)));
    must(store.done(std::move(reported)));
}
const model::tenant_id& tenant(const metadata::group_state& vnode_zero) {
    const auto& tenant
      = std::get<metadata::vnode_identity>(vnode_zero.identity).default_tenant;
    BOOST_REQUIRE(tenant);
    return *tenant;
}
} // namespace

// A shard holds the vnodes that leave it over, and its catalog, each a log of
// its configuration and of the command that says what it is; and every later
// start finds them the same.
SEASTAR_TEST_CASE(shard_metadata_is_made_once) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 3, 8};
        for (std::uint32_t shard = 0; shard != 3; ++shard)
            refused(
              store.read(shard),
              unfinished,
              {"--initialize-store", store.directory(shard).value()});
        store.make();
        std::vector<std::vector<metadata::group_state>> first;
        for (unsigned start = 0; start != 3; ++start) {
            store.serve();
            for (std::uint32_t shard = 0; shard != 3; ++shard) {
                auto& log = *store.at(shard).log();
                BOOST_CHECK_EQUAL(log.start_number(), start + 2U);
                const auto held = states(store, shard, 3);
                BOOST_REQUIRE_EQUAL(held.size(), shard == 2 ? 3U : 4U);
                BOOST_CHECK_EQUAL(log.groups().size(), held.size());
                for (const auto& group : log.groups())
                    BOOST_CHECK_EQUAL(group->last_index().value(), 2U);
                for (std::size_t i = 0; i + 1 != held.size(); ++i) {
                    const auto& vnode = std::get<metadata::vnode_identity>(
                      held[i].identity);
                    BOOST_CHECK_EQUAL(vnode.ring_size, 8U);
                    BOOST_CHECK_EQUAL(
                      vnode.default_tenant.has_value(), shard == 0 && i == 0);
                }
                BOOST_CHECK(
                  std::get<metadata::catalog_identity>(held.back().identity)
                  == (metadata::catalog_identity{
                    with.owner.cluster(), with.owner.broker(), 3}));
                if (start == 0)
                    first.push_back(held);
                else
                    BOOST_CHECK(first[shard] == held);
            }
            for (std::uint32_t shard = 0; shard != 3; ++shard)
                must(store.close(shard));
            store.end();
        }
        BOOST_CHECK(!tenant(first[0][0]).is_nil());
        BOOST_CHECK_EQUAL(fake_file_test_access::open_handles(with.files), 0U);
    });
}

// The power goes at every event of a making. The shard then has its journal,
// whole, or none, and is made again: nothing in between is ever started on.
SEASTAR_TEST_CASE(shard_metadata_making_is_cut_anywhere) {
    // Whether the cut came before the making ended, and what it left.
    bool went = true;
    unsigned none = 0, whole = 0;
    for (std::uint64_t cut = 0; went; ++cut)
        co_await simulate([&](const simulated& with) {
            metadata_store store{with, 1, 4};
            BOOST_REQUIRE(store.read(0));
            with.drive.supply->events = cut;
            static_cast<void>(store.done(store.at(0).create()));
            went = with.drive.supply->down;
            store.power_back();
            const auto found = store.read(0);
            if (store.at(0).unmade()) {
                BOOST_REQUIRE(went);
                refused(found, unfinished, {});
                ++none;
                store.make();
            } else {
                BOOST_CHECK(!found);
                whole += went ? 1 : 0;
            }
            store.serve();
            BOOST_CHECK_EQUAL(states(store, 0, 1).size(), 5U);
            // Of a making that was cut, nothing is left but the last one's.
            BOOST_CHECK_EQUAL(store.names(0).size(), store.config.files);
            must(store.close(0));
        });
    BOOST_TEST_MESSAGE(
      "cut before it was there: " << none << ", after: " << whole);
    BOOST_CHECK_GT(none, 20U);
    BOOST_CHECK_GT(whole, 0U);
}

// The last thing a making writes is the first block of its first file, and
// nothing else is on its way then.
SEASTAR_TEST_CASE(shard_metadata_header_is_the_last_write) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        BOOST_REQUIRE(store.read(0));
        auto making = store.at(0).create();
        std::uint64_t before = 0;
        while (!making.available()) {
            const auto first = with.submitted(
              simulation::fake_submission_kind::write);
            if (
              store.names(0).size() == store.config.files
              && with.visible(store.path(0, 0)).substr(0, unit)
                   == std::string(unit, '\0'))
                before = first;
            if (!with.drive.step().get()) break;
        }
        BOOST_REQUIRE(making.available());
        BOOST_REQUIRE(!making.get());
        BOOST_CHECK_EQUAL(
          with.submitted(simulation::fake_submission_kind::write), before + 1);
        BOOST_CHECK_NE(
          with.visible(store.path(0, 0)).substr(0, unit),
          std::string(unit, '\0'));
    });
}

// A making that finds no room for what it writes, whatever that is, makes none,
// and says what it lacked.
SEASTAR_TEST_CASE(shard_metadata_making_needs_all_its_room) {
    // Of its first file, the header's the last.
    std::uint64_t writes = 0;
    co_await simulate([&writes](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        writes = with.occurrences(
          runtime::builtin_fault_point::file_write, store.path(0, 0));
    });
    BOOST_REQUIRE_GT(writes, 3U);
    for (std::uint64_t nth = 1; nth <= writes; ++nth) {
        fixture::environment_options options{.long_run = true};
        // That write of whichever file has so many.
        options.faults.push_back(
          fixture::fault_at(
            1,
            runtime::builtin_fault_point::file_write,
            std::nullopt,
            nth,
            runtime::fault_action::file_failure_before_effect,
            runtime::file_failure_detail::no_space));
        co_await simulate(
          [](const simulated& with) {
              metadata_store store{with, 1, 4};
              BOOST_REQUIRE(store.read(0));
              refused(
                store.done(store.at(0).create()),
                {start_action::not_configured, start_reason::space},
                {store.directory(0).value()});
              // It is the making's answer, not an end of the process.
              BOOST_CHECK_EQUAL(store.parts[0].failures, 0U);
              store.end();
              BOOST_CHECK_EQUAL(
                fake_file_test_access::open_handles(with.files), 0U);
              BOOST_REQUIRE(store.read(0));
              BOOST_CHECK(store.at(0).unmade());
          },
          std::move(options));
    }
}

// A making leaves nothing of the one before it, and nothing of another's: a
// name it does not know is not its own to remove.
SEASTAR_TEST_CASE(shard_metadata_making_over_what_is_there) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        BOOST_REQUIRE(store.read(0));
        // Cut before its last write, with a file of a journal that had more.
        auto making = store.at(0).create();
        const std::string zeros(unit, '\0');
        while (store.names(0).size() != store.config.files
               || with.visible(store.path(0, 0)).substr(unit, unit) == zeros)
            BOOST_REQUIRE(with.drive.step().get());
        with.drive.supply->down = true;
        must(with.drive.drive.lifecycle(with.files.crash()).get());
        static_cast<void>(store.done(std::move(making)));
        store.power_back();
        must(store.done(with.files.rename(
          store.path(0, 3),
          store.path(0, 9),
          runtime::file_rename_policy::no_replace)));
        const auto lay = [&](const std::string& name) {
            auto file = must(store.done(with.files.open(
              storage::local_child_path(
                store.directory(0), must(runtime::file_name::make(name)))
                .value(),
              {.access = runtime::file_access::read_write, .create = true})));
            must(store.done(file.close()));
        };
        lay(std::string{raft::journal_temporary_name(1).value()});
        lay(
          std::string{
            raft::snapshot_file_name(
              {{{raft::group_kind::vnode, 0}, raft::testing::voter(3).replica},
               raft::log_index{4},
               0})
              .value()});
        BOOST_CHECK_EQUAL(store.names(0).size(), store.config.files + 2);
        store.make();
        const auto made = store.names(0);
        BOOST_CHECK_EQUAL(made.size(), store.config.files);
        BOOST_CHECK(
          made.back() == std::string_view{raft::journal_file_name(3).value()});
        store.accept(store.read(0));
        store.end();

        lay("journal.old");
        const auto writes = device_changes(with.files);
        refused(store.read(0), newer, {"journal.old"});
        BOOST_CHECK(!store.at(0).unmade());
        store.end();
        BOOST_CHECK_EQUAL(device_changes(with.files), writes);
        BOOST_CHECK_EQUAL(store.names(0).size(), made.size() + 1);
    });
}

// No journal where a start once ran is damage, and is so for whoever would make
// one there; so is a directory that is gone.
SEASTAR_TEST_CASE(shard_metadata_missing_is_no_unfinished_making) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        for (const bool directory : {true, false}) {
            if (!directory)
                must(store.done(with.files.rename(
                  store.directory(0),
                  must(runtime::file_path::make(with.root.value() + "/gone")),
                  runtime::file_rename_policy::no_replace)));
            store.parts[0].started = false;
            refused(store.read(0), unfinished, {});
            BOOST_CHECK(store.at(0).unmade());
            store.parts[0].started = true;
            refused(
              store.read(0),
              missing,
              {"not there", store.directory(0).value()});
            BOOST_CHECK(!store.at(0).unmade());
        }
        // One that is gone is made with the rest.
        store.parts[0].started = false;
        store.make();
        store.accept(store.read(0));
    });
}

// What is left of a header where no start ever ran is an initialization that
// did not end, and is made again; where one ran it is damage. A journal of
// another shard is neither: nobody makes one over it.
SEASTAR_TEST_CASE(shard_metadata_garbled_header) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 2, 4};
        store.make();
        const auto header = with.visible(store.path(0, 0)).substr(0, unit);
        auto garbled = header;
        garbled[100] = static_cast<char>(garbled[100] ^ 1);
        with.lay_readable(store.path(0, 0), 0, garbled);
        store.parts[0].started = true;
        refused(store.read(0), content, {"file=", "position=0"});
        BOOST_CHECK(!store.at(0).unmade());
        store.parts[0].started = false;
        refused(store.read(0), unfinished, {});
        BOOST_CHECK(store.at(0).unmade());
        store.make();
        store.accept(store.read(0));

        with.lay_readable(
          store.path(0, 0), 0, with.visible(store.path(1, 0)).substr(0, unit));
        const auto writes = device_changes(with.files);
        refused(store.read(0), content, {"another shard or another store"});
        BOOST_CHECK(!store.at(0).unmade());
        BOOST_CHECK_EQUAL(device_changes(with.files), writes);
    });
}

// A shard that is given less memory than its groups' logs take says what to
// start with.
SEASTAR_TEST_CASE(shard_metadata_larger_than_its_memory) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        const auto room = store.config.history_bytes;
        store.config.history_bytes = byte_count{256};
        refused(
          store.read(0),
          {start_action::not_configured, start_reason::budget},
          {"the metadata settings and the memory"});
        store.config.history_bytes = room;
        store.accept(store.read(0));
    });
}

// A shard that runs low on memory ends its read, wherever in it that is, and
// says how much of the metadata it had read; nothing is changed.
SEASTAR_TEST_CASE(shard_metadata_read_ends_before_the_memory_does) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 8};
        store.make();
        store.serve();
        auto told = propose(store.at(0), vnode(2), tick());
        BOOST_CHECK(ends_applied(store, told));
        BOOST_CHECK(
          store.done(store.at(0).snapshots()->write(
            must(store.at(0).log()->group(vnode(2)))))
          == raft::snapshot_end::marked);
        must(store.close(0));
        const auto writes = with.submitted(
          simulation::fake_submission_kind::write);
        std::uint64_t left = 0, held = 0;
        const auto restored = seastar::defer(
          []() noexcept { metadata_store::reads_left = UINT64_MAX; });
        for (;; ++left) {
            metadata_store::reads_left = left;
            const auto what = store.read(0);
            if (!what) break;
            refused(
              what,
              {start_action::not_configured, start_reason::budget},
              {"the metadata settings and the memory",
               std::to_string(store.at(0).machine().state().held().value())
                 + " bytes of it were read"});
            const auto now = store.at(0).machine().state().held().value();
            // The snapshot comes first, and is not begun either.
            BOOST_CHECK(left != 0 || now == 0);
            BOOST_CHECK_GE(now, held);
            held = now;
        }
        BOOST_CHECK_GT(left, 1U);
        BOOST_CHECK_GT(held, 0U);
        BOOST_CHECK_EQUAL(
          with.submitted(simulation::fake_submission_kind::write), writes);
    });
}

// A store whose metadata has come to hold more than the shard has for it serves
// all the same as long as its journal has histories to spare, and is whole
// again at the next start with enough; with too little even so the read says
// it, and changes nothing.
SEASTAR_TEST_CASE(shard_metadata_state_over_its_bound_serves) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 32};
        store.make();
        const auto at_rest = metadata::group_machine::at_rest(33);
        const auto overhead = must(
          storage::reservation_cost(*store.parts[0].state, {}));
        const auto serves = [&](std::uint64_t state, std::uint64_t spare) {
            store.end();
            store.state_bytes = byte_count{state};
            store.spare_history = byte_count{spare};
            store.lay_out(1, 32);
            store.accept(store.read(0));
            return store.at(0).memory();
        };
        std::uint64_t left_to_histories = 0;
        const auto goes_on = [&] {
            store.go_on(0);
            left_to_histories = store.at(0).log()->history_limit().value();
            auto ticks = propose(store.at(0), vnode(3), tick());
            BOOST_CHECK(ends_applied(store, ticks));
            const auto held = store.parts[0].budget->snapshot();
            const auto& state = store.at(0).machine().state();
            BOOST_CHECK(state.held() == at_rest);
            BOOST_CHECK(state.promised() == byte_count{});
            must(store.close(0));
            return held;
        };
        const auto enough = 2 * at_rest.value(), plenty = enough;
        const auto usual = serves(enough, plenty);
        BOOST_CHECK(usual.fits() && usual.held == at_rest);
        BOOST_CHECK_EQUAL(
          usual.most.value(), enough + plenty - 2 * overhead.value());
        const auto whole = goes_on();

        // What it lacks, to the byte.
        const auto little = at_rest.value() / 2 + overhead.value();
        const auto lacks = at_rest.value() - at_rest.value() / 2;
        const auto over = serves(little, lacks + overhead.value());
        BOOST_CHECK(over.fits() && over.most == at_rest);
        const auto taken = goes_on();
        // What the state took, the histories do without: nothing is held twice.
        BOOST_CHECK_EQUAL(
          taken.bytes, whole.bytes - plenty + lacks + overhead.value());
        BOOST_CHECK_EQUAL(taken.tasks, whole.tasks + 1);

        // Where there is more, room for what makes some is taken too.
        BOOST_CHECK(serves(little, plenty).fits());
        const auto roomy = goes_on();
        const auto bound = little - overhead.value();
        BOOST_CHECK_EQUAL(
          left_to_histories,
          store.config.history_bytes.value() - lacks - bound / 16
            - overhead.value());
        BOOST_CHECK_EQUAL(roomy.bytes, whole.bytes);
        BOOST_CHECK_EQUAL(roomy.tasks, whole.tasks + 1);

        const auto writes = with.submitted(
          simulation::fake_submission_kind::write);
        const auto refused = serves(little, lacks + overhead.value() - 1);
        BOOST_CHECK(!refused.fits());
        BOOST_CHECK_EQUAL(refused.most.value(), at_rest.value() - 1);
        BOOST_CHECK_EQUAL(
          with.submitted(simulation::fake_submission_kind::write), writes);

        BOOST_CHECK(serves(enough, plenty).fits());
        BOOST_CHECK_EQUAL(goes_on().tasks, whole.tasks);

        // One that is near its bound and not above it takes nothing.
        BOOST_CHECK(serves(at_rest.value() + overhead.value(), plenty).fits());
        BOOST_CHECK(store.at(0).machine().state().near());
        BOOST_CHECK_EQUAL(goes_on().tasks, whole.tasks);
    });
}

// A start that takes from the histories more than they have to spare for
// what they hold goes on: they give it back before a command is accepted.
SEASTAR_TEST_CASE(shard_metadata_histories_give_back_what_a_start_took) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 32};
        store.make();
        const auto at_rest = metadata::group_machine::at_rest(33).value();
        const auto lay_out = [&](std::uint64_t state, std::uint64_t spare) {
            store.end();
            store.config.pending_proposals = 64;
            store.state_bytes = byte_count{state};
            store.spare_history = byte_count{spare};
            store.lay_out(1, 32);
        };
        lay_out(2 * at_rest, 1_MiB);
        store.serve();
        // More than the histories have to have at the least.
        const auto least = raft::journal::least_history(store.config).value();
        while (store.at(0).log()->history_held().value() < least + at_rest) {
            std::vector<seastar::future<driver::answer>> asked;
            for (std::uint32_t i = 0; i != 64; ++i)
                asked.push_back(propose(store.at(0), vnode(i % 32), tick()));
            for (auto& one : asked)
                BOOST_REQUIRE(ends_applied(store, one));
        }
        const auto held = store.at(0).log()->history_held().value();
        must(store.close(0));

        const auto overhead = must(
          storage::reservation_cost(*store.parts[0].state, {}));
        const auto left = held + 256 - (at_rest - at_rest / 4);
        lay_out(overhead.value() + at_rest / 4, held + 256 - least);
        metadata::group_machine other{
          []() noexcept { return runtime::monotonic_time{}; },
          byte_count{1_MiB}};
        // Each group has a term beside its records.
        const auto came_with = store.read_into(0, other).records
                                 * raft::record_place_charge.value()
                               + 33 * raft::term_place_charge.value();
        store.accept(store.read(0));
        BOOST_REQUIRE(store.at(0).memory().fits());
        store.go_on(0);
        auto told = propose(store.at(0), vnode(3), tick());
        BOOST_CHECK(ends_applied(store, told));
        BOOST_CHECK_GT(came_with, left);
        BOOST_CHECK_LE(store.at(0).log()->history_held().value(), left);
        must(store.close(0));
    });
}

// Whoever names no tenant is the one that the store was made with, whichever
// shard is asked and whatever became of the process.
SEASTAR_TEST_CASE(shard_metadata_default_tenant_is_every_shards) {
    for (const auto shards : {1U, 2U, 4U})
        co_await simulate([shards](const simulated& with) {
            metadata_store store{with, shards, 8};
            store.make();
            store.serve();
            const auto recorded = tenant(states(store, 0, shards).front());
            BOOST_CHECK(!recorded.is_nil());
            const auto told = [&] {
                for (std::uint32_t shard = 0; shard != shards; ++shard) {
                    BOOST_CHECK(store.at(shard).default_tenant() == recorded);
                    BOOST_CHECK_EQUAL(
                      store.at(shard).recorded_tenant().has_value(),
                      shard == 0);
                }
            };
            told();
            store.lose_power();
            store.serve();
            told();
        });
}

// The ring is what the store was made with, whatever the configuration came to
// say, and a start that differs changes nothing.
SEASTAR_TEST_CASE(shard_metadata_ring_is_the_stores) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 2, 8};
        store.make();
        for (const auto ring : {4U, 16U, 32U}) {
            store.lay_out(2, ring);
            const auto writes = device_changes(with.files);
            for (std::uint32_t shard = 0; shard != 2; ++shard)
                refused(
                  store.read(shard),
                  other_ring,
                  {"ring of 8 vnodes", "ring_size is " + std::to_string(ring)});
            store.end();
            BOOST_CHECK_EQUAL(device_changes(with.files), writes);
        }
        store.lay_out(2, 8);
        store.serve();
    });
}

// Where the ring is another one, that is what the start says, though what the
// groups were made with cannot be read.
SEASTAR_TEST_CASE(shard_metadata_other_ring_comes_before_damage) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 2, 2};
        store.make();
        store.serve();
        auto& one = store.at(1);
        const auto group = must(one.log()->group({raft::group_kind::vnode, 1}));
        BOOST_REQUIRE(
          store.done(one.snapshots()->write(group))
          == raft::snapshot_end::marked);
        const auto path = storage::local_child_path(
                            store.directory(1),
                            raft::snapshot_file_name(
                              {group->replica(), raft::log_index{2}, 0}))
                            .value();
        store.end();
        with.lay_readable(path, 0, std::string(unit, 'x'));
        refused(store.read(1), content, {"vnode 1 lost its snapshot"});
        store.lay_out(2, 1, 2);
        refused(
          store.read(1),
          other_ring,
          {"holds vnode 1", "metadata.ring_size=1 has not"});
    });
}

// Each shard holds the groups that are its own and no other's.
SEASTAR_TEST_CASE(shard_metadata_groups_are_the_shards) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 2, 8};
        store.make();
        store.lay_out(1, 8);
        refused(store.read(0), groups, {"vnode 1 belongs to it"});
        store.lay_out(4, 8, 5);
        refused(store.read(0), groups, {"vnode 2 is there"});
        store.lay_out(2, 8);
        store.accept(store.read(0));
        // The directories of two shards in each other's place.
        store.end();
        const auto aside = must(
          runtime::file_path::make(with.root.value() + "/aside"));
        must(store.done(with.files.rename(
          store.directory(0), aside, runtime::file_rename_policy::no_replace)));
        must(store.done(with.files.rename(
          store.directory(1),
          store.directory(0),
          runtime::file_rename_policy::no_replace)));
        must(store.done(with.files.rename(
          aside, store.directory(1), runtime::file_rename_policy::no_replace)));
        for (std::uint32_t shard = 0; shard != 2; ++shard)
            refused(store.read(shard), content, {"file=", "of another shard"});
    });
}

// A command that this build refuses was committed as it stands, so its bytes
// are no damage: the start ends, and leaves everything to a build that takes
// it.
SEASTAR_TEST_CASE(shard_metadata_commands_are_known) {
    struct row final {
        const char* said;
        std::string wire;
        start_verdict verdict;
    };
    return simulate([](const simulated& with) {
        auto unknown = tick(5, 9);
        unknown[0] = 99;
        auto newer_version = tick(5, 9);
        newer_version[2] = 2;
        auto garbled = tick(5, 9);
        garbled[6] = 1;
        std::vector<row> rows{
          {"that this build does not know", unknown, newer},
          {"that this build does not know", newer_version, newer},
          {"that is not of its kind's bytes", garbled, refused_command},
          {"that is stamped no later than the one before it",
           tick(5, 1),
           refused_command}};
        {
            const metadata_store any{with, 1, 4};
            rows.push_back(
              {"that is another group's",
               vnode_command(any, 1, 9),
               refused_command});
            rows.push_back(
              {"that makes its group again",
               vnode_command(any, 2, 9),
               refused_command});
        }
        for (const auto& [said, wire, verdict] : rows) {
            metadata_store store{with, 1, 4};
            store.parts[0].started = false;
            if (store.read(0)) store.make();
            store.serve();
            const auto held = must(store.at(0).log()->group(vnode(2)));
            const auto index = held->last_index().value() + 1;
            write_past(store, vnode(2), wire);
            store.end();
            const auto writes = device_changes(with.files);
            refused(
              store.read(0),
              verdict,
              {"vnode 2 holds a command at index " + std::to_string(index) + " "
               + said});
            store.end();
            // Another build finds it whole, and the journal sound.
            raft::testing::table_machine other;
            BOOST_CHECK(
              store.read_into(0, other).verdict
              == raft::journal_verdict::sound);
            BOOST_CHECK(other.tables[vnode(2)].values.contains(
              raft::testing::number_at(wire, 0)));
            BOOST_CHECK_EQUAL(device_changes(with.files), writes);
            // For the next of them.
            for (const auto& name : store.names(0))
                must(store.done(with.files.remove_file(
                  storage::local_child_path(
                    store.directory(0), must(runtime::file_name::make(name)))
                    .value())));
        }
    });
}

// Damage is refused only as a second read finds it: one that a read met and
// the device does not hold is none.
SEASTAR_TEST_CASE(shard_metadata_damage_is_read_twice) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        // In the groups' first records, which nothing else holds.
        const auto path = store.path(0, 0);
        const auto whole = with.visible(path).substr(unit, unit);
        auto other = whole;
        other[200] = static_cast<char>(other[200] ^ 1);
        with.lay_readable(path, unit, other);
        // Its two reads, which are the same.
        auto refusing = store.open(0).read();
        std::uint64_t steps = 0;
        for (; !refusing.available(); ++steps)
            BOOST_REQUIRE(with.drive.step().get());
        refused(
          refusing.get(),
          content,
          {"file=" + std::string{raft::journal_file_name(0).value()},
           "position=4096"});
        store.end();
        // The bytes are what they were by the time of the second read.
        auto reading = store.open(0).read();
        for (std::uint64_t step = 0; !reading.available(); ++step) {
            if (step == steps / 2 + 1) with.lay_readable(path, unit, whole);
            BOOST_REQUIRE(with.drive.step().get());
        }
        store.accept(reading.get());
    });
}

// A stop ends a read at its next step, with nothing open.
SEASTAR_TEST_CASE(shard_metadata_read_ends_with_the_stop) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        for (std::uint64_t steps = 0;; ++steps) {
            auto& one = store.open(0);
            auto reading = one.read();
            for (std::uint64_t i = 0; i != steps && !reading.available(); ++i)
                BOOST_REQUIRE(with.drive.step().get());
            const bool ended = reading.available();
            one.request_abort();
            bool stopped = false;
            try {
                store.accept(store.done(std::move(reading)));
            } catch (const seastar::abort_requested_exception&) {
                stopped = true;
            }
            BOOST_CHECK_EQUAL(stopped, !ended);
            store.end();
            BOOST_REQUIRE_EQUAL(
              fake_file_test_access::open_handles(with.files), 0U);
            if (ended) {
                BOOST_CHECK_GT(steps, 5U);
                return;
            }
        }
    });
}

// A write that fails while a start repairs or serves ends that start with the
// device's failure and nothing open; and what the next one finds is a journal
// it goes on from.
SEASTAR_TEST_CASE(shard_metadata_start_meets_a_failing_device) {
    std::optional<std::uint64_t> object;
    std::uint64_t first = 0, writes = 0;
    co_await simulate([&](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        object = with.object_of(store.path(0, 0)).value();
        first = with.occurrences(
          runtime::builtin_fault_point::file_write, store.path(0, 0));
        store.serve();
        writes = with.occurrences(
                   runtime::builtin_fault_point::file_write, store.path(0, 0))
                 - first;
        BOOST_REQUIRE_GT(writes, 2U);
    });
    for (std::uint64_t nth = 1; nth <= writes; ++nth) {
        fixture::environment_options options{.long_run = true};
        options.faults.push_back(
          fixture::fault_at(
            1,
            runtime::builtin_fault_point::file_write,
            runtime::fault_object_key::from_u64(*object),
            first + nth,
            runtime::fault_action::file_failure_before_effect));
        co_await simulate(
          [](const simulated& with) {
              metadata_store store{with, 1, 4};
              store.make();
              store.accept(store.read(0));
              const auto ended = store.done(store.at(0).serve(store.found()));
              refused(
                ended,
                {start_action::end_device, start_reason::device},
                {"path=" + std::string{store.directory(0).value()}});
              store.end();
              BOOST_CHECK_EQUAL(
                fake_file_test_access::open_handles(with.files), 0U);
              store.power_back();
              store.serve();
              BOOST_CHECK_EQUAL(states(store, 0, 1).size(), 5U);
          },
          std::move(options));
    }
}

// What the metrics say is what the journal wrote for its groups: a group's
// snapshot and the marker that names it, and neither the zeroing of a file nor
// a footer.
SEASTAR_TEST_CASE(shard_metadata_metrics_are_the_journals) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        const broker::testing::log_capture logged;
        store.serve();
        auto& one = store.at(0);
        const auto rested = one.metrics();
        BOOST_CHECK_EQUAL(rested.writes, 0U);
        BOOST_CHECK_EQUAL(rested.files, 1U);
        BOOST_CHECK_EQUAL(one.waiting(), 0U);
        BOOST_CHECK_EQUAL(logged.count(" snapshots=0 "), 1U);
        auto group = must(one.log()->group({raft::group_kind::vnode, 1}));
        BOOST_CHECK(
          store.done(one.snapshots()->write(group))
          == raft::snapshot_end::marked);
        const auto after = one.metrics();
        BOOST_CHECK_EQUAL(after.writes, 1U);
        // The group's vote in the start's term, the marker, and what it gave
        // up.
        BOOST_CHECK_EQUAL(after.records, 3U);
        BOOST_CHECK_EQUAL(after.bytes, unit);
        BOOST_CHECK_EQUAL(after.snapshots, 1U);
        BOOST_CHECK_EQUAL(after.snapshot_bytes, 2 * unit);
        BOOST_CHECK_EQUAL(one.owed().value(), 2 * unit);

        // The snapshot is what the next start has the group from, and damage in
        // it is the group's.
        BOOST_CHECK_EQUAL(logged.count("metadata_snapshot "), 0U);
        BOOST_CHECK_EQUAL(logged.count("write slow"), 0U);
        const auto state = *one.machine().find(group->id());
        const auto name = raft::snapshot_file_name(
          {group->replica(), raft::log_index{2}, 0});
        group = {};
        must(store.close(0));
        store.end();
        store.serve();
        BOOST_CHECK_EQUAL(logged.count(" snapshots=1 "), 1U);
        BOOST_CHECK(
          *store.at(0).machine().find({raft::group_kind::vnode, 1}) == state);
        store.end();
        const auto path
          = storage::local_child_path(store.directory(0), name).value();
        auto page = with.visible(path).substr(0, unit);
        page[130] = static_cast<char>(page[130] ^ 1);
        with.lay_readable(path, 0, page);
        refused(
          store.read(0),
          content,
          {"vnode 1 lost its snapshot",
           "file=" + std::string{name.value()} + " position=0"});
    });
}

// The journal of a shard whose groups are another store's, or have a member
// that this build does not run with, is not gone on from.
SEASTAR_TEST_CASE(shard_metadata_groups_are_this_brokers) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        store.serve();
        auto& log = *store.at(0).log();
        auto group = must(log.group({raft::group_kind::vnode, 3}));
        const auto self = raft::voter_key{
          with.owner.broker(), group->replica().replica};
        raft::testing::staged_batch batch;
        batch.append(
          group,
          std::nullopt,
          {raft::testing::configured(
            2,
            raft::group_configuration::make(
              {.voters = {self}, .learners = {raft::testing::voter(9)}})
              .value())});
        auto reported = batch.batch.reported();
        must(store.done(log.write(batch.batch)));
        must(store.done(std::move(reported)));
        group = {};
        store.end();
        const auto writes = device_changes(with.files);
        refused(store.read(0), newer, {"vnode 3 has members"});
        BOOST_CHECK_EQUAL(device_changes(with.files), writes);
    });
}

// A file that held nothing and is gone is made again, and said so; the groups
// have lost nothing.
SEASTAR_TEST_CASE(shard_metadata_free_file_is_made_again) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        must(store.done(with.files.remove_file(store.path(0, 2))));
        must(store.done(with.files.sync_directory(store.directory(0))));
        const broker::testing::log_capture logged;
        store.serve();
        BOOST_CHECK_EQUAL(
          logged.count(
            "metadata journal files made shard=0 files=1: 3 of the 4"),
          1U);
        BOOST_CHECK_EQUAL(logged.count("metadata journal tail"), 0U);
        BOOST_CHECK_EQUAL(
          store.at(0).log()->files_free(), store.config.files - 1U);
        BOOST_CHECK_EQUAL(store.names(0).size(), store.config.files);
    });
}

// Files that a full device has no room for are counted, all of them, and the
// shard serves without them; but not with fewer than a journal runs with.
SEASTAR_TEST_CASE(shard_metadata_files_that_find_no_room) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{12_MiB};
    return simulate(
      [](const simulated& with) {
          metadata_store store{with, 1, 4};
          store.make();
          journal_simulation::ballast rest{with, 0};
          store.config.files = 7;
          store.lay_out(1, 4);
          {
              const broker::testing::log_capture logged;
              store.serve();
              BOOST_CHECK_EQUAL(
                logged.count(
                  "metadata journal files not made shard=0 files=3 "
                  "error=space"),
                1U);
              store.end();
          }
          store.config.files = 4;
          store.lay_out(1, 4);
          must(store.done(with.files.remove_file(store.path(0, 2))));
          must(store.done(with.files.sync_directory(store.directory(0))));
          rest.drop();
          const journal_simulation::ballast again{with, 0};
          metadata_store::accept(store.read(0));
          const auto refused = store.done(store.at(0).serve(store.found()));
          BOOST_REQUIRE(refused);
          BOOST_TEST_MESSAGE(refused->text);
          BOOST_CHECK(refused->verdict.reason == start_reason::space);
          BOOST_CHECK_EQUAL(store.names(0).size(), 3U);
      },
      std::move(options));
}

// What a start finds behind the head's content, cannot make and cannot remove
// is said, each with what an operator has to know of it.
SEASTAR_TEST_CASE(shard_metadata_start_says_what_it_met) {
    // A fifth file, and a snapshot that no marker names.
    std::optional<std::uint64_t> made, left;
    const auto prepared = [](metadata_store& store) {
        store.make();
        const auto path = storage::local_child_path(
                            store.directory(0),
                            raft::snapshot_file_name(
                              {{{raft::group_kind::vnode, 0},
                                raft::testing::voter(3).replica},
                               raft::log_index{4},
                               0}))
                            .value();
        auto file = must(store.done(store.with.files.open(
          path, {.access = runtime::file_access::read_write, .create = true})));
        must(store.done(file.close()));
        store.config.files = 5;
        store.lay_out(1, 4);
        return path;
    };
    co_await simulate([&](const simulated& with) {
        metadata_store store{with, 1, 4};
        left = with.object_of(prepared(store)).value();
        const broker::testing::log_capture logged;
        store.serve();
        made = with.object_of(store.path(0, 4)).value();
        BOOST_CHECK_EQUAL(
          logged.count(
            "metadata journal files made shard=0 files=1: 4 of the 5"),
          1U);
    });
    fixture::environment_options options{.long_run = true};
    options.faults.push_back(
      fixture::fault_at(
        1,
        runtime::builtin_fault_point::file_write,
        runtime::fault_object_key::from_u64(*made),
        1,
        runtime::fault_action::file_failure_before_effect,
        runtime::file_failure_detail::no_space));
    options.faults.push_back(
      fixture::fault_at(
        2,
        runtime::builtin_fault_point::file_remove,
        runtime::fault_object_key::from_u64(*left),
        1,
        runtime::fault_action::file_failure_before_effect,
        runtime::file_failure_detail::no_space));
    co_await simulate(
      [&](const simulated& with) {
          metadata_store store{with, 1, 4};
          static_cast<void>(prepared(store));
          const auto file = with.visible(store.path(0, 0));
          std::uint64_t end = unit;
          while (file.compare(end, unit, std::string(unit, '\0')) != 0)
              end += unit;
          for (const bool torn : {true, false}) {
              const broker::testing::log_capture logged;
              with.lay_readable(
                store.path(0, 0),
                end,
                torn ? std::string(512, '\0') + std::string(unit - 512, 'x')
                     : std::string(unit, 'x'));
              store.serve();
              const auto at = " shard=0 file=journal-00 position="
                              + std::to_string(end);
              BOOST_CHECK_EQUAL(
                logged.count("metadata journal tail cut short" + at),
                torn ? 1U : 0U);
              BOOST_CHECK_EQUAL(
                logged.count("metadata journal tail damaged" + at),
                torn ? 0U : 1U);
              BOOST_CHECK_EQUAL(
                logged.count("a command of the last second"), torn ? 0U : 1U);
              BOOST_CHECK_EQUAL(
                logged.count(
                  "metadata journal files not made shard=0 files=1 "
                  "error=space"),
                torn ? 1U : 0U);
              BOOST_CHECK_EQUAL(
                logged.count(
                  "metadata snapshot files not removed shard=0 files=1"),
                torn ? 1U : 0U);
              store.end();
          }
      },
      std::move(options));
}

// Where a vnode of the ring is held by two of the shards, or by none, nothing
// can be routed: the start is refused before any shard takes a command.
SEASTAR_TEST_CASE(shard_metadata_holds_each_vnode_once) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 2, 4};
        store.make();
        static_cast<void>(store.read(0));
        static_cast<void>(store.read(1));
        const auto whole = store.found();
        const auto refused = [&](const std::vector<broker::metadata_read>& of) {
            const auto told = store.done(store.at(0).serve(of));
            return told && told->verdict == groups
                   && store.at(0).requests() == nullptr;
        };
        auto twice = whole;
        twice[1].vnodes.push_back(twice[0].vnodes.front());
        BOOST_CHECK(refused(twice));
        auto missing = whole;
        missing[1].vnodes.pop_back();
        BOOST_CHECK(refused(missing));
        BOOST_CHECK(refused({whole.front()}));
        store.end();
        store.serve();
        BOOST_CHECK(store.at(0).requests() != nullptr);
    });
}

namespace {
// Gives vnode 2 commands until its journal has no room for one of the lane, on
// a device that has none for a snapshot. What waits is answered once there is
// some.
std::deque<seastar::future<driver::answer>> to_the_ceiling(
  metadata_store& store,
  raft::journal_lane lane = raft::journal_lane::ordinary) {
    // As many at once as are taken, so that the group's log is too long to be
    // carried.
    std::deque<seastar::future<driver::answer>> answers;
    while (store.ceilings.empty()) {
        while (answers.size() != store.config.pending_proposals)
            answers.push_back(propose(store.at(0), vnode(2), tick(), lane));
        BOOST_REQUIRE(store.with.drive.step().get());
        while (!answers.empty() && answers.front().available()) {
            BOOST_REQUIRE(applied(answers.front().get()));
            answers.pop_front();
        }
    }
    return answers;
}
} // namespace

// Commands wait for room for a minute, and none is there as the shard stops:
// the time that it served is kept all the same.
SEASTAR_TEST_CASE(shard_metadata_keeps_its_time_at_the_ceiling) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{6_MiB};
    return simulate(
      [](const simulated& with) {
          metadata_store store{with, 1, 4};
          store.make();
          store.serve();
          journal_simulation::ballast other{with, unit};
          auto answers = to_the_ceiling(store);
          journal_simulation::pass(with, std::chrono::minutes{1});
          BOOST_REQUIRE_GT(store.at(0).waiting(), 0U);
          const auto served = store.at(0).machine().served();
          must(store.close(0));
          for (auto& answer : answers)
              static_cast<void>(store.done(std::move(answer)));
          store.end();
          other.drop();
          store.serve();
          BOOST_CHECK(store.at(0).machine().served() >= served);
      },
      std::move(options));
}

// Where the device has no room for the snapshot that would give a file back,
// that is said once, and the ceiling's line says which bound was met, who holds
// the oldest file, and what refused whose snapshot. Room ends all of it.
SEASTAR_TEST_CASE(shard_metadata_full_device_is_explained) {
    fixture::environment_options options{.long_run = true};
    options.capacity = byte_count{6_MiB};
    return simulate(
      [](const simulated& with) {
          metadata_store store{with, 1, 4};
          store.make();
          store.serve();
          auto& one = store.at(0);
          journal_simulation::ballast other{with, unit};
          const broker::testing::log_capture logged;
          const auto group = must(
            one.log()->group({raft::group_kind::vnode, 2}));
          auto answers = to_the_ceiling(store);
          const auto held_back = one.waiting();
          BOOST_CHECK_GT(held_back, 0U);
          // It is asked for again each second, and told once.
          const auto refusals = one.snapshots()->statistics().refused;
          raft::testing::journal_simulation::pass(
            with, std::chrono::seconds{3});
          BOOST_CHECK_GT(one.snapshots()->statistics().refused, refusals + 1);
          BOOST_CHECK_EQUAL(
            logged.count(
              "metadata snapshot refused shard=0 group=\"vnode 2\" "
              "cause=\"space\""),
            1U);
          BOOST_CHECK_EQUAL(
            logged.count(
              "metadata journal ceiling shard=0 files=2/4 short_of=\"files\" "
              "oldest_file_held_by=\"vnode 2\" snapshot_refused=\"vnode 2: "
              "space\": "),
            1U);
          BOOST_CHECK_EQUAL(one.waiting(), held_back);
          other.drop();
          for (auto& answer : answers)
              BOOST_CHECK(ends_applied(store, answer));
          BOOST_CHECK_EQUAL(
            logged.count("metadata_snapshot shard=0 group=\"vnode 2\""), 1U);
          BOOST_CHECK(!one.snapshots()->refusal());
          BOOST_REQUIRE_EQUAL(store.ceilings.size(), 2U);
          BOOST_CHECK(!store.ceilings.back());
          BOOST_TEST_MESSAGE(logged.text());
      },
      std::move(options));
}

// What ends the snapshots is told as what ends the journal is.
SEASTAR_TEST_CASE(shard_metadata_failed_snapshot_is_told) {
    const auto snapshot = [](metadata_store& store) {
        store.make();
        store.serve();
        auto& one = store.at(0);
        return store.done(one.snapshots()->write(
          must(one.log()->group({raft::group_kind::vnode, 0}))));
    };
    // The snapshot's file.
    std::optional<std::uint64_t> object;
    co_await simulate([&](const simulated& with) {
        metadata_store store{with, 1, 4};
        BOOST_REQUIRE(snapshot(store) == raft::snapshot_end::marked);
        object = with
                   .object_of(must(
                     runtime::file_path::make(
                       store.directory(0).value() + "/"
                       + store.names(0).back())))
                   .value();
    });
    fixture::environment_options options{.long_run = true};
    options.faults.push_back(
      fixture::fault_at(
        1,
        runtime::builtin_fault_point::file_write,
        runtime::fault_object_key::from_u64(*object),
        1,
        runtime::fault_action::file_failure_before_effect));
    co_await simulate(
      [&](const simulated& with) {
          metadata_store store{with, 1, 4};
          BOOST_CHECK(snapshot(store) == raft::snapshot_end::stopped);
          BOOST_CHECK_EQUAL(store.parts[0].failures, 1U);
      },
      std::move(options));
}

// A stop's early notice ends nothing that serves; and a close that meets a
// snapshot at any of its steps leaves it whole or not there.
SEASTAR_TEST_CASE(shard_metadata_closes_with_a_snapshot_on_its_way) {
    unsigned marked = 0, given_up = 0;
    bool ended = false;
    for (std::uint64_t steps = 0; !ended; ++steps)
        co_await simulate([&](const simulated& with) {
            metadata_store store{with, 1, 4};
            store.make();
            store.serve();
            auto& one = store.at(0);
            one.request_abort();
            BOOST_REQUIRE(applied(store.done(propose(one, vnode(2), tick()))));
            auto writing = one.snapshots()->write(
              must(one.log()->group({raft::group_kind::vnode, 0})));
            for (std::uint64_t i = 0; i != steps && !writing.available(); ++i)
                BOOST_REQUIRE(with.drive.step().get());
            ended = writing.available();
            must(store.close(0));
            const bool there = writing.get() == raft::snapshot_end::marked;
            (there ? marked : given_up) += 1;
            BOOST_CHECK_EQUAL(
              store.names(0).size(), store.config.files + (there ? 1U : 0U));
            BOOST_CHECK_EQUAL(
              fake_file_test_access::open_handles(with.files), 0U);
        });
    BOOST_CHECK_GT(marked, 0U);
    BOOST_CHECK_GT(given_up, 3U);
}

// Commands past the bound on those accepted wait, and the gauge counts them
// until they are taken.
SEASTAR_TEST_CASE(shard_metadata_waiting_commands_are_counted) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        store.serve();
        auto& one = store.at(0);
        const auto most = store.config.pending_proposals;
        const auto group = must(one.log()->group(vnode(2)));
        std::vector<seastar::future<driver::answer>> answers;
        for (std::uint32_t i = 0; i != most + 7; ++i)
            answers.push_back(propose(one, vnode(2), tick()));
        raft::testing::journal_simulation::settle();
        const auto taken = group->accepted_index().value() - 2;
        BOOST_CHECK_LE(taken, most);
        BOOST_CHECK_EQUAL(one.waiting(), answers.size() - taken);
        for (auto& answer : answers) {
            BOOST_CHECK(ends_applied(store, answer));
        }
        BOOST_CHECK_EQUAL(one.waiting(), 0U);
        BOOST_CHECK_LT(one.metrics().writes, most);
    });
}

// However a life of the process ends, the next goes on from the newest stamp
// that is durable: an idle shard keeps its time by a command of its own every
// few minutes, and one as it stops, so none that was served is lost but the
// last of a life that was cut, and lives too short for much else keep theirs.
// What passes between two lives is never counted, whatever the date does then
// or in them.
SEASTAR_TEST_CASE(shard_metadata_time_is_what_was_served) {
    using std::chrono::minutes;
    using std::chrono::seconds;
    struct lives final {
        bool cut;
        unsigned count;
        minutes each;
    };
    const auto of = [](const metadata_store::metadata_type& one) {
        return seconds{one.machine().served().nanoseconds() / 1'000'000'000};
    };
    for (const auto& [cut, count, each] :
         {lives{true, 20, minutes{52}}, lives{false, 4, minutes{332}}})
        co_await simulate([&](const simulated& with) {
            metadata_store store{with, 1, 4};
            store.make();
            const auto ticks = each / broker::tick_after;
            seconds kept{0};
            for (unsigned life = 0; life != count; ++life) {
                journal_simulation::pass(with, std::chrono::hours{8});
                metadata_store::clock = runtime::wall_time{
                  life % 2 == 0 ? -1 : 4'102'444'800'000'000'000};
                store.serve();
                BOOST_CHECK_LE((of(store.at(0)) - kept).count(), 1);
                BOOST_CHECK_GE((of(store.at(0)) - kept).count(), -1);
                const auto own = must(store.at(0).log()->group(catalog(0)));
                const auto first = own->last_index().value();
                journal_simulation::pass(with, each / 2);
                metadata_store::clock = runtime::wall_time{
                  life % 3 == 0 ? 1 : 1'000'000'000'000'000'000};
                journal_simulation::pass(with, each - each / 2);
                BOOST_CHECK_EQUAL(
                  own->last_index().value() - first,
                  static_cast<std::uint64_t>(ticks));
                if (cut) {
                    kept += ticks * broker::tick_after;
                    // One that is accepted as the power goes, whose stamp is
                    // then given again.
                    auto late = propose(store.at(0), catalog(0), tick());
                    store.lose_power();
                    BOOST_CHECK(!ends_applied(store, late));
                } else {
                    kept = of(store.at(0));
                    must(store.close(0));
                    store.end();
                }
            }
            store.serve();
            BOOST_TEST_MESSAGE("kept " << of(store.at(0)).count() << " s");
            const seconds all = count * each;
            BOOST_CHECK_LE(of(store.at(0)).count(), (all + seconds{8}).count());
            BOOST_CHECK_GE(
              of(store.at(0)).count(),
              (all - (cut ? count * (each % broker::tick_after) : minutes{0})
               - seconds{20})
                .count());
        });
    metadata_store::clock = runtime::wall_time{1'767'225'600'000'000'001};
}

// A shard that is given commands needs none of its own, and one that is stopped
// at once writes nothing for the moment that it served.
SEASTAR_TEST_CASE(shard_metadata_ticks_only_where_nothing_else_is_said) {
    return simulate([](const simulated& with) {
        using std::chrono::minutes;
        metadata_store store{with, 1, 4};
        store.make();
        store.serve();
        must(store.close(0));
        store.end();
        store.serve();
        auto& one = store.at(0);
        const auto own = must(one.log()->group(catalog(0)));
        BOOST_CHECK_EQUAL(own->last_index().value(), 2U);
        for (unsigned i = 0; i != 6; ++i) {
            journal_simulation::pass(with, minutes{4});
            BOOST_REQUIRE(applied(store.done(propose(one, vnode(1), tick()))));
        }
        BOOST_CHECK_EQUAL(own->last_index().value(), 2U);
        journal_simulation::pass(with, minutes{4});
        BOOST_CHECK_EQUAL(own->last_index().value(), 2U);
        journal_simulation::pass(with, minutes{2});
        BOOST_CHECK_EQUAL(own->last_index().value(), 3U);
        BOOST_CHECK(
          one.machine().find(own->id())->last_proposed_at
          == one.machine().newest());
    });
}

// A shard whose journal has no room for its own command either, as it stops or
// for the time that was over before, stops all the same.
SEASTAR_TEST_CASE(shard_metadata_stops_with_no_room_for_a_tick) {
    for (const auto waited : {std::chrono::minutes{2}, std::chrono::minutes{7}})
        co_await [waited] {
            fixture::environment_options options{.long_run = true};
            options.capacity = byte_count{6_MiB};
            return simulate(
              [waited](const simulated& with) {
                  metadata_store store{with, 1, 4};
                  store.make();
                  store.serve();
                  journal_simulation::ballast other{with, unit};
                  auto answers = to_the_ceiling(
                    store, raft::journal_lane::freeing);
                  auto& one = store.at(0);
                  const auto waiting = one.waiting();
                  BOOST_REQUIRE_GT(waiting, 0U);
                  journal_simulation::pass(with, waited);
                  // The one that was due waits with the others.
                  BOOST_CHECK_EQUAL(
                    one.waiting(),
                    waiting + (waited > broker::tick_after ? 1U : 0U));
                  const auto newest = one.machine().newest();
                  BOOST_REQUIRE_GT(
                    one.machine().served().nanoseconds() - newest.nanoseconds(),
                    60'000'000'000U);
                  must(store.close(0));
                  // Those that waited, and no other.
                  std::uint64_t refused = 0;
                  for (auto& answer : answers)
                      refused += ends_applied(store, answer) ? 0U : 1U;
                  BOOST_CHECK_EQUAL(refused, waiting);
                  store.end();
                  other.drop();
                  store.serve();
                  BOOST_CHECK(store.at(0).machine().served() >= newest);
              },
              std::move(options));
        }();
}

// Stamps follow the order that commands take in their group's log, not the one
// they were offered in.
SEASTAR_TEST_CASE(shard_metadata_stamp_follows_index) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        store.serve();
        auto& one = store.at(0);
        const auto group = must(one.log()->group(vnode(2)));
        std::vector<seastar::future<driver::answer>> told;
        // As many as are taken at once, two that wait, and one of the other
        // lane that passes them.
        const auto most = store.config.pending_proposals;
        for (std::uint32_t i = 0; i != most + 2; ++i)
            told.push_back(propose(one, vnode(2), tick(2)));
        journal_simulation::settle();
        const auto before = group->accepted_index();
        told.push_back(
          propose(one, vnode(2), tick(3), raft::journal_lane::freeing));
        journal_simulation::settle();
        BOOST_CHECK_EQUAL(group->accepted_index().value(), before.value() + 1);
        BOOST_CHECK_GE(one.waiting(), 2U);
        for (auto& one_told : told)
            BOOST_CHECK(ends_applied(store, one_told));
        // Read back, each is above the one before it.
        store.end();
        store.accept(store.read(0));
        BOOST_CHECK(!store.at(0).machine().refused());
    });
}

namespace {
// Of what a snapshot of the state would hold.
std::uint64_t digest_of(raft::snapshot_source& state) {
    std::string all;
    while (const auto page = state.next())
        all += std::to_string(static_cast<unsigned>(page->objects)) + ' '
               + std::to_string(page->first) + ' '
               + raft::testing::text_of(page->encoded);
    return codec::xxh3_64(all.data(), all.size());
}
using digests
  = std::map<std::pair<raft::group_id, std::uint64_t>, std::uint64_t>;

// The broker's machine, looked at after each command that a read gives it.
class watched_machine final {
public:
    using result_type = metadata::group_machine::result_type;
    using grant_type = metadata::group_machine::grant_type;

    void stamp(const raft::log_command&) noexcept {}
    result_type apply(const raft::log_command& of) noexcept {
        const auto told = machine_.apply(of);
        seen.emplace(
          std::pair{of.group, of.at.index.value()},
          digest_of(*machine_.walk(of.group)));
        return told;
    }
    std::unique_ptr<raft::snapshot_source> walk(raft::group_id group) {
        return machine_.walk(group);
    }
    byte_count state_bytes(raft::group_id group) const noexcept {
        return machine_.state_bytes(group);
    }
    seastar::future<runtime::result<void>>
    restore(raft::group_id group, raft::snapshot_pages& pages) {
        return machine_.restore(group, pages);
    }

    digests seen;

private:
    metadata::group_machine machine_{
      []() noexcept { return runtime::monotonic_time{}; }, byte_count{1_MiB}};
};
} // namespace

// The state of a group after each of its commands is the same whether they
// were applied as they were committed, read back from the log, or read back
// from a snapshot and the log after it.
SEASTAR_TEST_CASE(shard_metadata_replay_equals_live) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        journal_simulation::numbers draw{11};
        const auto groups = broker::groups_of(
          {.cluster = {},
           .broker = {},
           .shard = 0,
           .shards = 1,
           .ring_size = 4});
        digests live;
        const auto look = [&] {
            for (const auto& id : groups) {
                const auto group = must(store.at(0).log()->group(id));
                seastar::abort_source never;
                const auto now = must(store.done(store.at(0).groups()->take(
                  group,
                  raft::log_index{group->applied().value() - 1},
                  never)));
                live.emplace(
                  std::pair{id, group->applied().value()},
                  digest_of(*now.state));
            }
        };
        std::uint64_t snapshots = 0, compared = 0;
        for (unsigned life = 0; life != 12; ++life) {
            watched_machine read;
            BOOST_REQUIRE(
              store.read_into(0, read).verdict == raft::journal_verdict::sound);
            for (const auto& [at, digest] : read.seen)
                if (const auto held = live.find(at); held != live.end()) {
                    ++compared;
                    BOOST_REQUIRE_MESSAGE(
                      held->second == digest,
                      "group " << at.first.number << " at " << at.second);
                }
            store.serve();
            look();
            for (unsigned i = 0; i != 20; ++i) {
                const auto id = groups[draw.below(groups.size())];
                if (draw.below(8) == 0) {
                    const auto ended = store.done(
                      store.at(0).snapshots()->write(
                        must(store.at(0).log()->group(id))));
                    snapshots += ended == raft::snapshot_end::marked ? 1U : 0U;
                } else {
                    journal_simulation::pass(
                      with, std::chrono::milliseconds{1 + draw.below(5000)});
                    BOOST_REQUIRE(
                      applied(store.done(propose(store.at(0), id, tick()))));
                }
                look();
            }
            if (draw.below(2) == 0)
                store.lose_power();
            else
                store.end();
        }
        BOOST_TEST_MESSAGE(
          compared << " of the states read were seen live, " << snapshots
                   << " snapshots");
        BOOST_CHECK_GT(snapshots, 10U);
        BOOST_CHECK_GT(compared, 300U);
    });
}

// Any one allocation may fail while a journal is made, read or served: whoever
// asked is told, nothing stays open, and the next life finds what the one
// before it made durable.
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
SEASTAR_TEST_CASE(shard_metadata_allocation_failures) {
    return seastar::async([] {
        using runtime::testing::allocation_window;
        const auto sample = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr ? 0U
                                                                         : 60U;
        // And as it stops, with a command of its own to make.
        const auto stopped = runtime::testing::sweep_allocation_failures(
          sample, [](allocation_window& window) {
              simulate([&window](const simulated& with) {
                  metadata_store store{with, 1, 4};
                  store.make();
                  store.serve();
                  journal_simulation::pass(with, std::chrono::minutes{2});
                  auto& one = store.at(0);
                  const auto newest = one.machine().newest();
                  runtime::testing::grow_task_queue(
                    seastar::current_scheduling_group())
                    .get();
                  window.open();
                  static_cast<void>(store.done(one.close()));
                  window.close();
                  store.end();
                  BOOST_CHECK_EQUAL(
                    fake_file_test_access::open_handles(with.files), 0U);
                  store.serve();
                  BOOST_CHECK(store.at(0).machine().newest() >= newest);
              }).get();
          });
        runtime::testing::print_sweep("a stop of a journal", stopped);
        BOOST_CHECK_GT(stopped.failed, 0U);
        BOOST_CHECK_EQUAL(stopped.leaks, 0U);
        for (const bool making : {true, false}) {
            const auto swept = runtime::testing::sweep_allocation_failures(
              sample, [making](allocation_window& window) {
                  simulate([&window, making](const simulated& with) {
                      metadata_store store{with, 1, 4};
                      if (!making) store.make();
                      auto& one = store.open(0);
                      if (making) BOOST_REQUIRE(store.done(one.read()));
                      runtime::testing::grow_task_queue(
                        seastar::current_scheduling_group())
                        .get();
                      std::optional<metadata_refusal> refusal;
                      bool threw = false;
                      window.open();
                      try {
                          if (making) {
                              refusal = store.done(one.create());
                          } else {
                              refusal = store.done(one.read());
                              if (!refusal) {
                                  store.note(0);
                                  refusal = store.done(
                                    one.serve(store.found()));
                              }
                          }
                      } catch (const std::bad_alloc&) {
                          threw = true;
                      }
                      window.close();
                      if (refusal)
                          BOOST_CHECK_MESSAGE(
                            refusal->verdict
                              == (start_verdict{
                                start_action::failed, start_reason::start}),
                            refusal->text);
                      BOOST_CHECK_EQUAL(
                        window.failures() != 0 || !(threw || refusal), true);
                      store.end();
                      BOOST_CHECK_EQUAL(
                        fake_file_test_access::open_handles(with.files), 0U);
                      if (making) store.make();
                      store.serve();
                      BOOST_CHECK_EQUAL(states(store, 0, 1).size(), 5U);
                  }).get();
              });
            runtime::testing::print_sweep(
              making ? "a journal's making" : "a start on a journal", swept);
            BOOST_CHECK_GT(swept.points, 0U);
            BOOST_CHECK_GT(swept.failed, 0U);
            BOOST_CHECK_EQUAL(swept.leaks, 0U);
        }
    });
}
#endif

// A command that is refused for want of memory is told, one in ten seconds,
// with what it was, what it did not fit, and how many were not told since.
SEASTAR_TEST_CASE(shard_metadata_want_of_memory_is_told) {
    return simulate([](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        store.serve();
        const broker::testing::log_capture logged;
        const auto refuse = [&](metadata::short_of what) {
            store.at(0).proposes()->told(
              metadata::command_kind::begin_roll,
              metadata::command_answer::exhausted(
                byte_count{700}, byte_count{30}),
              with.deadlines.now(),
              what);
        };
        refuse(metadata::short_of::reservations);
        refuse(metadata::short_of::state);
        refuse(metadata::short_of::state);
        BOOST_CHECK_EQUAL(
          logged.count(
            "metadata command refused for want of memory shard=0 "
            "command=begin_roll short_of=reservations needed=700 "
            "left=30 "),
          1U);
        BOOST_CHECK_EQUAL(logged.count("refused for want of memory"), 1U);
        journal_simulation::pass(with, std::chrono::seconds{11});
        refuse(metadata::short_of::state);
        BOOST_CHECK_EQUAL(logged.count("refused for want of memory"), 2U);
        BOOST_CHECK_EQUAL(logged.count(" short_of=state "), 1U);
        BOOST_CHECK_EQUAL(logged.count("suppressed=2"), 1U);
        BOOST_CHECK_EQUAL(store.at(0).metrics().commands_exhausted, 4U);
        must(store.close(0));
    });
}

// A write that takes longer than a second is told, one in ten seconds, with how
// many were not since.
SEASTAR_TEST_CASE(shard_metadata_slow_writes_are_told) {
    std::optional<std::uint64_t> object;
    std::uint64_t first = 0;
    const auto propose = [](metadata_store& store, std::uint8_t id) {
        BOOST_REQUIRE(
          applied(store.done(::propose(store.at(0), vnode(2), tick(id)))));
    };
    co_await simulate([&](const simulated& with) {
        metadata_store store{with, 1, 4};
        store.make();
        store.serve();
        object = with.object_of(store.path(0, 0)).value();
        first = with.occurrences(
          runtime::builtin_fault_point::file_write, store.path(0, 0));
    });
    fixture::environment_options options{.long_run = true};
    options.faults.push_back(must(
      simulation::fault_rule::make(
        must(simulation::fault_rule_id::make(1)),
        runtime::builtin_fault_point::file_write,
        runtime::fault_object_key::from_u64(*object),
        must(runtime::fault_occurrence::make(first + 1)),
        must(runtime::fault_occurrence::make(first + 1000)),
        simulation::fault_selector::bounded_range(),
        runtime::fault_decision::make_delay(
          runtime::monotonic_duration{1'500'000'000}))));
    co_await simulate(
      [&](const simulated& with) {
          metadata_store store{with, 1, 4};
          store.make();
          store.serve();
          const broker::testing::log_capture logged;
          const auto began = with.deadlines.now().nanoseconds();
          std::uint8_t writes = 0;
          while (with.deadlines.now().nanoseconds() - began < 30'000'000'000)
              propose(store, ++writes);
          BOOST_CHECK_GE(writes, 18U);
          const auto told = logged.count("metadata journal write slow shard=0");
          BOOST_CHECK_EQUAL(told, 3U);
          BOOST_CHECK_EQUAL(logged.count("duration_ms=15"), told);
          BOOST_CHECK_EQUAL(logged.count("suppressed=0"), 1U);
          // Every line says how many were not told since the one before it.
          const auto said = logged.text();
          std::uint64_t counted = told;
          for (auto at = said.find("suppressed="); at != std::string::npos;
               at = said.find("suppressed=", at + 1))
              counted += std::stoull(said.substr(at + 11));
          BOOST_CHECK_LE(counted, writes);
          BOOST_CHECK_GE(counted + 7, writes);
          const auto micros = store.at(0).metrics().write_microseconds;
          BOOST_CHECK_GE(micros, writes * std::uint64_t{1'500'000});
          BOOST_TEST_MESSAGE(logged.text());
      },
      std::move(options));
}
