#pragma once

#include "src/base/error.h"
#include "src/base/result.h"
#include "src/base/units.h"
#include "src/broker/reactor_headroom.h"
#include "src/config/bootstrap_config.h"
#include "src/metadata/group_machine.h"
#include "src/raft/journal.h"
#include "src/raft/journal_charge.h"
#include "src/resource/resource_config.h"
#include "src/resource/workload_class.h"
#include "src/runtime/cross_shard.h"
#include "src/runtime/error.h"
#include "src/runtime/stall_watch.h"
#include "src/storage/local_engine_fitting.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/space_sampler.h"
#include "src/storage/wal_writer.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cstdint>
#include <expected>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::broker {

// The storage objects a shard holds outside its budgets are within the
// headroom's fixed part.
static_assert(
  storage::storage_shard_object_bytes()
  < resource::resource_config::default_reactor_headroom().value());

// The engine's configuration the loaded configuration asks for, before the
// budget plan fits it: the WAL's file size and retained files, the share of
// the broker's unsealed bytes each of `shards` shards tells its segments to
// roll by, the consume streams it serves, the largest batch its topics admit
// and the default codec policy, with every budget charging as the
// allocator serves (bytes::charge). The WAL is written at the store's metadata
// alignment, which the store step requires of its control device.
[[nodiscard]] runtime::result<storage::local_engine_config>
engine_configuration(const config::bootstrap_config& loaded, unsigned shards);
// The metadata journal's, for each of `shards` shards: its files at the store's
// metadata alignment, its bounds, and the most groups a shard holds, an even
// share of the ring's vnodes and the shard's own catalog. Its histories have
// the least they may, until the plan gives them more.
[[nodiscard]] runtime::result<raft::journal_config>
journal_configuration(const config::bootstrap_config& loaded, unsigned shards);
// Why no journal can be kept in files of the size asked for, with the key and
// its least value; nothing when one can.
[[nodiscard]] std::optional<std::string>
journal_file_refusal(const raft::journal_config&);

// The descriptors one of `shards` shards may hold: the soft open-file limit
// less what the process holds outside the shards' budgets, divided evenly.
[[nodiscard]] constexpr std::uint64_t shard_descriptors(
  std::uint64_t soft_limit, std::uint64_t reserved, unsigned shards) noexcept {
    if (shards == 0 || soft_limit <= reserved) return 0;
    return (soft_limit - reserved) / shards;
}
// What the process holds outside the shards' budgets: the descriptors open
// when the plan is made (the reactors', the PID file's, the crash
// recorder's, the standard streams), the admin listener and connections of
// every shard, and what later steps hold until the stop for `devices` storage
// devices (the fatal action's, each device's lock and idle probe). Fails as
// the listing of the open ones does.
[[nodiscard]] result<std::uint64_t>
reserved_descriptors(unsigned shards, std::size_t devices);

// Makes a budget of one workload class; the plan's budgets, and those it
// prices with, are made through it.
using budget_cut = std::function<std::unique_ptr<storage::workload_budget>(
  resource::workload_class, storage::workload_budget_limits)>;

// The stall judge's threshold and period: absolute, since nothing below the
// broker bounds a stuck command.
inline constexpr runtime::stall_judge_config storage_stall_judge{
  .threshold = std::chrono::seconds{20},
  .period = std::chrono::milliseconds{1000}};

// The values the engine's configuration takes from the loaded configuration,
// named as the startup policy record renders them, with the stall rule's.
[[nodiscard]] std::vector<std::pair<std::string, std::string>> mapped_values(
  const config::bootstrap_config& loaded,
  const storage::local_engine_config& configured);

// Why a plan does not hold: the budget short of one unit of progress, or the
// configuration refused as it is.
using plan_refusal = storage::engine_fit_refusal;
using plan_shortfall = storage::engine_shortfall;

// How the foreground class is split between the appends and the readers.
struct foreground_split final {
    byte_count appends, readers;
};
// The split the plan makes of a foreground class of `shared` bytes: the
// appends half the class or, when less, `need`, the least that keeps the
// configured writable segments, seal slots and observers; a quarter held
// back for the protocol's intake and the range engine; the readers the rest.
[[nodiscard]] constexpr foreground_split
planned_split(byte_count shared, std::optional<byte_count> need) noexcept {
    const auto half = shared.value() / 2;
    const auto appends = need ? std::min(half, need->value()) : half;
    const auto later = shared.value() / 4;
    return {byte_count{appends}, byte_count{shared.value() - appends - later}};
}

// The limits of a shard's seven budgets, sent to every shard. The metadata's is
// the storage engine's part of the metadata class, the journal's another, and
// the state's the rest, which the groups' state in memory is held to.
struct shard_budget_limits final {
    storage::workload_budget_limits appends, readers, metadata, journal, state,
      maintenance, lease;
};

// One shard's budget plan.
struct storage_plan final {
    byte_count memory, headroom, admin;
    std::array<byte_count, resource::workload_class_count> classes{};
    std::uint64_t descriptors{0};
    // The foreground class F, which the start's lease shares with what the
    // owners hold of the appends and the readers; what the plan holds back
    // of it for later users; the appends' need when it is below half the
    // class.
    byte_count shared, later_users;
    std::optional<byte_count> appends_need;
    shard_budget_limits limits;
    // What each shard's engine is made with: the configuration asked for, its
    // cache's capacity the plan's. The engine fits it to the shard's budgets
    // as the plan did, to `configuration`: W, C, the working sets.
    storage::local_engine_config asked, configuration;
    // What each shard's metadata journal is made with.
    raft::journal_config journal;
    // The writable segments configured, after the first stage and fitted.
    std::uint32_t writable_ceiling{0}, first_writable{0};
    // What the owners hold of the appends and the readers at the fitted W
    // (U); what reads hold of the readers beside them at once; what a start
    // over C, min(C, 2W) of its entries with tails, holds of its lease; what
    // the engine holds of the metadata at once.
    byte_count owners_appends, owners_readers;
    storage::workload_charge reads, start, metadata_held;
};
using plan_result = std::expected<storage_plan, plan_refusal>;

// The classes of a shard of `memory` bytes: what its reservations, the
// reactor's headroom and the admin's memory, leave to the workload classes.
[[nodiscard]] runtime::result<resource::resource_config>
shard_classes(byte_count memory);

// What a refusal names: the class, the budget, the need and the shortfall.
[[nodiscard]] std::string describe_refusal(const plan_refusal& refusal);

// Seastar gives each shard its memory in whole 2 MiB (per_shard_memory()
// aligns a shard's share down to it): a memory a refused start names is one
// a shard can be given.
inline constexpr std::uint64_t shard_memory_granule = 2_MiB;
// Seastar's allocator divides 2⁴⁴ bytes of address space among a process's
// shards, so no shard holds more: the most a refused start searches when the
// host's physical memory was not observed.
inline constexpr std::uint64_t most_shard_memory = std::uint64_t{1} << 44U;

// The soft open-file limit at which each of `shards` shards has
// `descriptors`, `reserved` held outside them: shard_descriptors()'s inverse.
[[nodiscard]] constexpr std::uint64_t open_file_limit(
  std::uint64_t descriptors, std::uint64_t reserved, unsigned shards) noexcept {
    return descriptors * shards + reserved;
}

// What a refused start's search found of the least shard memory, or the
// least open-file soft limit, at which its plan holds: that least, or nothing
// when none up to `bound` does; `failure` says why the search did not end.
struct least_holding final {
    std::optional<std::uint64_t> least;
    std::uint64_t bound{0};
    std::string failure;
};

// A refused start's error, in the form of a memory check's refusal: the
// shortfall, then the shard's memory and its open-file soft limit. The one
// the shortfall is in (the soft limit for handles, the memory for any other
// unit) is named with what `searched` found of it, "below required" the
// least at which the plan holds.
[[nodiscard]] std::string describe_start_refusal(
  const plan_refusal& refusal,
  byte_count memory,
  std::uint64_t soft_limit,
  const std::optional<least_holding>& searched);

// The refusal of a plan that held, for a store whose metadata turned out to
// hold more in memory than a start goes on with: `most`, where the histories of
// the journal have their least.
[[nodiscard]] plan_refusal
state_refusal(const storage_plan& plan, byte_count held, byte_count most);

// The plan as the startup record renders it: keys and values, one value no
// longer than config::max_rendered_config_value_bytes.
[[nodiscard]] std::string render_storage_plan(const storage_plan& plan);

// A shard's budgets: the start's lease holds what a start reserves and
// releases, and is closed when the engine's start() returns, holding
// nothing; the engine is destroyed before it, and the journal before its own.
struct shard_budgets final {
    std::unique_ptr<storage::workload_budget> appends, readers, metadata,
      journal, state, maintenance, lease;
};
[[nodiscard]] shard_budgets
cut_shard_budgets(const budget_cut& cut, const shard_budget_limits& limits);
// Closes the start's lease to every later reservation and requires that it
// holds nothing: a start returned everything it reserved.
[[nodiscard]] runtime::result<void>
release_start_lease(storage::workload_budget& lease) noexcept;

// The plan's work over an engine's fitting: `Fitting` is the
// local_engine_fitting of the engine the shard makes, whose fittings and
// charges price every budget.
namespace plan_detail {

using resource::workload_class;
using storage::engine_budget;
using storage::engine_need;
using storage::engine_unit;
using storage::workload_budget;

// The most tasks and handles one budget may hold.
inline constexpr std::uint32_t most_units = 65536;
// The descriptor held back for the maintenance, whose handles units() raises to
// one: the plan's handles stay within the shard's descriptors when the appends
// take every other one.
inline constexpr std::uint64_t maintenance_descriptors = 1;
// And one for the state's budget, which uses none.
inline constexpr std::uint64_t state_descriptors = 1;
// No budget of a plan with more descriptors holds more handles: the seven each
// at their most.
inline constexpr std::uint64_t most_plan_descriptors
  = 8 * std::uint64_t{most_units};

[[nodiscard]] runtime::operation_error plan_error(errc code) noexcept;
[[nodiscard]] runtime::operation_error
plan_error(const std::error_code& code) noexcept;

// What the metadata class has to have for metadata that holds so much in
// memory: that, the state's reservation, and a second one, by which a start
// takes what the state's budget lacks from the histories of the journal.
[[nodiscard]] runtime::result<byte_count>
state_need(const storage::workload_budget&, byte_count held);

inline std::uint32_t units(std::uint64_t count) noexcept {
    return static_cast<std::uint32_t>(
      std::clamp<std::uint64_t>(count, 1, most_units));
}

// A budget the plan prices with: holds nothing, charges as the plan's do.
inline std::unique_ptr<workload_budget>
pricing(const budget_cut& cut, workload_class of, byte_count bytes) {
    return cut(of, {most_units, bytes, most_units});
}

// The plan of a shard whose classes are `classes`, with `descriptors`
// descriptors and the configurations `asked` for: the foreground class split
// (planned_split()), the budgets, each cut from its class (the appends,
// readers and the start's lease from the foreground class, the metadata, the
// journal and the state from the metadata's, the maintenance from its own), the
// engine's
// configuration fitted to them, and the lease cut as the foreground class less
// what the owners hold at the fitted W. A plan for a store whose metadata
// holds `state_held` in memory holds if a start on it goes on with that.
template<typename Fitting>
[[nodiscard]] plan_result plan_shard(
  const budget_cut& cut,
  const resource::resource_config& classes,
  storage::local_engine_config asked,
  raft::journal_config journal,
  std::uint64_t descriptors,
  byte_count state_held = {}) {
    const auto shared = classes.budget(workload_class::foreground_protocol);
    const auto metadata_class = classes.budget(workload_class::metadata);
    const auto maintenance_class = classes.budget(workload_class::maintenance);
    const auto refused = [](const auto& why) {
        return std::unexpected(plan_refusal{why});
    };
    const auto foreground = [&cut](byte_count bytes) {
        return pricing(cut, workload_class::foreground_protocol, bytes);
    };
    const auto ceiling = asked.table.maximum_writable;
    asked.cache.capacity = Fitting::least_cache_capacity;
    const byte_count half{shared.value() / 2};
    const auto need = Fitting::appends_need(
      *foreground(half), *foreground(half), asked);
    if (!need) return refused(need.error());
    const auto split = planned_split(shared, *need);
    // A budget holds at least one reservation's state.
    const auto whole = foreground(shared);
    const auto state = storage::reservation_cost(*whole, byte_count{});
    if (!state) return refused(state.error());
    for (const auto& [budget, bytes, short_of] :
         {std::tuple{
            engine_budget::appends,
            split.appends,
            engine_need::writable_segment},
          std::tuple{engine_budget::readers, split.readers, engine_need::read}})
        if (bytes <= *state)
            return refused(
              plan_shortfall{
                budget,
                short_of,
                engine_unit::bytes,
                state->value() + 1,
                bytes.value()});

    // The first stage at the split's bytes, its reads fitted beside a page
    // cache of half the readers' budget, and the appends' tasks and handles for
    // the most writable segments their bytes hold.
    asked.cache.capacity = byte_count{split.readers.value() / 2};
    const auto priced_appends = foreground(split.appends);
    const auto priced_readers = foreground(split.readers);
    const auto running = Fitting::fit_running(
      *priced_appends, *priced_readers, asked);
    if (!running) return refused(running.error());
    const auto appending = Fitting::units_of(*priced_appends, asked);
    if (!appending) return refused(appending.error());
    const auto first_writable = running->table.maximum_writable;

    // The page cache is the readers' residual once what the table's companions,
    // the cache's own objects and the table's reads hold is taken off: it
    // reserves its capacity for as long as the shard runs.
    const auto first_owners = Fitting::fitted_charge(
      *priced_appends, *priced_readers, *running);
    if (!first_owners) return refused(first_owners.error());
    const auto first_reads = Fitting::reads_charge(*priced_readers, *running);
    if (!first_reads) return refused(first_reads.error());
    asked.cache.capacity = byte_count{
      asked.cache.capacity.value() + split.readers.value()
      - first_owners->readers.value() - first_reads->bytes.value()};

    // What metadata's owners hold, with what opening the store holds of it
    // before any engine is made; and a start over the configured catalog at the
    // configured sets: the most any fitting of this plan needs of either.
    const auto priced_metadata = pricing(
      cut, workload_class::metadata, metadata_class);
    const auto owned_metadata = Fitting::metadata_charge(
      *priced_metadata, *running);
    if (!owned_metadata) return refused(owned_metadata.error());
    const auto opening = storage::local_bootstrap_charge(
      *priced_metadata, running->metadata);
    if (!opening) return refused(opening.error());
    const auto metadata_need = storage::either({*owned_metadata, *opening});
    if (metadata_need.bytes > metadata_class)
        return refused(
          plan_shortfall{
            engine_budget::metadata,
            engine_need::start,
            engine_unit::bytes,
            metadata_need.bytes.value(),
            metadata_class.value()});
    // The journal takes its need of what those leave, its groups' histories at
    // their least, and its groups what they hold in memory with nothing in
    // them and as much again to begin with. Of all that the
    // histories have a quarter, or as much as they can use or as the groups'
    // need leaves if that is less, and the state of the groups the others.
    const auto least_history = raft::journal::least_history(journal);
    journal.history_bytes = least_history;
    auto journal_need = raft::journal_charge(*priced_metadata, journal);
    if (!journal_need) return refused(journal_need.error());
    const auto at_rest = metadata::group_machine::at_rest(journal.groups);
    const auto need_at_rest = state_need(
      *priced_metadata, byte_count{2 * at_rest.value()});
    if (!need_at_rest) return refused(need_at_rest.error());
    const auto need_held = state_need(
      *priced_metadata, std::max(at_rest, state_held));
    if (!need_held) return refused(need_held.error());
    const auto claimed = metadata_need.bytes.value()
                         + journal_need->bytes.value();
    for (const auto& [least, short_of] :
         {std::pair{*need_at_rest, engine_need::journal},
          std::pair{*need_held, engine_need::state}})
        if (claimed + least.value() > metadata_class.value())
            return refused(
              plan_shortfall{
                engine_budget::metadata,
                short_of,
                engine_unit::bytes,
                claimed + least.value(),
                metadata_class.value()});
    const auto unclaimed = metadata_class.value() - claimed
                           + least_history.value();
    journal.history_bytes = std::max(
      least_history,
      std::min(
        byte_count{std::min(unclaimed / 4, unclaimed - need_at_rest->value())},
        raft::journal::most_history(journal)));
    journal_need = raft::journal_charge(*priced_metadata, journal);
    if (!journal_need) return refused(journal_need.error());
    const byte_count state_bytes{
      metadata_class.value() - metadata_need.bytes.value()
      - journal_need->bytes.value()};
    const auto catalog = running->table.maximum_restart_catalog;
    const auto lease_need = Fitting::lease_charge(
      *whole, *running, catalog, std::min(catalog, 2 * first_writable));
    if (!lease_need) return refused(lease_need.error());

    // Descriptors are the process's: the shard's are split among its
    // budgets, metadata's, the journal's, the state's, the start's and the
    // fewest the readers read with first, then the appends', and the rest
    // between the readers and the maintenance.
    const auto least_reads = Fitting::reads_charge(
      *priced_readers, Fitting::least_reads(*running));
    if (!least_reads) return refused(least_reads.error());
    const auto held_back = least_reads->handles + maintenance_descriptors;
    const auto reserved = metadata_need.handles + journal_need->handles
                          + state_descriptors + lease_need->handles + held_back;
    const auto for_appends = descriptors > reserved ? descriptors - reserved
                                                    : 0;
    if (for_appends < appending->one_segment)
        return refused(
          plan_shortfall{
            engine_budget::appends,
            engine_need::writable_segment,
            engine_unit::handles,
            appending->one_segment + reserved,
            descriptors});
    const auto appends_handles = std::min(for_appends, appending->handles);
    const auto rest = descriptors - reserved - appends_handles + held_back;
    const auto readers_handles = std::max(least_reads->handles, rest / 2);
    shard_budget_limits limits{
      .appends
      = {units(appending->tasks), split.appends, units(appends_handles)},
      .readers = {most_units, split.readers, units(readers_handles)},
      .metadata
      = {units(metadata_need.tasks), metadata_need.bytes, units(metadata_need.handles)},
      .journal
      = {units(journal_need->tasks), journal_need->bytes, units(journal_need->handles)},
      .state = {1, state_bytes, units(state_descriptors)},
      .maintenance
      = {most_units, maintenance_class, units(rest - readers_handles)},
      .lease = {units(lease_need->tasks), shared, units(lease_need->handles)}};
    const auto budgets = cut_shard_budgets(cut, limits);

    // The start fitted beside the owners, then the lease cut as the class
    // less what they hold at the fitted W, its tasks and handles what the
    // start it was fitted for holds. A shard's engine fits the same again: no
    // larger W or catalog fits the lease's fewer tasks and handles, and the
    // start chosen fits them exactly.
    auto fitted = Fitting::fit_start(
      *budgets.appends,
      *budgets.readers,
      *budgets.metadata,
      *budgets.maintenance,
      {shared, limits.lease.tasks, limits.lease.handles},
      asked);
    if (!fitted) return refused(fitted.error());
    const auto reads = Fitting::reads_charge(*budgets.readers, *fitted);
    if (!reads) return refused(reads.error());
    const auto lease = Fitting::lease_for(
      *budgets.appends, *budgets.readers, *budgets.lease, *fitted, shared);
    if (!lease) return refused(lease.error());
    limits.lease = {
      units(lease->start.tasks), lease->bytes, units(lease->start.handles)};
    const auto metadata_held = Fitting::metadata_charge(
      *budgets.metadata, *fitted);
    if (!metadata_held) return refused(metadata_held.error());

    return storage_plan{
      .memory = classes.total_memory(),
      .headroom = classes.reactor_headroom(),
      .admin = classes.admin_memory_reservation(),
      .classes = classes.budgets(),
      .descriptors = descriptors,
      .shared = shared,
      .later_users
      = byte_count{shared.value() - split.appends.value() - split.readers.value()},
      .appends_need = *need,
      .limits = limits,
      .asked = std::move(asked),
      .configuration = std::move(*fitted),
      .journal = journal,
      .writable_ceiling = ceiling,
      .first_writable = first_writable,
      .owners_appends = lease->owners.appends,
      .owners_readers = lease->owners.readers,
      .reads = *reads,
      .start = lease->start,
      .metadata_held = *metadata_held};
}

// Whether a plan holds: one refused for want of a budget's units does not;
// any other refusal is an error.
[[nodiscard]] runtime::result<bool> plan_holds(const plan_result& plan);

// The least of [low, high] at which `holds`, which it does at `high` and
// never below where it first does, yielding between the counts it tries.
template<typename Holds>
[[nodiscard]] seastar::future<runtime::result<std::uint64_t>>
least_at_which(std::uint64_t low, std::uint64_t high, Holds holds) {
    while (low < high) {
        co_await seastar::coroutine::maybe_yield();
        const auto middle = low + (high - low) / 2;
        const runtime::result<bool> held = holds(middle);
        if (!held) co_return runtime::failure(held.error());
        if (*held)
            high = middle;
        else
            low = middle + 1;
    }
    co_return high;
}

// The least shard memory from `from` up to `through`, in Seastar's 2 MiB,
// from which every plan to `through` holds with `descriptors` descriptors;
// nothing when `through`'s does not. A plan holds at every memory whose
// classes are no smaller than another's whose plan holds, and the classes grow
// with the memory but at a power of two, where the page array doubles: they
// are smaller there than just below it, so a memory counts only when the next
// power of two's plan holds too. The memories are halved, not walked. The plans
// are for a store whose metadata holds `state_held` in memory.
template<typename Fitting>
[[nodiscard]] seastar::future<runtime::result<std::optional<byte_count>>>
least_planned_memory(
  const budget_cut& cut,
  const storage::local_engine_config& asked,
  const raft::journal_config& journal,
  std::uint64_t descriptors,
  byte_count from,
  byte_count through,
  byte_count state_held = {}) {
    using output = runtime::result<std::optional<byte_count>>;
    const auto holds = [&](std::uint64_t memory) -> runtime::result<bool> {
        const auto classes = shard_classes(byte_count{memory});
        if (!classes) return false;
        return plan_holds(
          plan_shard<Fitting>(
            cut, *classes, asked, journal, descriptors, state_held));
    };
    const auto steady = [&](std::uint64_t granules) -> runtime::result<bool> {
        const auto memory = granules * shard_memory_granule;
        const auto next = std::bit_ceil(memory);
        auto held = holds(memory);
        if (!held || !*held || next == memory || next > through.value())
            return held;
        return holds(next);
    };
    const auto low = (from.value() + shard_memory_granule - 1)
                     / shard_memory_granule;
    const auto high = through.value() / shard_memory_granule;
    if (low > high) co_return output{std::nullopt};
    const auto most = steady(high);
    if (!most) co_return output{runtime::failure(most.error())};
    if (!*most) co_return output{std::nullopt};
    const auto least = co_await least_at_which(low, high, steady);
    if (!least) co_return output{runtime::failure(least.error())};
    co_return output{byte_count{*least * shard_memory_granule}};
}

// The fewest descriptors at which a shard of `classes` plans, its plan at
// `descriptors` refused for handles by `short_of`; nothing when none up to
// most_plan_descriptors does. No budget gains more handles than the shard
// does, so it is at least the shortfall more, which is the need the broker's
// own refusal names; when the plan does not hold there, the counts above it
// are halved.
template<typename Fitting>
[[nodiscard]] seastar::future<runtime::result<std::optional<std::uint64_t>>>
least_planned_descriptors(
  const budget_cut& cut,
  const resource::resource_config& classes,
  const storage::local_engine_config& asked,
  const raft::journal_config& journal,
  std::uint64_t descriptors,
  const plan_shortfall& short_of) {
    using output = runtime::result<std::optional<std::uint64_t>>;
    const auto holds = [&](std::uint64_t count) {
        return plan_holds(
          plan_shard<Fitting>(cut, classes, asked, journal, count));
    };
    const auto shortfall = short_of.needed > short_of.held
                             ? short_of.needed - short_of.held
                             : 1;
    const auto low = std::min(descriptors + shortfall, most_plan_descriptors);
    const auto first = holds(low);
    if (!first) co_return output{runtime::failure(first.error())};
    if (*first) co_return output{low};
    co_await seastar::coroutine::maybe_yield();
    const auto most = holds(most_plan_descriptors);
    if (!most) co_return output{runtime::failure(most.error())};
    if (!*most) co_return output{std::nullopt};
    const auto least = co_await least_at_which(
      low + 1, most_plan_descriptors, holds);
    if (!least) co_return output{runtime::failure(least.error())};
    co_return output{*least};
}

} // namespace plan_detail

// The space sampler's configuration, which the first start's ceiling shares.
inline constexpr storage::space_sampler_config storage_space_sampler{};

// The metadata journals that an initialization has yet to make.
struct unmade_journals final {
    std::uint32_t shards{0};
    // What the files left where they go hold.
    byte_count held;
};

// What a store's first start needs free on one control device before it
// fills the WAL of each shard there that has no WAL head yet: each such
// shard's retained_files files of capacity_bytes and its control reserve,
// above the floor no segment is ever promised; and before that, what an
// initialization has yet to make of the shards' metadata journals; less what
// the files found for those shards already hold. A later start never needs it:
// its files exist, and one it cannot make is owed in the space plan until it is
// made.
struct wal_ceiling final {
    byte_count needed;
    bool fits{true};
};
[[nodiscard]] inline wal_ceiling first_start_ceiling(
  std::uint32_t headless,
  const storage::wal_writer_config& wal,
  byte_count reserve,
  byte_count capacity,
  byte_count available,
  byte_count held,
  byte_count journals) noexcept {
    const auto floor = storage::divide_space(
                         capacity, available, {}, 1, storage_space_sampler)
                         .floor;
    const auto each = static_cast<unsigned __int128>(wal.retained_files)
                        * wal.capacity_bytes.value()
                      + reserve.value();
    const auto wals = static_cast<unsigned __int128>(headless) * each;
    const auto rest = static_cast<unsigned __int128>(journals.value())
                      + floor.value();
    const auto maximum = std::numeric_limits<std::uint64_t>::max();
    wal_ceiling found;
    found.needed = byte_count{
      wals + rest > maximum ? maximum
                            : static_cast<std::uint64_t>(wals + rest)};
    // A WAL that writes its files as it goes holds none to fill.
    const bool holds = wal.preallocation_bytes >= wal.capacity_bytes
                       && wal.preallocation_extension_bytes.value() == 0;
    const auto filled = holds ? wals : 0;
    found.fits = (filled == 0 && journals == byte_count{})
                 || static_cast<unsigned __int128>(available.value())
                        + held.value()
                      >= filled + rest;
    return found;
}

using plan_detail::least_planned_descriptors;
using plan_detail::least_planned_memory;
using plan_detail::most_plan_descriptors;
using plan_detail::plan_shard;

} // namespace kwaque::broker

template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::broker::shard_budget_limits> : std::true_type {};
