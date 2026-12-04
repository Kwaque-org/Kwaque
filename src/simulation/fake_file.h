#ifndef KWAQUE_SRC_SIMULATION_FAKE_FILE_H_
#define KWAQUE_SRC_SIMULATION_FAKE_FILE_H_

#include "src/base/units.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/file_flight.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/simulation/fault_schedule.h"
#include "src/simulation/scheduler.h"

#include <seastar/core/chunked_hash_map.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/internal/io_intent.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/stream.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/util/noncopyable_function.hh>

#include <absl/container/btree_map.h>
#include <ankerl/unordered_dense.h>

#include <algorithm>
#include <array>
#include <compare>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::simulation {

inline constexpr std::size_t fake_file_page_bytes{4'096};
inline constexpr std::size_t fake_path_component_bytes_max{255};
inline constexpr std::size_t fake_path_bytes_max{4'096};
inline constexpr byte_count default_fake_disk_capacity{256_MiB};
inline constexpr byte_count maximum_fake_disk_capacity{4_GiB};
inline constexpr std::uint32_t default_fake_file_objects{65'536};
inline constexpr std::uint32_t maximum_fake_file_objects{1'048'576};
inline constexpr std::uint32_t maximum_fake_open_handles{4'096};
inline constexpr std::uint32_t maximum_fake_pending_operations{1'024};
inline constexpr byte_count maximum_fake_pending_bytes{1_GiB};
inline constexpr byte_count maximum_fake_retained_path_bytes{256_MiB};

class fake_file_test_access;
class fake_file_system;

// Await close before destruction. Concurrent close rejects with queue_full;
// the first caller owns the drain. Moves preserve stable pending state.
class fake_directory_cursor final {
public:
    fake_directory_cursor(fake_directory_cursor&&) noexcept;
    fake_directory_cursor& operator=(fake_directory_cursor&&) noexcept;
    fake_directory_cursor(const fake_directory_cursor&) = delete;
    fake_directory_cursor& operator=(const fake_directory_cursor&) = delete;
    ~fake_directory_cursor();
    [[nodiscard]] seastar::future<runtime::result<runtime::directory_page>>
    next(runtime::directory_page_limits limits);
    // Uses the retained directory; next/sync are single-flight, close joins
    // both. A sync covers the names changed in it when it was asked for.
    [[nodiscard]] seastar::future<runtime::result<void>> sync();
    [[nodiscard]] seastar::future<runtime::result<void>> close();

private:
    friend class fake_file_system;
    struct state;
    explicit fake_directory_cursor(std::unique_ptr<state> value) noexcept;
    std::unique_ptr<state> state_;
};

class fake_object_id final {
public:
    [[nodiscard]] constexpr std::uint64_t value() const noexcept {
        return value_;
    }

    auto operator<=>(const fake_object_id&) const = default;

private:
    friend class fake_file_system;
    friend class fake_file_test_access;

    constexpr explicit fake_object_id(std::uint64_t value) noexcept
      : value_(value) {}

    std::uint64_t value_;
};

class fake_operation_id final {
public:
    [[nodiscard]] constexpr std::uint64_t value() const noexcept {
        return value_;
    }

    auto operator<=>(const fake_operation_id&) const = default;

private:
    friend class fake_file_system;
    friend class fake_file_test_access;

    constexpr explicit fake_operation_id(std::uint64_t value) noexcept
      : value_(value) {}

    std::uint64_t value_;
};

enum class fake_file_kind : std::uint8_t {
    regular,
    directory,
};

class canonical_fake_path final {
public:
    [[nodiscard]] const std::string& bytes() const noexcept { return bytes_; }
    [[nodiscard]] const std::vector<std::string>& components() const noexcept {
        return components_;
    }

    bool operator==(const canonical_fake_path&) const = default;

private:
    friend class fake_file_system;

    canonical_fake_path(
      std::string bytes, std::vector<std::string> components) noexcept
      : bytes_(std::move(bytes))
      , components_(std::move(components)) {}

    std::string bytes_;
    std::vector<std::string> components_;
};

struct fake_directory_entry final {
    std::string name;
    fake_object_id id;
    fake_file_kind kind;

    bool operator==(const fake_directory_entry&) const = default;
};

// Optional crash campaign. Ordinary default crashes retain only synced state.
// Percentages sample candidate granules, EOF, and namespace groups. Namespace
// dependencies can force a candidate to survive. A granule is a model choice,
// not a hardware atomicity claim.
//
// The candidates are the writes applied and not yet durable, and every write
// still in flight that carries no injected fault, or a torn or a corrupting
// one, with the write a crash fault interrupts: the device may have taken
// any of their sectors without answering. Each lays what its fault would
// lay: a torn write its prefix, a corrupting one its bytes with one bit
// flipped. With corrupt_percent, a write in flight with no fault of its own
// lays its bytes with one bit flipped at a drawn place, by that chance: a
// device that loses power while it takes a write may leave a sector with a
// bit wrong. A file's end may survive at its synced end, at its current one,
// or at any granule boundary between, each kept while its own draw keeps
// it, as a file grows write by write.
//
// namespace_survivors chooses the namespace groups by name in place of a
// percentage, which must then be zero: of the groups pending at the crash,
// oldest first, the one at each set bit survives and no other does, but for
// those a dependency forces. Groups past the sixty-fourth do not survive.
struct fake_crash_policy final {
    std::uint8_t data_percent{0};
    std::uint8_t namespace_percent{0};
    std::uint8_t eof_percent{0};
    std::uint8_t corrupt_percent{0};
    std::uint32_t granule_bytes{512};
    std::uint32_t maximum_namespace_groups{4096};
    byte_count maximum_scratch_bytes{64_MiB};
    std::optional<std::uint64_t> namespace_survivors{};
    bool operator==(const fake_crash_policy&) const = default;
};

// What a flush that fails without effect (an injected error, or a failure
// before its effect) does to the writes it would have made durable. Whichever
// flush fails is chosen by the fault schedule, as every flush failure is.
//
// retain: they stay pending, and a later flush may make them durable.
// forget_file: the writes the failed flush covered are never durable, as a
// file system that marks its pages clean after a failed writeback leaves
// them. A later flush succeeds and leaves them out; writes applied after
// the failed flush was asked for are not forgotten.
// forget_device: every write not yet durable on the device at the failure,
// in every file, is never durable, as a device that loses its volatile cache
// when a cache flush fails leaves them.
// revert: the writes the failed flush covered, as forget_file forgets them,
// read back at once as the file's durable content, as a file system that
// reverts its in-memory state to what is on disk after a failed writeback
// leaves them, or a device that lost its cache.
//
// Forgotten writes stay readable until a crash, which never keeps them,
// except under revert, where they are unreadable at once. A file whose every
// change the failed flush covered takes back its durable size too. A later
// write to a forgotten page starts from what reads there. A write through a
// handle opened for synchronized writes was durable when it completed, and
// is never forgotten.
enum class fake_failed_flush : std::uint8_t {
    retain,
    forget_file,
    forget_device,
    revert,
};

struct fake_file_system_config final {
    [[nodiscard]] std::uint64_t required_events() const noexcept {
        return static_cast<std::uint64_t>(maximum_pending_operations) * 3U
               + (crash_policy ? 1U : 0U);
    }
    [[nodiscard]] runtime::result<void> validate_scheduling(
      const scheduler_limits& limits,
      runtime::monotonic_time now) const noexcept;

    std::string virtual_root{"/kwaque"};
    byte_count logical_capacity{default_fake_disk_capacity};
    std::uint32_t maximum_objects{default_fake_file_objects};
    byte_count maximum_operation_bytes{runtime::maximum_file_io_bytes};
    byte_count maximum_retained_path_bytes{16_MiB};
    std::uint32_t maximum_open_handles{256};
    std::uint32_t maximum_pending_operations{96};
    byte_count maximum_pending_bytes{128_MiB};
    runtime::monotonic_duration base_latency{1};
    runtime::monotonic_duration read_latency_min;
    runtime::monotonic_duration read_latency_mean;
    runtime::monotonic_duration write_latency_min;
    runtime::monotonic_duration write_latency_mean;
    std::uint32_t maximum_pending_reads{64};
    std::uint32_t maximum_pending_writes{64};
    std::uint32_t memory_dma_alignment{4'096};
    std::uint32_t disk_read_dma_alignment{4'096};
    std::uint32_t disk_write_dma_alignment{4'096};
    std::uint32_t disk_overwrite_dma_alignment{4'096};
    std::uint32_t native_max_length{
      static_cast<std::uint32_t>(maximum_contiguous_allocation_bytes)};
    // Optional advisory sample independent of modeled file-byte retention.
    // A configured error replaces the sample after successful path lookup.
    std::optional<runtime::file_system_space> space_override;
    std::optional<errc> space_error;
    std::optional<fake_crash_policy> crash_policy;
    std::uint64_t device_scope{1};
    // Whether write_zeroes zero-extends a file, as fallocate's
    // FALLOC_FL_WRITE_ZEROES does where the file system and device take it.
    // Off, it is refused as unsupported and changes nothing.
    bool write_zeroes{false};
    fake_failed_flush failed_flush{fake_failed_flush::retain};
};

enum class fake_file_system_state : std::uint8_t {
    open,
    crashing,
    stopping,
    stopped,
};

class fake_file_system final : public runtime::reactor_affine {
public:
    using directory_cursor_type = fake_directory_cursor;
    [[nodiscard]] seastar::future<runtime::result<fake_directory_cursor>>
    open_directory(runtime::file_path path);
    [[nodiscard]] static runtime::result<canonical_fake_path>
    validate_config(const fake_file_system_config& config);

    [[nodiscard]] static runtime::result<std::unique_ptr<fake_file_system>>
    make(fake_file_system_config config);
    [[nodiscard]] static runtime::result<std::unique_ptr<fake_file_system>>
    make(
      fake_file_system_config config,
      scheduler& event_scheduler,
      fault_schedule& faults);

    fake_file_system(const fake_file_system&) = delete;
    fake_file_system& operator=(const fake_file_system&) = delete;
    fake_file_system(fake_file_system&&) = delete;
    fake_file_system& operator=(fake_file_system&&) = delete;
    ~fake_file_system();

    [[nodiscard]] const canonical_fake_path& root() const {
        assert_current();
        return root_;
    }
    [[nodiscard]] byte_count retained_capacity() const {
        assert_current();
        return retained_capacity_;
    }
    [[nodiscard]] std::size_t object_count() const {
        assert_current();
        return objects_.size();
    }
    [[nodiscard]] seastar::future<runtime::result<runtime::file>>
    open(runtime::file_path path, runtime::file_open_options options);
    [[nodiscard]] seastar::future<runtime::result<bool>>
    exists(runtime::file_path path);
    [[nodiscard]] seastar::future<runtime::result<runtime::file_status>>
    stat(runtime::file_path path);
    [[nodiscard]] seastar::future<runtime::result<runtime::file_system_space>>
    space(runtime::file_path path);
    [[nodiscard]] seastar::future<runtime::result<runtime::directory_listing>>
    list(runtime::file_path path, runtime::directory_listing_limits limits);
    [[nodiscard]] seastar::future<runtime::result<void>>
    create_directories(runtime::file_path path);
    [[nodiscard]] seastar::future<runtime::result<void>>
    remove_file(runtime::file_path path);
    [[nodiscard]] seastar::future<runtime::result<void>>
    remove_directory(runtime::file_path path);
    [[nodiscard]] seastar::future<runtime::result<void>> rename(
      runtime::file_path source,
      runtime::file_path destination,
      runtime::file_rename_policy policy
      = runtime::file_rename_policy::replace);
    // One operation: the open, flush and close of the directory. It flushes
    // the directory the path named when it was asked for, and covers the
    // names changed in it by then: a change applied later is not covered,
    // though it completes first. Its failure stands for any of the three,
    // its effect for a flush that took effect.
    [[nodiscard]] seastar::future<runtime::result<void>>
    sync_directory(runtime::file_path path);
    // Loses what no flush or directory sync made durable, but what a crash
    // policy keeps, and leaves the device down: every submission but another
    // crash is refused as unavailable until power_on(). So what the crashed
    // process still runs, its stop and the work it joins among it, changes
    // nothing the next start reads. A crash fault on an operation leaves it
    // down the same way.
    [[nodiscard]] seastar::future<runtime::result<void>> crash();
    // Brings a crashed device back, for the start that follows once the
    // crashed process's owners are stopped and joined. It schedules nothing
    // and traces nothing.
    void power_on() noexcept;
    [[nodiscard]] seastar::future<runtime::result<void>> stop();
    [[nodiscard]] fake_file_system_state state() const {
        assert_current();
        return state_;
    }
    [[nodiscard]] std::uint32_t pending_operations() const {
        assert_current();
        return pending_operations_;
    }
    [[nodiscard]] byte_count pending_bytes() const {
        assert_current();
        return pending_bytes_;
    }
    [[nodiscard]] std::uint32_t pending_reads() const {
        assert_current();
        return pending_reads_;
    }
    [[nodiscard]] std::uint32_t pending_writes() const {
        assert_current();
        return pending_writes_;
    }
    // Keeps the operations of files opened under `root` from here on in
    // the order they started, apart from every other device's, as the
    // native file system does. This file system's own calls on paths are
    // not kept in it. See runtime::file_flight_watch.
    [[nodiscard]] runtime::result<void> watch_device(
      const runtime::file_path& root, runtime::file_flight_watch watching) {
        assert_current();
        return flights_.watch(root.value(), watching);
    }
    [[nodiscard]] std::optional<runtime::monotonic_time>
    oldest_operation(const runtime::file_path& root) const noexcept {
        assert_current();
        return flights_.oldest(root.value());
    }
    // The model schedules every device apart.
    [[nodiscard]] bool device_queue(std::uint64_t) const noexcept {
        assert_current();
        return true;
    }

private:
    friend class fake_file_test_access;
    friend class fake_directory_cursor;
    class native_file_impl;

    struct unsigned_name_less {
        using is_transparent = void;

        [[nodiscard]] bool operator()(
          std::string_view left, std::string_view right) const noexcept;
    };

    using directory_map
      = absl::btree_map<std::string, fake_object_id, unsigned_name_less>;
    using directory_delta = absl::
      btree_map<std::string, std::optional<fake_object_id>, unsigned_name_less>;

    struct directory_state final {
        directory_map durable;
        directory_delta unsynced;
        std::uint64_t synced_sequence{0};
        // The device's count of namespace changes when the newest sync
        // applied to this directory was asked for. A sync asked for earlier
        // covers nothing that sync did not.
        std::uint64_t synced_changes{0};
        // Syncs in flight whose cover holds no copy of the names yet: no
        // name in the directory has changed since they were asked for.
        std::uint32_t uncopied_covers{0};
    };

    // What a directory sync covers: the directory it flushes and the names
    // changed in it when it was asked for. The names are copied only when
    // one of them first changes while the sync is in flight; a sync that
    // meets no change covers the directory's changed names as they are.
    struct directory_cover final {
        fake_object_id directory;
        directory_delta unsynced;
        // The newest namespace group then, and the device's count of
        // namespace changes then.
        std::uint64_t sequence{0};
        std::uint64_t changes{0};
        bool copied{false};
    };

    using page = std::array<std::byte, fake_file_page_bytes>;
    using page_pointer = seastar::lw_shared_ptr<const page>;

    struct page_state final {
        page_pointer bytes;
        // The file's change count when these bytes were written. A flush
        // that completes late never replaces newer durable bytes.
        std::uint64_t stamp{0};
    };

    using page_map = seastar::chunked_hash_map<std::uint64_t, page_state>;
    // Ordered, individually allocated nodes allow a truncate tail to be
    // prepared off to the side and inserted without allocation at commit.
    using visible_page_map = std::map<std::uint64_t, page_state>;

    struct regular_file_state final {
        // Visible pages contains only volatile overrides. Reads fall through to
        // durable pages when an override is absent. This ordered map is also
        // the unique dirty-page set; truncation removes obsolete nodes.
        visible_page_map visible_pages;
        page_map durable_pages;
        std::optional<std::uint64_t> cleared_from_page;
        std::uint64_t visible_size{0};
        std::uint64_t durable_size{0};
        // Writes and size-changing truncations applied to the file, counted;
        // each stamps the pages it changed with the new count.
        std::uint64_t changes{0};
        // The change count the durable size was last set at by a flush or a
        // crash, and the one a synchronized write last grew it at.
        std::uint64_t durable_size_stamp{0};
        std::uint64_t durable_grown_stamp{0};
        // Volatile pages stamped at or below this count were forgotten by a
        // failed flush: no flush or crash makes them durable.
        std::uint64_t forgotten_through{0};
        // Flushes in flight whose cover holds no copy of the pages yet, all
        // asked for at the current change count.
        std::uint32_t uncopied_covers{0};
    };

    // What a flush covers: the file's volatile state when it was asked for.
    // A write applied while the flush is in flight is not covered, as a
    // direct write the device completes after its cache flush is not. The
    // pages are copied only when the file first changes while the flush is
    // in flight; a flush that meets no change covers the file as it is.
    struct flush_cover final {
        visible_page_map pages;
        std::uint64_t size{0};
        std::optional<std::uint64_t> cleared_from_page;
        std::uint64_t changes{0};
        bool copied{false};
    };

    struct prepared_truncate final {
        fake_object_id object;
        std::uint64_t size{0};
        std::uint64_t previous_size{0};
        std::uint64_t retained_before{0};
        std::uint64_t retained_after{0};
        std::uint64_t kept_pages{0};
        std::optional<page_pointer> tail;
        visible_page_map::node_type tail_node;
    };

    struct inode final : runtime::reactor_affine {
        inode(
          fake_object_id object_id,
          fake_file_kind object_kind,
          std::variant<regular_file_state, directory_state> object_state,
          std::uint32_t object_visible_links = 0,
          std::uint32_t object_durable_links = 0) noexcept
          : id(object_id)
          , kind(object_kind)
          , state(std::move(object_state))
          , visible_links(object_visible_links)
          , durable_links(object_durable_links) {}

        inode(const inode&) = delete;
        inode& operator=(const inode&) = delete;
        inode(inode&&) = delete;
        inode& operator=(inode&&) = delete;

        fake_object_id id;
        fake_file_kind kind;
        std::variant<regular_file_state, directory_state> state;
        std::uint32_t open_references{0};
        std::uint32_t pending_references{0};
        std::uint32_t history_references{0};
        std::uint32_t visible_links{0};
        std::uint32_t durable_links{0};
        std::array<std::uint64_t, runtime::builtin_fault_points.size()>
          occurrences{};
        bool crash_dirty{false};
        std::uint64_t dirty_previous{0};
        std::uint64_t dirty_next{0};
    };

    using inode_map
      = seastar::chunked_hash_map<std::uint64_t, std::unique_ptr<inode>>;

    struct namespace_change final {
        fake_object_id parent;
        std::string name;
        std::optional<fake_object_id> before;
        std::optional<fake_object_id> after;
    };
    struct namespace_group final {
        std::array<std::optional<namespace_change>, 2> changes;
        bool committed{false};
    };
    class namespace_transaction final {
    public:
        namespace_transaction(
          fake_file_system& owner,
          namespace_change first,
          std::optional<namespace_change> second = std::nullopt,
          std::uint64_t sequence = 0);
        ~namespace_transaction();
        namespace_transaction(const namespace_transaction&) = delete;
        namespace_transaction& operator=(const namespace_transaction&) = delete;
        void commit() noexcept;

    private:
        fake_file_system& owner_;
        std::uint64_t id_{0};
        bool committed_{false};
    };
    void release_namespace_group(namespace_group& group) noexcept;
    void prune_namespace_history();
    struct crash_state;
    struct crash_pause;
    [[nodiscard]] runtime::result<void>
    prepare_selective_crash(fake_operation_id active);
    [[nodiscard]] seastar::future<runtime::result<void>>
    run_selective_crash(fake_operation_id active);
    void finish_selective_crash(
      fake_operation_id active,
      seastar::future<runtime::result<void>> outcome) noexcept;

    enum class pending_kind : std::uint8_t {
        open,
        exists,
        stat,
        list,
        create_directories,
        remove_file,
        remove_directory,
        rename,
        sync_directory,
        read,
        write,
        bulk_read,
        flush,
        truncate,
        size,
        close,
        crash_control,
        space,
        cursor_open,
        cursor_next,
        cursor_close,
        cursor_sync,
        count,
    };

    enum class pending_phase : std::uint8_t {
        queued,
        parked,
        terminal_scheduled,
        crash_apply_scheduled,
        partial_resize_apply_scheduled,
        discard_pending,
    };

    enum class handle_lifecycle : std::uint8_t {
        open,
        closing,
        closed,
    };

    struct open_handle_state final : runtime::shard_affine {
        handle_lifecycle lifecycle{handle_lifecycle::open};
        bool reference_owned{false};
        // Opened for synchronized data: each completed write is durable.
        bool synchronous{false};
        std::uint64_t generation{0};
    };

    struct pending_open final {
        seastar::file native;
        runtime::operation_statistics_owner statistics;
        runtime::file_flight_ptr flight{};

        [[nodiscard]] runtime::file publish() && {
            return runtime::file{
              std::move(native),
              runtime::file_io_limits{},
              std::move(statistics),
              std::move(flight)};
        }
    };

    using pending_value = std::variant<
      std::monostate,
      bool,
      pending_open,
      runtime::file_status,
      runtime::file_system_space,
      runtime::directory_listing,
      runtime::directory_page,
      byte_count,
      std::uint64_t,
      seastar::temporary_buffer<std::uint8_t>>;

    struct metadata_operation final {
        std::optional<canonical_fake_path> path;
        std::optional<canonical_fake_path> destination_path;
        runtime::file_open_options open_options{};
        runtime::file_rename_policy rename_policy{
          runtime::file_rename_policy::replace};
        runtime::directory_listing_limits listing_limits{};
        std::optional<pending_open> parked_open;
        event_trace::reservation space_trace;
        fake_directory_cursor::state* cursor{nullptr};
        runtime::directory_page_limits page_limits{};
        std::optional<seastar::semaphore_units<>> page_reservation;
        // A directory sync's cover, taken when it was asked for.
        std::optional<directory_cover> sync_cover;
    };

    struct native_io_operation final {
        std::optional<seastar::internal::intent_reference> intent;
        seastar::lw_shared_ptr<open_handle_state> handle;
        seastar::temporary_buffer<char> snapshot;
        const char* source{nullptr};
        char* destination{nullptr};
        std::uint64_t position{0};
        std::uint64_t requested_bytes{0};
        std::uint64_t generation{0};
        // A flush's cover, taken when it was asked for.
        std::optional<flush_cover> cover;
    };

    using operation_payload
      = std::variant<std::monostate, metadata_operation, native_io_operation>;

    struct prepared_operation {
        prepared_operation(
          fake_operation_id operation_id,
          pending_kind operation_kind,
          runtime::builtin_fault_point fault_point) noexcept
          : id(operation_id)
          , kind(operation_kind)
          , point(fault_point) {}

        prepared_operation(const prepared_operation&) = delete;
        prepared_operation& operator=(const prepared_operation&) = delete;
        prepared_operation(prepared_operation&&) noexcept = default;
        prepared_operation& operator=(prepared_operation&&) noexcept = default;

        fake_operation_id id;
        pending_kind kind;
        runtime::builtin_fault_point point;
        runtime::fault_decision fault;
        runtime::fault_action configured_action{runtime::fault_action::none};
        seastar::promise<runtime::result<pending_value>> completion;
        scheduler::event_slot_reservation terminal_event;
        event_trace::reservation terminal_trace;
        scheduler::event_slot_reservation crash_event;
        event_trace::reservation crash_trace;
        scheduler::event_slot_reservation partial_resize_event;
        event_trace::reservation partial_resize_trace;
        event_id completion_event;
        std::optional<fake_object_id> object;
        operation_payload payload;
        std::optional<prepared_truncate> truncate_commit;
        std::uint64_t fault_a{0};
        std::uint64_t fault_b{0};
        event_trace::reservation effect_trace;
        event_trace::reservation result_trace;
        bool effect_observed{false};
        std::uint64_t effect_bytes{0};
        std::uint64_t effect_position{0};
        std::uint64_t effect_generation{0};
        std::uint64_t effect_epoch{0};
        byte_count accounted_bytes;
        std::uint64_t accounted_path_bytes{0};
        trace_event_kind trace_kind{trace_event_kind::generic};
        bool open_slot{false};
        pending_phase phase{pending_phase::queued};
    };

    struct pending_operation final
      : runtime::shard_affine
      , prepared_operation {
        explicit pending_operation(prepared_operation&& prepared) noexcept
          : prepared_operation(std::move(prepared)) {}

        pending_operation(const pending_operation&) = delete;
        pending_operation& operator=(const pending_operation&) = delete;
        pending_operation(pending_operation&&) = delete;
        pending_operation& operator=(pending_operation&&) = delete;
    };

    static_assert(!std::is_move_constructible_v<inode>);
    static_assert(!std::is_copy_constructible_v<inode>);
    static_assert(std::derived_from<inode, runtime::reactor_affine>);
    static_assert(!std::is_move_constructible_v<pending_operation>);
    static_assert(!std::is_copy_constructible_v<pending_operation>);
    static_assert(std::derived_from<pending_operation, runtime::shard_affine>);

    class pending_table final {
    public:
        explicit pending_table(std::size_t capacity);

        [[nodiscard]] std::pair<pending_operation*, bool>
        try_emplace(std::uint64_t key, prepared_operation operation);
        [[nodiscard]] pending_operation& at(std::uint64_t key) noexcept;
        [[nodiscard]] pending_operation* find(std::uint64_t key) noexcept;
        [[nodiscard]] bool erase(std::uint64_t key) noexcept;
        void copy_keys(std::vector<std::uint64_t>& output) const noexcept;

    private:
        using slot = std::optional<pending_operation>;
        static constexpr std::size_t entries_per_chunk = std::max<std::size_t>(
          1, maximum_contiguous_allocation_bytes / sizeof(slot));

        [[nodiscard]] slot& slot_at(std::size_t index) noexcept;

        std::deque<std::vector<slot>> chunks_;
        seastar::chunked_hash_map<std::uint64_t, std::size_t> indices_;
        std::vector<std::size_t> free_slots_;
    };

    class object_worklist final {
    public:
        explicit object_worklist(std::size_t capacity);

        void reset() noexcept { size_ = 0; }
        void push_back(std::uint64_t id) noexcept;
        [[nodiscard]] std::uint64_t
        operator[](std::size_t index) const noexcept;
        [[nodiscard]] std::size_t size() const noexcept { return size_; }

    private:
        static constexpr std::size_t entries_per_chunk = std::max<std::size_t>(
          1, maximum_contiguous_allocation_bytes / sizeof(std::uint64_t));

        std::deque<std::vector<std::uint64_t>> chunks_;
        std::size_t size_{0};
        std::size_t capacity_{0};
    };

    class prepared_directory_change final {
    public:
        prepared_directory_change(
          fake_file_system& owner,
          fake_object_id directory_id,
          directory_state& directory,
          std::string name,
          std::optional<fake_object_id> replacement);
        ~prepared_directory_change();

        prepared_directory_change(const prepared_directory_change&) = delete;
        prepared_directory_change&
        operator=(const prepared_directory_change&) = delete;
        prepared_directory_change(prepared_directory_change&& other) noexcept;
        prepared_directory_change&
        operator=(prepared_directory_change&& other) noexcept;

        void commit() noexcept;
        void rollback() noexcept;

    private:
        fake_file_system* owner_{nullptr};
        fake_object_id directory_id_;
        directory_state* directory_{nullptr};
        std::string name_;
        std::optional<fake_object_id> replacement_;
        std::optional<fake_object_id> previous_visible_;
        bool had_unsynced_{false};
        bool inserted_unsynced_{false};
        bool committed_{false};
        std::int64_t path_byte_delta_{0};
    };

    fake_file_system(
      fake_file_system_config config,
      canonical_fake_path root,
      scheduler* event_scheduler,
      fault_schedule* faults);

    [[nodiscard]] static runtime::result<canonical_fake_path>
    canonicalize_root(std::string_view root);
    [[nodiscard]] static runtime::result<canonical_fake_path> canonicalize(
      std::string_view input,
      const std::vector<std::string>& base,
      std::size_t minimum_depth,
      bool require_absolute);
    [[nodiscard]] runtime::result<canonical_fake_path>
    resolve(std::string_view input) const;
    [[nodiscard]] runtime::result<fake_object_id>
    lookup(const canonical_fake_path& path) const noexcept;
    [[nodiscard]] runtime::result<fake_object_id>
    lookup_parent(const canonical_fake_path& path) const noexcept;
    [[nodiscard]] runtime::result<fake_object_id>
    create(const canonical_fake_path& path, fake_file_kind kind);
    [[nodiscard]] runtime::result<pending_open>
    apply_open(metadata_operation& metadata, bool& open_slot);
    [[nodiscard]] runtime::result<void>
    remove(const canonical_fake_path& path, fake_file_kind kind);
    [[nodiscard]] runtime::result<void> rename(
      const canonical_fake_path& from,
      const canonical_fake_path& to,
      runtime::file_rename_policy);
    [[nodiscard]] runtime::result<void>
    sync_directory(const canonical_fake_path& path);
    [[nodiscard]] runtime::result<void> sync_directory(fake_object_id);
    [[nodiscard]] runtime::result<void>
    sync_directory(const directory_cover& cover);
    // Makes durable the names `cover` holds, every name changed in directory
    // `id` now if it holds no copy, or, with no cover, every name changed
    // in it now as of the device's newest change.
    [[nodiscard]] runtime::result<void>
    apply_directory_sync(fake_object_id id, const directory_cover* cover);
    // Copies the names into the cover of every directory sync in flight on
    // directory `id` that has none yet, before a name in it changes.
    void copy_sync_covers(fake_object_id id, directory_state& directory);
    // The cover of a sync of `id` asked for now, or none if `id` is not a
    // directory.
    [[nodiscard]] std::optional<directory_cover>
    cover_directory(fake_object_id id) const;
    [[nodiscard]] runtime::result<seastar::chunked_vector<fake_directory_entry>>
    list(const canonical_fake_path& path) const;
    template<typename Visitor>
    [[nodiscard]] runtime::result<void>
    visit_directory(const canonical_fake_path& path, Visitor visitor) const;

    [[nodiscard]] runtime::result<byte_count> write(
      const canonical_fake_path& path,
      std::uint64_t position,
      std::span<const std::byte> bytes);
    [[nodiscard]] runtime::result<byte_count> write(
      fake_object_id id,
      std::uint64_t position,
      std::span<const std::byte> bytes);
    [[nodiscard]] runtime::result<byte_count> read(
      const canonical_fake_path& path,
      std::uint64_t position,
      std::span<std::byte> destination) const noexcept;
    [[nodiscard]] runtime::result<byte_count> read(
      fake_object_id id,
      std::uint64_t position,
      std::span<std::byte> destination) const noexcept;
    [[nodiscard]] runtime::result<void>
    truncate(const canonical_fake_path& path, std::uint64_t size);
    [[nodiscard]] runtime::result<void>
    truncate(fake_object_id id, std::uint64_t size);
    [[nodiscard]] runtime::result<prepared_truncate>
    prepare_truncate(fake_object_id id, std::uint64_t size);
    void commit_truncate(prepared_truncate prepared) noexcept;
    [[nodiscard]] runtime::result<void> flush(const canonical_fake_path& path);
    // The pages from `first` through `last`.
    struct page_range final {
        std::uint64_t first{0};
        std::uint64_t last{0};
    };
    // Makes every volatile page and the size durable, but forgotten pages.
    // The pages `kept` names are made durable even if forgotten: a
    // synchronized write's own.
    [[nodiscard]] runtime::result<void>
    flush(fake_object_id id, std::optional<page_range> kept);
    // Makes durable what the cover holds, but forgotten pages, and never
    // replaces newer durable bytes or a newer durable size.
    [[nodiscard]] runtime::result<void>
    flush(fake_object_id id, const flush_cover& cover);
    // Synchronized-write durability, at the write's completion: only the
    // pages it laid and the size needed to read them become durable, never
    // other volatile writes.
    [[nodiscard]] runtime::result<void> flush_written(
      fake_object_id id, std::uint64_t position, std::uint64_t length);
    // Adds to `file`'s durable pages a copy of each page of `pages` that
    // `skip` leaves and that is not durable yet, then observes the
    // operation's effect: all of them, or, on a throw, none.
    template<typename Pages, typename Skip>
    void stage_durable_pages(
      regular_file_state& file, const Pages& pages, Skip skip);
    // Copies the pages into the cover of every flush in flight on the file
    // that has none yet, before the file changes.
    void copy_covers(fake_object_id id, regular_file_state& file);
    // A failed flush's effect under the configured failed-flush mode.
    void forget_failed_flush(const pending_operation& operation) noexcept;
    // Under revert: the file's forgotten pages read back as durable at once.
    void revert_forgotten(inode& object, regular_file_state& file) noexcept;
    [[nodiscard]] static bool
    forgotten(const regular_file_state& file, const page_state& page) noexcept {
        return file.forgotten_through != 0
               && page.stamp <= file.forgotten_through;
    }
    void restore_durable_state() noexcept;
    void invalidate_handles() noexcept;
    [[nodiscard]] runtime::result<void> begin_crash(fake_operation_id active);
    [[nodiscard]] runtime::result<void>
    begin_partial_resize(fake_operation_id active);
    [[nodiscard]] runtime::result<void>
    schedule_terminal(pending_operation& operation) noexcept;
    void complete_terminal(fake_operation_id id) noexcept;
    void apply_crash(fake_operation_id active) noexcept;
    void apply_partial_resize(fake_operation_id active) noexcept;
    void discard_operation(
      pending_operation& operation,
      const runtime::operation_error& failure) noexcept;
    void discard_remaining(const runtime::operation_error& failure) noexcept;
    void finish_stop() noexcept;

    [[nodiscard]] runtime::result<void>
    retain_open_reference(fake_object_id id) noexcept;
    [[nodiscard]] runtime::result<seastar::file>
    make_native_file_for_test(fake_object_id id, runtime::file_access access);
    void release_open_reference(fake_object_id id);
    void release_handle_reference(
      fake_object_id id,
      const seastar::lw_shared_ptr<open_handle_state>& handle);
    [[nodiscard]] runtime::result<fake_operation_id>
    issue_operation_id() noexcept;
    [[nodiscard]] seastar::future<>
    wait_submitted(pending_kind kind, std::uint64_t count);
    [[nodiscard]] seastar::future<>
    wait_parked(pending_kind kind, std::uint32_t count);
    [[nodiscard]] seastar::future<runtime::result<pending_value>> submit(
      prepared_operation operation,
      runtime::fault_object_key object_key,
      byte_count retained_bytes,
      trace_event_descriptor descriptor);
    [[nodiscard]] seastar::future<runtime::result<pending_value>>
    submit_file_operation(
      pending_kind kind,
      runtime::builtin_fault_point point,
      fake_object_id object,
      std::uint64_t position,
      std::uint64_t bytes,
      const char* source,
      char* destination,
      seastar::io_intent* intent,
      std::uint64_t generation,
      seastar::lw_shared_ptr<open_handle_state> handle = {});
    void complete(fake_operation_id id) noexcept;
    [[nodiscard]] runtime::result<pending_value>
    apply(pending_operation& operation);
    [[nodiscard]] runtime::result<pending_value>
    apply_file_failure(pending_operation& operation);
    void observe_file_effect(std::uint64_t bytes, bool applied = true);
    [[nodiscard]] runtime::result<void> observe_file_result(
      pending_operation& operation,
      const runtime::operation_error* error,
      std::uint32_t receipt) noexcept;
    [[nodiscard]] runtime::result<runtime::directory_page> read_cursor_page(
      fake_directory_cursor::state& cursor,
      runtime::directory_page_limits limits,
      seastar::semaphore_units<> reservation);
    [[nodiscard]] seastar::future<runtime::result<pending_value>> submit_cursor(
      fake_directory_cursor::state& cursor,
      pending_kind kind,
      runtime::builtin_fault_point point,
      runtime::directory_page_limits limits = {},
      std::optional<seastar::semaphore_units<>> reservation = std::nullopt);
    void finish(
      pending_operation& operation,
      runtime::result<pending_value> result,
      bool resolve);
    void finish_exception(
      pending_operation& operation, std::exception_ptr exception) noexcept;
    [[nodiscard]] runtime::result<void> validate_submission(
      pending_kind kind,
      byte_count retained_bytes,
      std::uint64_t retained_path_bytes,
      bool open_slot) const noexcept;
    [[nodiscard]] std::uint64_t next_occurrence(
      runtime::builtin_fault_point point,
      std::optional<fake_object_id> object) const noexcept;
    void commit_occurrence(
      runtime::builtin_fault_point point,
      std::optional<fake_object_id> object) noexcept;
    [[nodiscard]] runtime::result<runtime::monotonic_time> completion_deadline(
      runtime::fault_decision fault,
      fake_operation_id operation,
      pending_kind kind) const noexcept;
    [[nodiscard]] runtime::monotonic_duration operation_latency(
      fake_operation_id operation, pending_kind kind) const noexcept;
    [[nodiscard]] static bool is_read_operation(pending_kind kind) noexcept;
    [[nodiscard]] static bool is_write_operation(pending_kind kind) noexcept;
    // Whether an operation of `kind` may change what the device holds or
    // what of it is durable: every kind but a read of data, of a name or of
    // a size.
    [[nodiscard]] static bool changes_device(pending_kind kind) noexcept;

    [[nodiscard]] inode* find_inode(fake_object_id id) noexcept;
    [[nodiscard]] const inode* find_inode(fake_object_id id) const noexcept;
    [[nodiscard]] bool is_overwrite(
      fake_object_id id,
      std::uint64_t position,
      std::uint64_t length) const noexcept;
    [[nodiscard]] runtime::result<regular_file_state*>
    regular_file(const canonical_fake_path& path) noexcept;
    [[nodiscard]] runtime::result<const regular_file_state*>
    regular_file(const canonical_fake_path& path) const noexcept;
    [[nodiscard]] runtime::result<directory_state*>
    directory(const canonical_fake_path& path) noexcept;
    [[nodiscard]] runtime::result<const directory_state*>
    directory(const canonical_fake_path& path) const noexcept;

    [[nodiscard]] runtime::result<void> apply_directory_change(
      fake_object_id directory_id,
      directory_state& directory,
      std::string name,
      std::optional<fake_object_id> id);
    [[nodiscard]] runtime::result<void>
    validate_path_delta(std::int64_t delta) const noexcept;
    void apply_path_delta(std::int64_t delta) noexcept;
    [[nodiscard]] static std::int64_t directory_change_path_delta(
      const directory_state& directory, std::string_view name) noexcept;
    [[nodiscard]] static std::optional<fake_object_id> visible_child(
      const directory_state& directory, std::string_view name) noexcept;
    [[nodiscard]] bool
    directory_visible_empty(const directory_state& directory) const noexcept;
    void mark_dirty(inode& object) noexcept;
    void clear_dirty(inode& object) noexcept;
    [[nodiscard]] static std::uint64_t
    retained_path_size(const canonical_fake_path& path) noexcept;
    [[nodiscard]] static std::uint64_t
    retained_size(const regular_file_state& file) noexcept;
    [[nodiscard]] runtime::result<void> update_retained_capacity(
      std::uint64_t before, std::uint64_t after) noexcept;
    // A finishing operation's flush cover and partial resize, let go.
    void release_flush_cover(const pending_operation& operation) noexcept;
    // A finishing operation's directory cover, taken out before the
    // operation is erased, and the references it held let go after.
    [[nodiscard]] static std::optional<directory_cover>
    take_sync_cover(pending_operation& operation) noexcept;
    void release_sync_cover(const std::optional<directory_cover>& cover);
    void collect_unreachable(fake_object_id candidate);
    void
    collect_unreachable_from(seastar::chunked_vector<std::uint64_t> pending);

    fake_file_system_config config_;
    runtime::file_flights flights_;
    canonical_fake_path root_;
    inode_map objects_;
    byte_count retained_capacity_;
    std::uint64_t next_object_id_{2};
    std::uint64_t next_operation_id_{1};
    bool object_ids_exhausted_{false};
    bool operation_ids_exhausted_{false};
    scheduler* scheduler_{nullptr};
    fault_schedule* faults_{nullptr};
    pending_table pending_;
    std::array<std::uint64_t, static_cast<std::size_t>(pending_kind::count)>
      submitted_by_kind_{};
    std::array<std::uint32_t, static_cast<std::size_t>(pending_kind::count)>
      parked_by_kind_{};
    seastar::condition_variable operation_changed_;
    std::array<std::uint64_t, runtime::builtin_fault_points.size()>
      global_occurrences_{};
    std::uint32_t pending_operations_{0};
    std::uint32_t parked_operations_{0};
    std::uint32_t pending_reads_{0};
    std::uint32_t pending_writes_{0};
    byte_count pending_bytes_;
    std::uint64_t pending_path_bytes_{0};
    std::uint64_t retained_path_bytes_{0};
    std::uint32_t open_handles_{0};
    seastar::lw_shared_ptr<seastar::semaphore> cursor_slots_;
    std::uint32_t pending_opens_{0};
    std::uint64_t generation_{1};
    std::uint64_t crash_epoch_{0};
    std::uint64_t next_namespace_sequence_{1};
    // Every committed namespace change, counted with or without a crash
    // policy: a directory sync's cover is ordered by it.
    std::uint64_t namespace_changes_{0};
    // Partial resizes prepared and not yet committed. Their commit cannot
    // copy a cover, so a flush asked for meanwhile copies its own at once.
    std::uint32_t partial_resizes_{0};
    std::map<std::uint64_t, namespace_group> namespace_history_;
    std::uint64_t history_name_bytes_{0};
    std::unique_ptr<crash_state> crash_;
    std::optional<seastar::future<>> crash_task_;
    object_worklist collection_worklist_;
    // Objects with an open reference, with room for every handle reserved
    // when the device is made. Its storage outlives erasure (a chunked set
    // frees a fragment it empties), so retaining a reference never allocates.
    ankerl::unordered_dense::set<std::uint64_t> open_objects_;
    std::uint64_t dirty_head_{0};
    std::vector<std::uint64_t> pending_ids_;
    std::optional<seastar::shared_promise<runtime::result<void>>> stop_done_;
    std::optional<runtime::operation_error> stop_failure_;
    fake_file_system_state state_{fake_file_system_state::open};
    // Set by every crash, and cleared by power_on(); a test of the down
    // state sets and clears it without one. While it is set nothing is
    // submitted but another crash, so what was running when the device
    // crashed changes nothing afterwards.
    bool down_{false};
    // Operations that may have changed the device and have been applied,
    // whatever they returned: between two of them a crash leaves the same
    // device.
    std::uint64_t device_changes_{0};
    pending_operation* effect_operation_{nullptr};
    // A test's view of every native write as it is submitted: the object,
    // where the write begins and its length. Unset, nothing is told.
    seastar::noncopyable_function<void(
      fake_object_id, std::uint64_t, std::size_t) noexcept>
      write_observer_;
    // The same for every native read, as asked.
    seastar::noncopyable_function<void(
      fake_object_id, std::uint64_t, std::size_t) noexcept>
      read_observer_;
};

static_assert(!std::is_move_constructible_v<fake_file_system>);
static_assert(!std::is_move_assignable_v<fake_file_system>);
static_assert(!std::is_copy_constructible_v<fake_file_system>);
static_assert(!std::is_copy_assignable_v<fake_file_system>);
static_assert(runtime::file_system_backend<fake_file_system>);

} // namespace kwaque::simulation

#endif // KWAQUE_SRC_SIMULATION_FAKE_FILE_H_
