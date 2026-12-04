#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/codec/transaction.h"
#include "src/runtime/abort_subscription.h"
#include "src/storage/completion_resources.h"
#include "src/storage/device_latch.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_id_allocator.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_spares.h"
#include "src/storage/wal_child.h"
#include "src/storage/wal_inventory.h"
#include "src/storage/wal_writer_state.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/condition-variable.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/with_scheduling_group.hh>

#include <algorithm>
#include <array>
#include <exception>
#include <limits>
#include <span>
#include <utility>

namespace kwaque::storage {

enum class wal_start_intent : std::uint8_t {
    // The store never activated a WAL: bootstrap() creates the first head.
    known_unactivated,
    // The control pins a head that recovery classified after a restart:
    // activate_recovered() closes it with a successor and never resumes it.
    recovered_head
};
// A zero-written range that reaches as far as a file does.
inline constexpr byte_count wal_whole_file{
  std::numeric_limits<std::uint64_t>::max()};
// The size of a WAL file unless configured otherwise.
inline constexpr byte_count default_wal_file_bytes{128_MiB};
struct wal_writer_config final {
    storage_alignment alignment;
    // Logical bound of every file, and the size of every file that is
    // zero-written whole. A file the checkpoint reclaims is kept as a spare,
    // and a later file is made of it.
    byte_count capacity_bytes{default_wal_file_bytes};
    // Making a file writes zeros this far past its header, capped by the
    // capacity, and makes them durable once: by default to its end, so that
    // it can be written with O_DSYNC from the start. Writes inside the
    // zero-written range overwrite allocated blocks inside the file size, so
    // their durability needs no allocation metadata. The file then ends in
    // zeros past its last frame, which never decode as a frame.
    // Zero disables it.
    byte_count preallocation_bytes{wal_whole_file};
    // Keeps the zero-written range ahead of the reservations: whenever less
    // than this remains past the reserved end, zero-write this much more in
    // the background. Writes past its start wait for it. Nonzero requires
    // preallocation. Zero by default: the whole file is written already.
    byte_count preallocation_extension_bytes{};
    // A gathered write no larger than this, wholly inside the zero-written
    // range, uses a second handle opened for synchronized writes: its
    // completion is durable, so a barrier covering only such writes needs no
    // flush. Larger writes use the ordinary handle and the barrier's flush.
    byte_count synchronous_write_bytes{byte_count{1_MiB}};
    replay_profile profile{replay_profile::v1};
    std::uint32_t maximum_descriptors{64};
    byte_count maximum_pending_bytes{runtime::maximum_file_io_bytes};
    completion_resource_limits completion{};
    wal_child_limits children{};
    // The WAL files the shard keeps, from 2 to the most a shard can hold:
    // its chain from the oldest file not yet removed to the head is never
    // more, and a rotation that would add one past it is refused before
    // anything is allocated, until whoever reclaims the WAL has removed a
    // file. Reclaimed files are kept as spares, all but the head at most,
    // to make later ones of: a file made of a spare needs no zeros written,
    // its blocks being written already. A writer that zero-writes every
    // file whole holds this many on its device from its first start (see
    // hold_files()), so that no rotation allocates.
    std::uint32_t retained_files{default_retained_wal_files};
    // While a file is the head, its successor is made ready: a spare taken,
    // or a fresh file zero-written, its incarnation allocated and its
    // handles open. A rotation then only writes the successor's header,
    // names it and syncs its directory. Without one ready, a rotation makes
    // its successor itself.
    bool prepare_ahead{true};
    // The bytes of the shard's reserve on the device that holds its control
    // record, kept beside its files by a writer that holds them (see
    // hold_files()): one file of this size, zero-written whole and flushed,
    // that whatever publishes there gives up when the device has no room
    // left (see local_control_owner::release_reserve()). Zero keeps none.
    // A multiple of the alignment.
    byte_count control_reserve_bytes{};
};
struct wal_writer_statistics final {
    std::uint64_t accepted_groups{0}, encoded_groups{0}, write_calls{0},
      gathered_groups{0}, flush_calls{0}, rotations{0};
    // Writes durable at completion, and background zero-written extensions.
    std::uint64_t synchronized_writes{0}, extensions{0};
    // Rotations that took a successor made ahead, files made of a spare,
    // and spares made whole to hold the WAL's files.
    std::uint64_t ahead_rotations{0}, spares_taken{0}, spares_made{0};
    // Spares that holding the WAL's files could not make, for want of
    // space, quota or admission: the count stays short of retained_files
    // until a rotation that finds no spare makes a fresh file, or the next
    // start makes them. Of the spares whose making failed, those whose
    // unlink failed as well: each stays in the spares' directory, holding
    // what its making took of the device outside the WAL's count, until the
    // next start takes it in or removes it.
    std::uint64_t spares_unmade{0}, spares_left{0};
    // Starts at which holding the WAL's files could not make the control
    // reserve, for want of space, quota or admission: none is held until
    // the next start makes it.
    std::uint64_t reserve_unmade{0};
};

// A size observation is neither an allocation guarantee nor a complete end.
// The native adapter may extend EOF before a write completes.
struct wal_file_extent final {
    byte_count capacity_bytes;
    runtime::file_position observed_eof;
    wal_writer_positions positions;
};

// One stable, shard-affine owner per control. Providers outlive joined close.
// Bootstrap is explicit: a missing head in a previously activated store is a
// recovery error, never authorization to create a replacement here.
// Written and WAL-durable results are separate from segment durability and ACK.
template<runtime::file_system_backend Backend, typename Owner>
class wal_writer final : public runtime::shard_affine {
    friend class wal_group_commit;
    bool group_commit_active_{false};
    static_assert(local_directory_owner<Owner>);
    // Metadata reservations point into their file owner. Switch slot identity,
    // never move a file that has installed its completion reserve.
    struct file_slot final {
        std::optional<workload_reservation> preparation;
        std::optional<runtime::file_path> path;
        std::optional<local_wal_descriptor> descriptor;
        std::optional<local_wal_head> head;
        std::optional<runtime::file> file;
        std::optional<completion_resources> completion;
        std::optional<local_file_publisher<Backend>> publisher;
        local_publication_outcome header_publication, head_publication;
        // Synchronized-write handle for [zero_begin, zeroed_end); extensions
        // begin at or after issued_end. A flush is needed only after an
        // ordinary write completed since the last flush began.
        std::optional<runtime::file> sync;
        std::uint64_t zero_begin{0}, zeroed_end{0}, issued_end{0};
        std::uint64_t plain_writes{0}, flushed_plain_writes{0};
        // A file made ahead of its header: its incarnation, where its data
        // will start, and the temporary name its body has beside its own
        // until name_body() writes the header and names it. `body`: it is
        // made, with both handles open; `ahead`: by the task that makes it
        // before its rotation.
        std::optional<model::wal_incarnation_id> incarnation;
        runtime::file_position data_start{};
        std::optional<runtime::file_path> temporary;
        bool body{false}, ahead{false};
        // Its header is durable under its own name, whichever way it was
        // made.
        bool named{false};
        bool ancestors_ready{false}, verified{false}, ready{false};
        bool retryable{false}, abandoned{false};
    };
    struct rotation_state final {
        wal_captured_boundary cut;
        local_wal_head old_head;
        byte_count required_bytes;
        codec::limits policy;
        std::optional<wal_durable_receipt> barrier;
        bool old_closed{false};
    };

public:
    using control_type = local_control_owner<Backend, Owner>;
    using allocator_type = local_id_allocator<Backend, Owner>;
    [[nodiscard]] static runtime::result<std::unique_ptr<wal_writer>> make(
      control_type& control,
      allocator_type& ids,
      workload_budget& budget,
      wal_writer_config config,
      wal_start_intent intent) {
        control.assert_current();
        if (
          &ids.control_ != &control || ids.closing_ || ids.closed_
          || (intent != wal_start_intent::known_unactivated
              && intent != wal_start_intent::recovered_head)
          || config.maximum_descriptors == 0
          || config.maximum_descriptors > runtime::maximum_queued_file_writes
          || config.maximum_pending_bytes.value() == 0
          || config.maximum_pending_bytes > runtime::maximum_file_io_bytes
          || config.capacity_bytes <= config.alignment.bytes()
          || config.capacity_bytes.value() % config.alignment.bytes().value()
               != 0
          || config.preallocation_extension_bytes > config.capacity_bytes
          || (config.preallocation_extension_bytes.value() != 0
              && config.preallocation_bytes.value() == 0)
          || config.synchronous_write_bytes > runtime::maximum_file_io_bytes
          || config.retained_files < minimum_retained_wal_files
          || config.retained_files > maximum_retained_wal_files
          || config.control_reserve_bytes.value()
                 % config.alignment.bytes().value()
               != 0)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        if (
          auto profile = parse_replay_profile(
            static_cast<std::uint16_t>(config.profile));
          !profile)
            return runtime::failure(
              detail::path_error(
                profile.error() == errc::unsupported_format
                  ? errc::unsupported_format
                  : errc::invalid_argument));
        auto current = control.snapshot();
        if (!current) return runtime::failure(current.error());
        if (
          intent == wal_start_intent::known_unactivated
            ? current->fields.wal_head || current->fields.checkpoint
            : !current->fields.wal_head)
            return runtime::failure(detail::path_error(errc::wrong_context));
        if (control.wal_writer_active_)
            return runtime::failure(detail::path_error(errc::already_exists));
        if (!config.children.charge)
            config.children.charge = control.limits_.charge;
        // Reject configuration before registering an owner or allowing any
        // durable bootstrap effect. Submission relies on these bounded sums.
        if (auto valid = config.children.validate(); !valid)
            return runtime::failure(valid.error());
        if (
          config.children.execution_bytes
          < detail::wal_write_descriptor::minimum_execution_bytes)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        if (auto valid = config.completion.validate(); !valid)
            return runtime::failure(valid.error());
        // Object/path storage and retained lifecycle frames. Per-operation
        // codec, publication, alias and native completion costs are separate.
        auto instance = budget.allocation_charge(
          byte_count{sizeof(wal_writer)});
        auto path = budget.allocation_charge(
          byte_count{runtime::maximum_file_path_bytes + 1});
        auto token = budget.allocation_charge(
          byte_count{sizeof(wal_captured_boundary::lifetime) + 64});
        // The write queue's one emptied chunk kept for reuse.
        auto chunk = budget.allocation_charge(
          byte_count{16 * sizeof(detail::wal_write_descriptor::pointer) + 64});
        // The largest chargeable chunk. Install this bound on each file
        // before activation; reserving a smaller amount alone would not bound
        // native staging.
        const auto chargeable = largest_chargeable(
          budget, config.alignment.bytes());
        const auto write_allocation = chargeable.value_or(
          config.alignment.bytes());
        auto staging = chargeable ? budget.allocation_charge(write_allocation)
                                  : runtime::result<byte_count>{
                                      runtime::failure(chargeable.error())};
        auto gather = budget.allocation_charge(
          byte_count{
            bytes::max_buffer_fragments
            * bytes::fragmented_buffer::fragment_descriptor_size()});
        if (!instance) return runtime::failure(instance.error());
        if (!path) return runtime::failure(path.error());
        if (!token) return runtime::failure(token.error());
        if (!chunk) return runtime::failure(chunk.error());
        if (!staging) return runtime::failure(staging.error());
        if (!gather) return runtime::failure(gather.error());
        // A zero-written file also owns a synchronized-write handle with its
        // own staging window, and the retained zero chunk and its lists. The
        // chunk uses the same qualified size as staging; writes repeat it.
        const std::uint64_t handles = config.preallocation_bytes.value() != 0
                                        ? 2
                                        : 1;
        std::uint64_t zero = 0;
        if (handles == 2) {
            auto lists = budget.allocation_charge(
              byte_count{
                2 * detail::zero_write_chunks
                * bytes::fragmented_buffer::fragment_descriptor_size()});
            if (!lists) return runtime::failure(lists.error());
            zero = staging->value() + lists->value();
        }
        // What a write stages is the group's that issues it, and what a zero
        // write stages is the zeroing's: the owner holds neither.
        auto held = budget.try_reserve(
          byte_count{
            instance->value() + path->value() + chunk->value() + 64_KiB
            + gather->value() + zero});
        if (!held) return runtime::failure(held.error());
        auto token_held = budget.try_reserve(*token);
        if (!token_held) return runtime::failure(token_held.error());
        auto lifetime
          = seastar::make_lw_shared<wal_captured_boundary::lifetime>(
            std::move(*token_held));
        auto value = std::unique_ptr<wal_writer>{new wal_writer(
          control,
          ids,
          budget,
          std::move(config),
          write_allocation,
          std::move(*held),
          std::move(lifetime))};
        value->intent_ = intent;
        control.wal_writer_active_ = true;
        return value;
    }
    wal_writer(const wal_writer&) = delete;
    wal_writer& operator=(const wal_writer&) = delete;
    ~wal_writer() {
        assert_current();
        KWAQUE_INVARIANT(
          invariant_id{"KQ-WAL-DRAINED"},
          closed_ && inflight_.empty() && !rotation_ && !group_commit_active_,
          "WAL owner destroyed before joined close");
    }

    // One attempt. Failures retain publication disposition and namespace debt
    // on this owner until close/destruction. Do not retry a partially started
    // bootstrap or activate an existing tail through this entry point.
    [[nodiscard]] seastar::future<runtime::result<void>>
    bootstrap(codec::cooperative_work& admission) {
        assert_current();
        if (intent_ != wal_start_intent::known_unactivated)
            return reject(errc::invalid_argument);
        if (started_ || admission_stopped_ || closing_ || closed_)
            return reject(errc::closed);
        if (auto ready = admission.poll(); !ready)
            return reject(ready.error().code());
        return bootstrap_owned(admission.policy(), operations_.hold());
    }
    // Activates a successor of the recovered head the control pins, never
    // resuming the head. The head is opened read-only and flushed once while
    // the successor, naming `content_end`, the head's classified content end,
    // as its predecessor cursor, is prepared; the control pins the successor
    // as the head only after both, so the head's surviving bytes seed it only
    // after that fresh barrier. Bytes after the content end stay in the old
    // file as slack, never written or truncated. One attempt, as for
    // bootstrap(): a failure is latched and never retried here.
    // `chain` names the files of the chain the restart found still there,
    // oldest first and the recovered head last: what the shard holds besides
    // the successor. The successor is activated whatever the configured
    // limit, which then holds the next rotation; but a chain that leaves no
    // room for one more file among the most a shard can hold is refused, so
    // repeated restarts under something that pins the WAL cannot add files
    // without bound.
    [[nodiscard]] seastar::future<runtime::result<void>> activate_recovered(
      local_wal_cursor content_end,
      const retained_wal& chain,
      codec::cooperative_work& admission) {
        assert_current();
        if (
          intent_ != wal_start_intent::recovered_head || chain.empty()
          || *chain.newest() != content_end.incarnation())
            return reject(errc::invalid_argument);
        if (started_ || admission_stopped_ || closing_ || closed_)
            return reject(errc::closed);
        if (chain.full()) return reject(errc::resource_exhausted);
        if (auto ready = admission.poll(); !ready)
            return reject(ready.error().code());
        retained_ = chain;
        return activate_owned(
          content_end, admission.policy(), operations_.hold());
    }
    // Bind before admission starts. Early environment stop only closes input
    // and wakes the existing dispatcher; accepted work owns independent abort
    // state and the file's checked completion path.
    [[nodiscard]] runtime::result<void>
    bind_shutdown(seastar::abort_source& source) {
        assert_current();
        if (
          shutdown_bound_ || started_ || admission_stopped_ || closing_
          || closed_)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        shutdown_bound_ = true;
        if (source.abort_requested()) {
            request_stop();
            return {};
        }
        shutdown_subscription_ = runtime::subscribe(
          source, [this](const std::optional<std::exception_ptr>&) noexcept {
              request_stop();
          });
        if (!shutdown_subscription_ && source.abort_requested()) request_stop();
        return {};
    }
    void request_stop() noexcept {
        assert_current();
        admission_stopped_ = true;
        dispatcher_stopping_ = true;
        changed_.broadcast();
    }
    [[nodiscard]] bool admission_stopped() const noexcept {
        assert_current();
        return admission_stopped_;
    }
    [[nodiscard]] runtime::result<wal_writer_positions> positions() const {
        assert_current();
        if (!active_ || first_.failed() || closing_ || closed_)
            return runtime::failure(detail::path_error(errc::closed));
        auto control = control_.snapshot();
        if (!control || control->fields.wal_head != current_file().head)
            return runtime::failure(detail::path_error(errc::wrong_context));
        return *positions_;
    }
    [[nodiscard]] runtime::result<wal_captured_boundary> capture() const {
        auto current = positions();
        if (!current) return runtime::failure(current.error());
        return wal_captured_boundary{
          lifetime_, current->owner, current->reserved, reserved_members_};
    }
    [[nodiscard]] runtime::result<void>
    validate_capture(const wal_captured_boundary& cut) const {
        auto current = positions();
        if (!current) return runtime::failure(current.error());
        if (
          cut.token_ != lifetime_ || cut.owner_ != current->owner
          || cut.cursor_.incarnation() != current->reserved.incarnation()
          || cut.cursor_.position() < current_file().descriptor->data_start
          || cut.cursor_.position() > current->reserved.position()
          || cut.members_ > reserved_members_
          || ((cut.members_ == 0) != (cut.cursor_.position() == current_file().descriptor->data_start)))
            return runtime::failure(detail::path_error(errc::wrong_context));
        return {};
    }
    // Observation of installed facts, including after failure/close. This does
    // not authorize admission or create a captured boundary.
    [[nodiscard]] std::optional<wal_writer_positions>
    progress() const noexcept {
        assert_current();
        return positions_;
    }
    [[nodiscard]] wal_writer_statistics statistics() const noexcept {
        assert_current();
        return statistics_;
    }
    // The limits children are prepared under, and the replay profile their
    // expectations must name, for callers that prepare before submission.
    [[nodiscard]] const wal_child_limits& child_limits() const& noexcept {
        assert_current();
        return config_.children;
    }
    const wal_child_limits& child_limits() const&& = delete;
    [[nodiscard]] replay_profile profile() const noexcept {
        assert_current();
        return config_.profile;
    }
    [[nodiscard]] const local_publication_outcome&
    header_publication() const& noexcept {
        assert_current();
        return current_file().header_publication;
    }
    [[nodiscard]] const local_publication_outcome&
    head_publication() const& noexcept {
        assert_current();
        return current_file().head_publication;
    }
    [[nodiscard]] std::optional<local_wal_head> prepared_head() const noexcept {
        assert_current();
        return current_file().head;
    }
    // The budget that funds this owner.
    [[nodiscard]] const workload_budget& budget() const noexcept {
        assert_current();
        return budget_;
    }
    // Whether what `other` admits can keep this owner from admitting what it
    // needs: its own budget's admissions, and its control's, against which
    // each control update it makes is admitted (a successor named as the
    // head, a block of WAL ids).
    [[nodiscard]] bool
    shares_admission_with(const workload_budget& other) const noexcept {
        assert_current();
        return budget_.shares_admission_with(other)
               || control_.budget().shares_admission_with(other);
    }
    // What one member adds to the group admissions that hold `child`,
    // bounded over any group: its PREPARE's staging with the most padding
    // that may end it, its entry in the group and its descriptors, and the
    // write staging of its PREPARE, each counted twice, since a list of n
    // entries is charged at most twice their sum; and the decode allowance
    // when it decodes under `policy`.
    [[nodiscard]] runtime::result<byte_count> member_charge(
      const encoded_assigned_batch& child, const codec::limits& policy) const {
        assert_current();
        const byte_count most_padding{config_.alignment.bytes().value() - 1U};
        const auto memory = detail::wal_prepare_memory(
          child, most_padding, policy, config_.children.charge);
        if (!memory) return runtime::failure(memory.error());
        const auto staging = write_staging(
          codec::envelope_prefix_bytes + wal_prepare_fixed_bytes.value()
          + child.bytes().size().value() + most_padding.value());
        if (!staging) return runtime::failure(staging.error());
        const auto entry = budget_.allocation_charge(
          byte_count{sizeof(detail::wal_group_member)});
        const auto descriptors = budget_.allocation_charge(
          byte_count{
            memory->fragments.value()
            * bytes::fragmented_buffer::fragment_descriptor_size()});
        if (!entry) return runtime::failure(entry.error());
        if (!descriptors) return runtime::failure(descriptors.error());
        return byte_count{
          2
            * (memory->additional.value() + staging->value() + entry->value()
               + descriptors->value())
          + (child.needs_decode(policy)
               ? config_.children.working_bytes.value()
               : 0)};
    }
    // What a group admission reserves whatever it holds: its execution
    // allowance, its assembly's and its node's reservations, and the
    // group of its offer, in four reservations.
    [[nodiscard]] runtime::result<byte_count> group_charge() const {
        assert_current();
        const auto execution = budget_.reservation_charge(
          config_.children.execution_bytes);
        const auto assembly = budget_.reservation_charge(byte_count{});
        const auto node = detail::wal_write_descriptor::charge(
          budget_, config_.children.execution_bytes);
        if (!node) return runtime::failure(node.error());
        const auto descriptor = budget_.reservation_charge(*node);
        const auto members = budget_.allocation_charge(
          byte_count{sizeof(detail::wal_group_member)});
        const auto outer = budget_.allocation_charge(byte_count{64});
        const auto object = budget_.allocation_charge(
          byte_count{sizeof(wal_group) + 64});
        if (!execution) return runtime::failure(execution.error());
        if (!assembly) return runtime::failure(assembly.error());
        if (!descriptor) return runtime::failure(descriptor.error());
        if (!members) return runtime::failure(members.error());
        if (!outer) return runtime::failure(outer.error());
        if (!object) return runtime::failure(object.error());
        const auto group = budget_.reservation_charge(
          byte_count{members->value() + outer->value() + object->value()});
        if (!group) return runtime::failure(group.error());
        return byte_count{
          execution->value() + assembly->value() + descriptor->value()
          + group->value()};
    }
    // The reservations group_charge() counts.
    static constexpr std::uint32_t group_reservations = 4;
    // Whether this owner continues a recovered head: the shard restarted.
    [[nodiscard]] bool recovered() const noexcept {
        assert_current();
        return intent_ == wal_start_intent::recovered_head;
    }
    [[nodiscard]] const runtime::first_failure& failure() const& noexcept {
        assert_current();
        return first_;
    }
    // Joined close must precede handing the namespace to recovery. This is
    // only a selected control snapshot; file EOF/known write facts cannot grant
    // resumed append permission. A fenced control needs independent reload.
    [[nodiscard]] runtime::result<wal_inventory_snapshot>
    inventory_snapshot() const {
        assert_current();
        if (!closed_)
            return runtime::failure(detail::path_error(errc::queue_full));
        auto control = control_.snapshot();
        if (!control) return runtime::failure(control.error());
        return wal_inventory_snapshot{
          control_.spec_.shard_owner(control_.shard_).value(), *control};
    }

    // Inspect visible extent independently of the complete write/durable ends.
    // A concurrent native write may change size; this observation grants no
    // append, recovery or truncation authority.
    [[nodiscard]] seastar::future<runtime::result<wal_file_extent>>
    inspect_extent() {
        auto before = positions();
        if (!before) co_return runtime::failure(before.error());
        if (rotation_ || preflight_busy_)
            co_return runtime::failure(detail::path_error(errc::queue_full));
        auto holder = operations_.hold();
        preflight_busy_ = true;
        auto idle = seastar::defer(
          [this] noexcept { preflight_busy_ = false; });
        auto eof = co_await current_file().file->size();
        if (!eof) co_return runtime::failure(eof.error());
        auto after = positions();
        if (!after) co_return runtime::failure(after.error());
        co_return wal_file_extent{
          current_file().descriptor->capacity_bytes,
          runtime::file_position{*eof},
          *after};
    }

    [[nodiscard]] bool rotation_pending() const noexcept {
        assert_current();
        return rotation_.has_value();
    }
    // The WAL files the shard holds, the head included, and the most it may.
    // A successor prepared for a rotation still pending is not one of them
    // until it is the head.
    [[nodiscard]] wal_retention retention() const noexcept {
        assert_current();
        return {retained_.files(), config_.retained_files};
    }
    // Their names, oldest first.
    [[nodiscard]] const retained_wal& retained() const& noexcept {
        assert_current();
        return retained_;
    }
    const retained_wal& retained() const&& = delete;
    // Whoever reclaims the WAL removed the oldest of those files. The head
    // is never removed, so this never takes the last name.
    void release_oldest() noexcept {
        assert_current();
        retained_.drop_oldest();
    }
    // The files kept to be made into later ones: whoever reclaims the WAL
    // moves a file in through them (reclaim_wal_prefix), and a restart
    // takes in what their directory holds (remove_wal_below).
    [[nodiscard]] local_spares<Backend, model::wal_incarnation_id>&
    spares() noexcept {
        assert_current();
        return spares_;
    }
    // The device its files are on, which holds the control record.
    [[nodiscard]] device_store_id device() const noexcept {
        assert_current();
        return control_.spec_.owner.device();
    }
    // The latch of device() it shares with every owner there (device_latch):
    // from here every write-side step on its files, spares and directories
    // that fails the device is kept there in the step that met it
    // (latched()), and a receipt or a publication that would come after any
    // owner kept one fails this writer with it instead. Without one it keeps
    // its failures to itself.
    void share_device_latch(device_latch_ptr latch) noexcept {
        assert_current();
        spares_.share_device_latch(latch);
        latch_ = std::move(latch);
    }
    // Whether every file is zero-written to its capacity when it is made:
    // the WAL then holds its files' space on its device, retained_files of
    // them from its first start (see hold_files()).
    [[nodiscard]] bool holds_files() const noexcept {
        assert_current();
        return config_.preallocation_bytes >= config_.capacity_bytes
               && config_.preallocation_extension_bytes.value() == 0;
    }
    // Makes or removes spares so that the WAL's files on its device, its
    // chain, a successor made ahead and its spares, number retained_files,
    // when the writer holds its files: its bootstrap calls this once the
    // control record pins the first head, and a restart once its WAL has
    // taken in what its directories hold and its successor is made. A spare
    // is made in place as a fresh file of the capacity, zero-written and
    // flushed, under the name of an incarnation allocated for it that no
    // WAL file takes, and the spare directory is synced once after them.
    // Spares beyond the count are removed, oldest first, with no directory
    // sync. A spare whose making fails is unlinked. One refused in a way
    // that comes back by itself (unmade(): space or quota that ran out, or
    // admission) is counted (statistics().spares_unmade; one whose unlink
    // failed too, spares_left), and none more is made: the count stays
    // short until a rotation that finds no spare makes a fresh file, or the
    // next start makes it. Any other failure fails this, as a failed
    // removal or directory sync does: its device's (fails_device()), and
    // the device cannot make the file the WAL will need next; or one no
    // wait returns, descriptors exhausted among them, which is no shortfall
    // of space and is answered as itself.
    [[nodiscard]] seastar::future<runtime::result<void>>
    hold_files(codec::cooperative_work& work) {
        assert_current();
        return hold(
          retained_.files() + (successor_file().body ? 1U : 0U), work);
    }
    // Waits until the successor being made ahead, if one is, is made or
    // given up: true when one is ready for the next rotation.
    [[nodiscard]] seastar::future<bool> successor_made() {
        assert_current();
        co_await join_ahead();
        co_return successor_file().body;
    }
    // Starts making the head's successor ahead, when the configuration asks
    // for it and none is made or being made. A bootstrap starts it itself.
    // After a restart it is started once the restart has taken in what the
    // WAL's directories hold, so that nothing the restart moves or removes
    // is a file being made here.
    void prepare_successor() noexcept {
        assert_current();
        if (
          !config_.prepare_ahead || ahead_ || rotation_ || !active_
          || admission_stopped_ || closing_ || closed_ || first_.failed())
            return;
        const auto& next = successor_file();
        if (next.body || next.ready || next.file || next.preparation) return;
        // A WAL that holds its files makes none past them: with no spare and
        // its chain at the count, no rotation may come before a reclaim
        // gives one back, and that rotation takes it.
        if (
          holds_files() && spares_.size() == 0
          && retained_.files() >= config_.retained_files)
            return;
        try {
            ahead_.emplace(
              seastar::with_scheduling_group(
                budget_.scheduling_group(),
                [this]() noexcept -> seastar::future<> {
                    try {
                        return make_ahead();
                    } catch (...) {
                        // No frame for it: the next rotation makes its
                        // successor itself.
                        return seastar::make_ready_future<>();
                    }
                }));
        } catch (...) {
        }
    }
    [[nodiscard]] std::optional<local_wal_head>
    successor_head() const noexcept {
        assert_current();
        return successor_file().head;
    }
    [[nodiscard]] const local_publication_outcome&
    successor_header_publication() const& noexcept {
        assert_current();
        return successor_file().header_publication;
    }
    [[nodiscard]] const local_publication_outcome&
    rotation_publication() const& noexcept {
        assert_current();
        return successor_file().head_publication;
    }

    // Freeze the exact final group boundary. No next group is accepted here.
    // required_bytes is its aligned encoded size; an impossible or empty-file
    // rotation rejects before ID allocation. Only proven untouched pressure
    // permits another attempt with the same cut/size and one retained
    // successor.
    [[nodiscard]] seastar::future<runtime::result<void>> rotate(
      wal_captured_boundary cut,
      byte_count required_bytes,
      codec::cooperative_work& admission) {
        assert_current();
        if (group_commit_active_) return reject(errc::queue_full);
        return rotate_checked(std::move(cut), required_bytes, admission);
    }

private:
    seastar::future<runtime::result<void>> rotate_checked(
      wal_captured_boundary cut,
      byte_count required_bytes,
      codec::cooperative_work& admission) {
        assert_current();
        if (admission_stopped_) return reject(errc::closed);
        if (auto valid = validate_capture(cut); !valid)
            return seastar::make_ready_future<runtime::result<void>>(
              runtime::failure(valid.error()));
        if (rotation_busy_ || barrier_busy_ || preflight_busy_)
            return reject(errc::queue_full);
        if (
          cut.cursor_ != positions_->reserved
          || cut.members_ != reserved_members_
          || (rotation_ && (rotation_->cut.cursor_ != cut.cursor_ || rotation_->required_bytes != required_bytes)))
            return reject(errc::wrong_context);
        if (auto ready = admission.poll(); !ready)
            return reject(ready.error().code());
        const auto layout = local_metadata_layout(
          local_metadata_kind::wal_descriptor,
          byte_count{68},
          byte_count{codec::envelope_prefix_bytes},
          config_.alignment,
          admission.policy());
        if (!layout)
            return reject(
              codec::detail::allocation_cost_error(layout.error(), {}, 0)
                .code());
        const auto end = layout->encoded_bytes().checked_add(required_bytes);
        if (
          required_bytes.value() == 0
          || required_bytes.value() % config_.alignment.bytes().value() != 0
          || reserved_members_ == 0)
            return reject(errc::invalid_argument);
        if (
          !end || *end > config_.capacity_bytes
          || required_bytes > config_.maximum_pending_bytes)
            return reject(errc::resource_exhausted);
        // A new file at the retained limit. A rotation already pending owns
        // its successor and finishes.
        if (!rotation_ && retention().full())
            return reject(errc::resource_exhausted);
        return rotate_owned(
          std::move(cut),
          required_bytes,
          admission.policy(),
          operations_.hold());
    }

public:
    // One nonwaiting preflight entrance. Consumes an entered offer, including
    // rejection; there is no reserved-cursor effect. The caller joins this
    // future or close before destroying the writer/work object.
    [[nodiscard]] seastar::future<runtime::result<wal_prepared_children>>
    prepare(
      admitted_wal_batch&& source,
      wal_child_expectation expected,
      codec::cooperative_work& work) {
        auto input = std::move(source);
        assert_current();
        if (admission_stopped_)
            co_return runtime::failure(detail::path_error(errc::closed));
        auto before = positions();
        if (!before) co_return runtime::failure(before.error());
        if (preflight_busy_ || rotation_)
            co_return runtime::failure(detail::path_error(errc::queue_full));
        if (
          auto valid = validate_wal_child_context(
            input.batch().info(), expected);
          !valid)
            co_return runtime::failure(
              detail::path_error(valid.error().code()));
        if (
          expected.target.segment().cluster() != before->owner.cluster()
          || expected.profile != config_.profile)
            co_return runtime::failure(detail::path_error(errc::wrong_context));
        auto holder = operations_.hold();
        preflight_busy_ = true;
        auto idle = seastar::defer(
          [this] noexcept { preflight_busy_ = false; });
        auto prepared = co_await prepare_wal_children(
          std::move(input),
          std::move(expected),
          budget_,
          config_.children,
          work);
        if (!prepared) co_return runtime::failure(prepared.error());
        auto after = positions();
        auto control = control_.snapshot();
        if (
          admission_stopped_ || !after || !control
          || control->fields.wal_head != current_file().head
          || after->reserved != before->reserved) {
            co_await work.drain_inline(
              work.byte_quantum(), work.item_quantum());
            co_return runtime::failure(detail::path_error(errc::closed));
        }
        if (auto ready = work.poll(); !ready) {
            co_await work.drain_inline(
              work.byte_quantum(), work.item_quantum());
            co_return runtime::failure(
              detail::path_error(ready.error().code()));
        }
        co_return std::move(*prepared);
    }

    // Consume before the first await, including entered rejection. A returned
    // error means no WAL coordinates were accepted. A returned ticket always
    // denotes accepted coordinates, even if encoding/I/O already failed; its
    // independent observer carries that failure. Dropping it cannot cancel I/O.
    // Direct submission consumes and rejects with queue_full while a
    // group-commit coordinator is registered.
    [[nodiscard]] seastar::future<runtime::result<wal_submission>> submit(
      wal_group&& offered,
      codec::cooperative_work& admission,
      wal_submission_limits limits = {}) {
        assert_current();
        if (group_commit_active_) {
            std::optional<wal_group> consumed{
              std::in_place, std::move(offered)};
            return seastar::make_ready_future<runtime::result<wal_submission>>(
              runtime::failure(detail::path_error(errc::queue_full)));
        }
        return submit_entered(std::move(offered), admission, limits);
    }

    // Measures a later submission of exactly these members from the current
    // reserved end, with the same checks the submission applies before its
    // awaited validation. Nothing is reserved or accepted.
    [[nodiscard]] runtime::result<wal_admission_measure> measure_submission(
      std::span<const wal_admission_member> members,
      const codec::limits& policy,
      wal_submission_limits limits = {}) const {
        auto measured = measure_group(members, policy, limits);
        if (!measured) return runtime::failure(measured.error());
        return measured->measure;
    }

private:
    // The bounds a submitted group accumulates member by member.
    struct group_bounds final {
        byte_count input, additional, retained;
        std::size_t fragments{0};
        [[nodiscard]] runtime::result<void> add(
          const detail::wal_member_memory& memory,
          const codec::limits& policy) {
            auto next_input = input.checked_add(memory.input);
            auto next_additional = additional.checked_add(memory.additional);
            auto next_retained = retained.checked_add(memory.retained);
            if (!next_input || !next_additional || !next_retained)
                return runtime::failure(detail::path_error(errc::out_of_range));
            input = *next_input;
            additional = *next_additional;
            retained = *next_retained;
            fragments += static_cast<std::size_t>(memory.fragments.value());
            if (
              fragments > bytes::max_buffer_fragments
              || fragments > policy.config().max_buffer_fragments.value()
              || retained > runtime::maximum_file_io_bytes)
                return runtime::failure(
                  detail::path_error(errc::resource_exhausted));
            return {};
        }
    };
    // A group's members folded from its start: their bounds, the costliest
    // padding any of them would add as the one that ends the group's write,
    // where the last ends, and whether a member already made it too large.
    struct group_fold final {
        group_fold() noexcept = default;
        explicit group_fold(runtime::file_position at) noexcept
          : end(at) {}
        group_bounds bounds;
        detail::wal_member_memory padding{};
        runtime::file_position end;
        bool too_large{false};
    };

public:
    // What measure_submission() of a set's members has folded so far: kept
    // by the caller beside the set, so that a set that grows one member at
    // a time is measured one member at a time (measure_joined()).
    class set_measure final {
        friend class wal_writer;
        std::optional<local_wal_cursor> start;
        std::size_t members{0};
        const encoded_assigned_batch* last{nullptr};
        group_fold fold;
    };
    // measure_submission() of `members`, the set `kept` was folded for and
    // one member more, measuring only that member when `kept` holds the
    // others from the current reserved end, and all of them otherwise; and
    // the fold of all of them, which the caller keeps as the set's when the
    // member joins it. The answer is measure_submission()'s.
    [[nodiscard]] runtime::result<std::pair<wal_admission_measure, set_measure>>
    measure_joined(
      const set_measure& kept,
      std::span<const wal_admission_member> members,
      const codec::limits& policy,
      wal_submission_limits limits = {}) const {
        auto before = positions();
        if (!before) return runtime::failure(before.error());
        const bool held = kept.start && *kept.start == before->reserved
                          && members.size() == kept.members + 1
                          && members.size() >= 2
                          && members[members.size() - 2].child == kept.last;
        set_measure next;
        next.start = before->reserved;
        next.fold = held ? kept.fold : group_fold{before->reserved.position()};
        auto measured = measure_group(
          held ? members.last(1) : members,
          policy,
          limits,
          next.fold,
          members.size());
        if (!measured) return runtime::failure(measured.error());
        next.members = members.size();
        next.last = members.empty() ? nullptr : members.back().child;
        return std::pair{measured->measure, next};
    }

private:
    struct member_cost final {
        aligned_envelope_layout layout;
        detail::wal_member_memory memory;
    };
    // One member at end: complete layout, owner context and live memory. The
    // submission repeats this with final targets before accepting. Members
    // lie back to back from the group's aligned start, and only the last,
    // which ends the group's write, pads to the next boundary.
    [[nodiscard]] runtime::result<member_cost> measure_member(
      const encoded_assigned_batch& child,
      const wal_prepare_expectation& reserved,
      envelope_placement placement,
      const codec::limits& policy,
      const local_store_context& owner) const {
        auto layout = preflight_wal_prepare(
          child,
          reserved,
          placement,
          policy,
          {config_.maximum_pending_bytes, config_.maximum_pending_bytes},
          {reserved.wal.position().value()});
        if (!layout)
            return runtime::failure(detail::path_error(layout.error().code()));
        if (
          reserved.target.segment().cluster() != owner.cluster()
          || reserved.profile != config_.profile)
            return runtime::failure(detail::path_error(errc::wrong_context));
        auto memory = detail::wal_prepare_memory(
          child, layout->padding_bytes(), policy, config_.children.charge);
        if (!memory) return runtime::failure(memory.error());
        return member_cost{*layout, *memory};
    }
    static wal_prepare_expectation reserve_member(
      const wal_child_expectation& e,
      local_wal_cursor cursor,
      storage_alignment alignment,
      runtime::file_position data_start,
      runtime::file_position at) {
        return {
          wal_write_context::make(cursor.incarnation(), alignment, at).value(),
          data_start,
          e.target,
          e.target_data_start,
          e.routing_epoch,
          e.batch,
          e.profile,
          e.target_profile};
    }
    struct group_measure final {
        wal_admission_measure measure;
        group_bounds bounds;
    };
    runtime::result<group_measure> measure_group(
      std::span<const wal_admission_member> members,
      const codec::limits& policy,
      wal_submission_limits limits) const {
        auto before = positions();
        if (!before) return runtime::failure(before.error());
        group_fold fold{before->reserved.position()};
        return measure_group(members, policy, limits, fold, members.size());
    }
    // Folds `members` into `fold`, which holds the group's members before
    // them, and measures the group of `count` members it then holds: one
    // pass over the members it is handed, whatever the group held before.
    runtime::result<group_measure> measure_group(
      std::span<const wal_admission_member> members,
      const codec::limits& policy,
      wal_submission_limits limits,
      group_fold& fold,
      std::size_t count) const {
        auto before = positions();
        if (!before) return runtime::failure(before.error());
        if (
          count == 0 || limits.members == 0
          || limits.members > maximum_wal_group_members
          || limits.encoded_bytes.value() == 0
          || limits.encoded_bytes > runtime::maximum_file_io_bytes)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        group_measure output;
        if (count > limits.members) return output;
        // A submission may hold fewer of these members, when some of their
        // segments do not freeze, and then another member ends its write.
        // So each is checked as one that may end it, and the bounds keep
        // room for the costliest padding any of them would add there. The
        // extent of fewer members is never longer.
        const auto ending = max_child_bytes(
          byte_count{codec::envelope_prefix_bytes},
          wal_prepare_fixed_bytes,
          envelope_placement::ends_span,
          config_.alignment,
          policy,
          {config_.maximum_pending_bytes, config_.maximum_pending_bytes});
        if (!ending)
            return runtime::failure(
              detail::path_error(
                codec::detail::allocation_cost_error(ending.error(), {}, 0)
                  .code()));
        const byte_count most_padding{config_.alignment.bytes().value() - 1U};
        const auto more = [](byte_count padded, byte_count bare) {
            return padded.checked_sub(bare).value_or(byte_count{});
        };
        const auto start = before->reserved.position();
        for (const auto& member : members) {
            if (fold.too_large) break;
            if (!member.child || !member.expected)
                return runtime::failure(
                  detail::path_error(errc::invalid_argument));
            auto cost = measure_member(
              *member.child,
              reserve_member(
                *member.expected,
                before->reserved,
                config_.alignment,
                current_file().descriptor->data_start,
                fold.end),
              envelope_placement::continues,
              policy,
              before->owner);
            if (!cost) return runtime::failure(cost.error());
            if (member.child->bytes().size() > *ending)
                return runtime::failure(
                  detail::path_error(errc::resource_exhausted));
            auto padded = detail::wal_prepare_memory(
              *member.child, most_padding, policy, config_.children.charge);
            if (!padded) return runtime::failure(padded.error());
            fold.padding.additional = std::max(
              fold.padding.additional,
              more(padded->additional, cost->memory.additional));
            fold.padding.retained = std::max(
              fold.padding.retained,
              more(padded->retained, cost->memory.retained));
            fold.padding.fragments = std::max(
              fold.padding.fragments,
              item_count{
                padded->fragments.value() - cost->memory.fragments.value()});
            if (!fold.bounds.add(cost->memory, policy)) {
                fold.too_large = true;
                break;
            }
            fold.end = cost->layout.at(fold.end)->end();
        }
        if (fold.too_large) return output;
        output.bounds = fold.bounds;
        // The last member pads the write to the next boundary.
        auto end = fold.end;
        const auto pad = end_padding(end, byte_count{}, config_.alignment);
        if (!pad)
            return runtime::failure(detail::path_error(errc::out_of_range));
        end = runtime::file_position{end.value() + pad->value()};
        if (!output.bounds.add(fold.padding, policy)) return output;
        const auto extent = model::file_byte_span::make(start, end).value();
        output.measure.encoded_bytes = extent.size();
        if (
          extent.size() > config_.maximum_pending_bytes
          || extent.size() > limits.encoded_bytes
          || count > UINT64_MAX - reserved_members_)
            return output;
        if (end.value() <= config_.capacity_bytes.value()) {
            output.measure.decision = wal_admission_decision::fits;
            return output;
        }
        // The same fresh-file check rotation applies before allocating an ID.
        const auto header = local_metadata_layout(
          local_metadata_kind::wal_descriptor,
          byte_count{68},
          byte_count{codec::envelope_prefix_bytes},
          config_.alignment,
          policy);
        if (!header)
            return runtime::failure(
              detail::path_error(
                codec::detail::allocation_cost_error(header.error(), {}, 0)
                  .code()));
        const auto fresh = header->encoded_bytes().checked_add(extent.size());
        if (fresh && *fresh <= config_.capacity_bytes && reserved_members_ != 0)
            output.measure.decision = wal_admission_decision::rotate_required;
        return output;
    }

    // Reserves what the submission of a measured group would reserve after
    // its awaits, in one synchronous step. Only ordinary pressure (queue_full)
    // or a changed owner can reject it; neither leaves any effect.
    runtime::result<wal_admission_outcome> admit_entered(
      std::span<const wal_admission_member> members,
      const codec::limits& policy,
      wal_submission_limits limits) {
        assert_current();
        if (admission_stopped_ || closing_ || closed_)
            return runtime::failure(detail::path_error(errc::closed));
        if (rotation_ || preflight_busy_)
            return runtime::failure(detail::path_error(errc::queue_full));
        auto measured = measure_group(members, policy, limits);
        if (!measured) return runtime::failure(measured.error());
        wal_admission_outcome output{measured->measure, std::nullopt};
        if (output.measure.decision != wal_admission_decision::fits)
            return output;
        const auto extent = output.measure.encoded_bytes;
        const auto queued = inflight_.bytes().checked_add(extent);
        const auto kept = inflight_.retained_bytes().checked_add(
          measured->bounds.retained);
        if (
          inflight_.size() >= config_.maximum_descriptors || !queued
          || *queued > config_.maximum_pending_bytes || !kept
          || *kept > config_.maximum_pending_bytes)
            return runtime::failure(detail::path_error(errc::queue_full));
        // A decode allowance only when a member decodes under the policy:
        // children validated under limits no looser reuse that validation.
        const bool decodes = std::ranges::any_of(
          members, [&policy](const wal_admission_member& member) {
              return member.child->needs_decode(policy);
          });
        auto working = budget_.try_reserve(
          byte_count{
            (decodes ? config_.children.working_bytes.value() : 0)
            + config_.children.execution_bytes.value()});
        if (!working) return runtime::failure(working.error());
        const auto descriptors = budget_.allocation_charge(
          byte_count{
            measured->bounds.fragments
            * bytes::fragmented_buffer::fragment_descriptor_size()});
        if (!descriptors) return runtime::failure(descriptors.error());
        const auto staging = write_staging(extent.value());
        if (!staging) return runtime::failure(staging.error());
        auto assembly = measured->bounds.additional.checked_add(*descriptors);
        if (assembly) assembly = assembly->checked_add(*staging);
        if (!assembly)
            return runtime::failure(detail::path_error(errc::out_of_range));
        auto encoded = budget_.try_reserve(*assembly);
        if (!encoded) return runtime::failure(encoded.error());
        const auto node = detail::wal_write_descriptor::charge(
          budget_, config_.children.execution_bytes);
        if (!node) return runtime::failure(node.error());
        auto descriptor = budget_.try_reserve(*node);
        if (!descriptor) return runtime::failure(descriptor.error());
        output.admission.emplace(
          wal_submission_admission{
            *capture(),
            std::move(*working),
            decodes,
            std::move(*encoded),
            std::move(*descriptor),
            static_cast<std::uint32_t>(members.size()),
            extent,
            measured->bounds.retained});
        return output;
    }

    seastar::future<runtime::result<wal_submission>> submit_entered(
      wal_group&& offered,
      codec::cooperative_work& admission,
      wal_submission_limits limits,
      std::optional<wal_submission_admission> admitted = std::nullopt) {
        std::optional<wal_group> group{std::in_place, std::move(offered)};
        assert_current();
        if (admission_stopped_ || closing_ || closed_)
            co_return runtime::failure(detail::path_error(errc::closed));
        auto holder = operations_.hold();
        std::optional<runtime::result<wal_submission>> result;
        std::exception_ptr exception;
        try {
            result.emplace(
              co_await submit_owned(*group, admission, limits, admitted));
        } catch (...) {
            exception = std::current_exception();
        }
        co_await admission.drain_inline(
          admission.byte_quantum(), admission.item_quantum());
        group.reset();
        if (exception) std::rethrow_exception(exception);
        co_return std::move(*result);
    }

public:
    [[nodiscard]] seastar::future<wal_barrier_outcome>
    barrier(wal_captured_boundary cut) {
        assert_current();
        if (auto valid = validate_capture(cut); !valid) {
            wal_barrier_outcome rejected;
            rejected.failure = first_;
            if (!rejected.failure.failed())
                rejected.failure.observe(valid.error());
            return seastar::make_ready_future<wal_barrier_outcome>(
              std::move(rejected));
        }
        if (
          barrier_busy_ || rotation_busy_
          || (rotation_ && rotation_->old_closed)) {
            wal_barrier_outcome rejected;
            rejected.failure.observe(detail::path_error(errc::queue_full));
            return seastar::make_ready_future<wal_barrier_outcome>(
              std::move(rejected));
        }
        return barrier_owned(std::move(cut), operations_.hold());
    }

    // Stop admission, join preflight/barriers and accepted encoders/writes,
    // cover the final accepted cut, then release metadata and checked-close.
    [[nodiscard]] seastar::future<runtime::result<void>> close() {
        assert_current();
        if (group_commit_active_) return reject(errc::queue_full);
        if (closed_) {
            if (first_.exception())
                return seastar::make_exception_future<runtime::result<void>>(
                  first_.exception());
            return seastar::make_ready_future<runtime::result<void>>(
              first_.outcome());
        }
        if (closing_) return reject(errc::queue_full);
        return close_once();
    }

private:
    seastar::future<runtime::result<void>> close_once() {
        closing_ = true;
        active_ = false;
        request_stop();
        // A successor being made ahead stops where it stands: what it made
        // is closed below with the other slot, and a start takes in what it
        // left on the device.
        ahead_abort_.request_abort();
        co_await join_ahead();
        if (!operations_closed_) {
            co_await operations_.close();
            operations_closed_ = true;
        }
        if (dispatcher_) {
            try {
                co_await std::move(*dispatcher_);
            } catch (...) {
                first_.observe(std::current_exception());
            }
            dispatcher_.reset();
        }
        if (positions_ && current_file().completion && !first_.failed()) {
            try {
                auto outcome = co_await flush_cut(
                  wal_captured_boundary{
                    lifetime_,
                    positions_->owner,
                    positions_->reserved,
                    reserved_members_});
                remember(outcome.failure);
            } catch (...) {
                first_.observe(std::current_exception());
            }
        }
        try {
            co_await close_file();
        } catch (...) {
            first_.observe(std::current_exception());
        }
        try {
            co_await close_slot(successor_file());
        } catch (...) {
            first_.observe(std::current_exception());
        }
        if (
          current_file().file || current_file().sync || current_file().publisher
          || successor_file().file || successor_file().sync
          || successor_file().publisher) {
            // A close-frame allocation failure precedes native close. Keep
            // ownership for a later joined attempt; never destroy an open file.
            closing_ = false;
            co_return first_.outcome();
        }
        rotation_.reset();
        zero_ = {};
        shutdown_subscription_ = std::nullopt;
        control_.wal_writer_active_ = false;
        closed_ = true;
        co_return first_.outcome();
    }

    seastar::future<runtime::result<wal_submission>> submit_owned(
      wal_group& group,
      codec::cooperative_work& admission,
      wal_submission_limits limits,
      std::optional<wal_submission_admission>& admitted) {
        auto before = positions();
        if (!before) co_return runtime::failure(before.error());
        if (
          group.size() == 0 || limits.members == 0
          || limits.members > maximum_wal_group_members
          || limits.encoded_bytes.value() == 0
          || limits.encoded_bytes > runtime::maximum_file_io_bytes)
            co_return runtime::failure(
              detail::path_error(errc::invalid_argument));
        if (group.size() > limits.members)
            co_return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        if (
          rotation_ || preflight_busy_
          || inflight_.size() >= config_.maximum_descriptors)
            co_return runtime::failure(detail::path_error(errc::queue_full));
        // An admission is bound to the reserved end it measured.
        if (
          admitted
          && (admitted->start_ != *capture() || group.size() > admitted->members_))
            co_return runtime::failure(detail::path_error(errc::wrong_context));
        if (auto ready = admission.poll(); !ready)
            co_return runtime::failure(
              detail::path_error(ready.error().code()));
        preflight_busy_ = true;
        auto idle = seastar::defer(
          [this] noexcept { preflight_busy_ = false; });
        // A decode allowance only when a member decodes under this policy,
        // as admit_entered() reserves it; an admission made under a policy
        // that needed none takes one now.
        const bool decodes = std::ranges::any_of(
          group.members_, [&admission](const auto& member) {
              return member.input.batch.needs_decode(admission.policy());
          });
        std::optional<workload_reservation> working;
        if (admitted) {
            working.emplace(std::move(admitted->working_));
            if (decodes && !admitted->decodes_) {
                auto more = budget_.try_reserve(config_.children.working_bytes);
                if (!more) co_return runtime::failure(more.error());
                if (auto adopted = working->adopt(std::move(*more)); !adopted)
                    co_return runtime::failure(adopted.error());
            }
        } else {
            auto held = budget_.try_reserve(
              byte_count{
                (decodes ? config_.children.working_bytes.value() : 0)
                + config_.children.execution_bytes.value()});
            if (!held) co_return runtime::failure(held.error());
            working.emplace(std::move(*held));
        }
        const auto start = before->reserved.position();
        auto end = start;
        group_bounds bounds;
        for (std::size_t i = 0; i < group.members_.size(); ++i) {
            auto& member = group.members_[i];
            const auto& e = member.expected;
            member.reserved.emplace(reserve_member(
              e,
              before->reserved,
              config_.alignment,
              current_file().descriptor->data_start,
              end));
            auto cost = measure_member(
              member.input.batch,
              *member.reserved,
              i + 1 == group.members_.size() ? envelope_placement::ends_span
                                             : envelope_placement::continues,
              admission.policy(),
              before->owner);
            if (!cost) co_return runtime::failure(cost.error());
            auto valid = co_await member.input.batch.validate(
              e.batch,
              member.input.batch.needs_decode(admission.policy())
                ? codec::decode_budget{
                    config_.children.working_bytes,
                    config_.children.metadata_bytes,
                    config_.children.charge}
                : no_decode_allowance(config_.children.charge),
              admission);
            if (!valid)
                co_return runtime::failure(
                  detail::path_error(valid.error().code()));
            if (auto ready = admission.poll(); !ready)
                co_return runtime::failure(
                  detail::path_error(ready.error().code()));
            member.memory = cost->memory;
            end = cost->layout.at(end)->end();
            if (end.value() > config_.capacity_bytes.value())
                co_return runtime::failure(
                  detail::path_error(errc::resource_exhausted));
            if (
              auto added = bounds.add(cost->memory, admission.policy()); !added)
                co_return runtime::failure(added.error());
        }
        group.input_bytes_ = bounds.input;
        group.additional_bytes_ = bounds.additional;
        group.retained_bound_ = bounds.retained;
        group.fragment_bound_ = bounds.fragments;
        const auto extent = model::file_byte_span::make(start, end).value();
        if (
          extent.size() > config_.maximum_pending_bytes
          || extent.size() > limits.encoded_bytes
          || group.size() > UINT64_MAX - reserved_members_)
            co_return runtime::failure(
              detail::path_error(errc::resource_exhausted));
        const auto descriptors = budget_.allocation_charge(
          byte_count{
            group.fragment_bound_
            * bytes::fragmented_buffer::fragment_descriptor_size()});
        if (!descriptors) co_return runtime::failure(descriptors.error());
        const auto staging = write_staging(extent.size().value());
        if (!staging) co_return runtime::failure(staging.error());
        auto assembly = group.additional_bytes_.checked_add(*descriptors);
        if (assembly) assembly = assembly->checked_add(*staging);
        if (!assembly)
            co_return runtime::failure(detail::path_error(errc::out_of_range));
        std::optional<detail::wal_write_descriptor::pointer> descriptor;
        if (admitted) {
            // The final targets change no geometry or cost, and the admission
            // kept room for whichever member ends the write, so its
            // allowances cover the (possibly smaller) submitted group.
            if (
              extent.size() > admitted->extent_
              || group.retained_bound_ > admitted->retained_
              || *assembly > admitted->encoded_.retained_bytes())
                co_return runtime::failure(
                  detail::path_error(errc::wrong_context));
            group.encoding_.emplace(std::move(admitted->encoded_));
            descriptor.emplace(
              seastar::make_lw_shared<detail::wal_write_descriptor>(
                std::move(admitted->descriptor_), extent, admission.policy()));
        } else {
            auto encoded = budget_.try_reserve(*assembly);
            if (!encoded) co_return runtime::failure(encoded.error());
            group.encoding_.emplace(std::move(*encoded));
            auto made = detail::wal_write_descriptor::make(
              budget_,
              extent,
              admission.policy(),
              config_.children.execution_bytes);
            if (!made) co_return runtime::failure(made.error());
            descriptor.emplace(std::move(*made));
        }
        auto node = std::move(*descriptor);
        const auto members = group.size();
        node->group_.emplace(std::move(group));
        auto after = positions();
        if (admission_stopped_ || !after || after->reserved != before->reserved)
            co_return runtime::failure(detail::path_error(errc::closed));
        if (auto ready = admission.poll(); !ready)
            co_return runtime::failure(
              detail::path_error(ready.error().code()));
        auto linked = inflight_.push(node);
        if (!linked) co_return runtime::failure(linked.error());
        // Acceptance: no suspension or fallible allocation from linking through
        // cursor/membership installation and observer attachment.
        positions_->reserved
          = local_wal_cursor::make(before->reserved.incarnation(), end).value();
        reserved_members_ += members;
        ++statistics_.accepted_groups;
        wal_submission ticket{
          wal_captured_boundary{
            lifetime_, before->owner, positions_->reserved, reserved_members_},
          node->observe(),
          extent,
          static_cast<std::uint32_t>(members)};
        node->encoding_.emplace(
          seastar::with_scheduling_group(
            budget_.scheduling_group(),
            [this, node]() noexcept -> seastar::future<> {
                try {
                    return encode_group(node);
                } catch (...) {
                    node->fail(std::current_exception());
                    remember(node->failure());
                    changed_.broadcast();
                    return seastar::make_ready_future<>();
                }
            }));
        co_return std::move(ticket);
    }

    void remember(const runtime::first_failure& failure) noexcept {
        if (failure.exception()) first_.observe(failure.exception());
        if (failure.error()) first_.observe(*failure.error());
    }
    // What an owner on the device kept there fails this writer as its own,
    // before any step that would make something durable or give a receipt:
    // a flush there since proves nothing of what the failure may have lost.
    void take_device_failure() noexcept {
        if (first_.failed() || !latch_) return;
        if (const auto& met = latch_->failure()) first_.observe(*met);
    }
    void fail_node(detail::wal_write_descriptor& node) noexcept {
        if (first_.exception())
            node.fail(first_.exception());
        else if (first_.error())
            node.fail(*first_.error());
    }
    void check_selected_head() {
        const auto current = control_.snapshot();
        if (!current)
            first_.observe(current.error());
        else if (current->fields.wal_head != current_file().head)
            first_.observe(detail::path_error(errc::wrong_context));
    }
    seastar::future<> encode_group(detail::wal_write_descriptor::pointer node) {
        auto& work = node->work();
        std::optional<bytes::fragmented_buffer_builder> builder;
        std::optional<codec::result<bytes::fragmented_buffer>> record;
        try {
            do {
                if (first_.failed()) {
                    fail_node(*node);
                    break;
                }
                auto& group = *node->group_;
                if (group.members_.size() != 1) {
                    builder.emplace(
                      bytes::fragmented_buffer_builder_config{
                        .initial_fragment_bytes = byte_count{1},
                        .max_fragment_bytes = byte_count{1},
                        .max_total_bytes = node->extent().size(),
                        .max_retained_bytes = group.retained_bound_,
                        .max_fragments = group.fragment_bound_});
                    auto reserved = builder->reserve_fragments(
                      item_count{group.fragment_bound_});
                    if (!reserved) {
                        node->fail(
                          detail::path_error(errc::resource_exhausted));
                        break;
                    }
                }
                // What the last completed barrier of this file covered when
                // the group's encoding began, or its data start before one
                // has: never past the group, which is unwritten. Each member
                // states it.
                const auto& start = *group.members_.front().reserved;
                const auto durable = positions_->durable;
                const auto certified = durable.incarnation()
                                           == start.wal.incarnation()
                                         ? durable.position()
                                         : start.wal_data_start;
                for (std::size_t i = 0; i < group.members_.size(); ++i) {
                    auto& member = group.members_[i];
                    if (first_.failed()) {
                        fail_node(*node);
                        break;
                    }
                    const wal_prepare_stamps stamps{
                      i + 1 == group.members_.size(),
                      member.input.append_time,
                      member.target_certified_end,
                      certified};
                    record.emplace(
                      co_await encode_wal_prepare(
                        std::move(member.input.batch),
                        *member.reserved,
                        stamps,
                        work,
                        member.memory->codec_bytes,
                        config_.children.charge,
                        {member.reserved->wal.position().value()}));
                    if (!*record) {
                        node->fail(detail::path_error(record->error().code()));
                        break;
                    }
                    if (first_.failed()) {
                        fail_node(*node);
                        break;
                    }
                    auto ready = co_await work.checkpoint();
                    if (!ready) {
                        node->fail(detail::path_error(ready.error().code()));
                        break;
                    }
                    if (builder) {
                        auto appended = builder->append_buffer(
                          std::move(**record));
                        if (!appended) {
                            node->fail(
                              detail::path_error(errc::resource_exhausted));
                            break;
                        }
                        record.reset();
                    }
                }
                if (node->state() == detail::wal_write_state::done) break;
                if (first_.failed()) {
                    fail_node(*node);
                    break;
                }
                bytes::fragmented_buffer encoded;
                if (builder) {
                    auto result = builder->finish();
                    if (!result) {
                        node->fail(
                          detail::path_error(errc::resource_exhausted));
                        break;
                    }
                    encoded = std::move(*result);
                } else {
                    // A singleton already owns its complete encoded envelope.
                    // Transfer that owner without rebuilding its descriptors.
                    encoded = std::move(**record);
                }
                auto queued = node->encoded_group(
                  std::move(encoded), config_.children.charge);
                if (!queued)
                    node->fail(queued.error());
                else
                    ++statistics_.encoded_groups;
            } while (false);
        } catch (...) {
            node->fail(std::current_exception());
        }
        remember(node->failure());
        co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
        record.reset();
        co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
        builder.reset();
        // No suspension after wakeup: the owned future is complete before a
        // dispatcher can join it and retire the node.
        changed_.broadcast();
    }
    seastar::future<> dispatch() {
        dispatcher_started_.set_value();
        while (!dispatcher_stopping_ || !inflight_.empty() || extension_) {
            if (extension_ && extension_->available()) {
                extension_->get();
                extension_.reset();
                changed_.broadcast();
                continue;
            }
            maybe_extend();
            if (
              inflight_.empty()
              || inflight_.front()->state()
                   == detail::wal_write_state::encoding) {
                co_await changed_.when();
                continue;
            }
            if (
              inflight_.front()->state() == detail::wal_write_state::done
              || first_.failed()) {
                auto node = inflight_.front();
                if (node->state() != detail::wal_write_state::done)
                    fail_node(*node);
                if (node->encoding_) {
                    try {
                        co_await std::move(*node->encoding_);
                    } catch (...) {
                        node->fail(std::current_exception());
                    }
                    node->encoding_.reset();
                }
                co_await dispatch_work_.drain_inline(
                  dispatch_work_.byte_quantum(), dispatch_work_.item_quantum());
                node = inflight_.pop_completed_front();
                remember(node->failure());
                if (node->failure().failed())
                    prefix_failed_ = true;
                else if (!prefix_failed_)
                    positions_->write_complete
                      = local_wal_cursor::make(
                          positions_->reserved.incarnation(),
                          node->extent().end())
                          .value();
                changed_.broadcast();
                node->notify();
                continue;
            }
            std::array<
              detail::wal_write_descriptor::pointer,
              runtime::maximum_queued_file_writes>
              selected{};
            const auto prefix = inflight_.ready_prefix();
            const auto count = prefix.groups, fragments = prefix.fragments;
            const auto logical = prefix.logical, retained = prefix.retained;
            const auto position = inflight_.front()->extent().begin();
            // Small writes inside the zero-written range are pure overwrites:
            // synchronized completion makes them durable without a flush.
            // Anything else needs the barrier's, and waits for an extension
            // that may be zero-writing its range.
            auto& slot = current_file();
            const auto end = position.value() + logical.value();
            const bool synchronous = slot.sync
                                     && logical
                                          <= config_.synchronous_write_bytes
                                     && position.value() >= slot.zero_begin
                                     && end <= slot.zeroed_end;
            if (!synchronous && extending_) {
                // No further extension starts until this write is issued.
                plain_waiting_ = true;
                co_await changed_.when();
                continue;
            }
            plain_waiting_ = false;
            slot.issued_end = std::max(slot.issued_end, end);
            std::size_t index = 0;
            for (const auto& node : inflight_) {
                if (index == count) break;
                selected[index++] = node;
                node->dispatch();
            }
            KWAQUE_INVARIANT(
              invariant_id{"KQ-WAL-GATHER-ADMITTED"},
              count != 0,
              "admitted WAL group cannot fit one runtime write");
            runtime::first_failure failed;
            std::optional<bytes::fragmented_buffer_builder> gather;
            bytes::fragmented_buffer data;
            try {
                if (count != 1) {
                    gather.emplace(
                      bytes::fragmented_buffer_builder_config{
                        .initial_fragment_bytes = byte_count{1},
                        .max_fragment_bytes = byte_count{1},
                        .max_total_bytes = logical,
                        .max_retained_bytes = retained,
                        .max_fragments = fragments});
                    auto ready = gather->reserve_fragments(
                      item_count{fragments});
                    if (!ready)
                        failed.observe(
                          detail::path_error(errc::resource_exhausted));
                }
                for (std::size_t i = 0; i < count; ++i) {
                    auto& node = *selected[i];
                    if (node.encoding_) {
                        auto execution = std::move(*node.encoding_);
                        node.encoding_.reset();
                        co_await std::move(execution);
                    }
                    co_await dispatch_work_.drain_inline(
                      dispatch_work_.byte_quantum(),
                      dispatch_work_.item_quantum());
                    if (failed.failed() || first_.failed()) break;
                    if (gather) {
                        auto appended = gather->append_buffer(
                          std::move(node.payload_));
                        if (!appended)
                            failed.observe(
                              detail::path_error(errc::resource_exhausted));
                    } else {
                        // One group already owns the complete write buffer.
                        data = std::move(node.payload_);
                    }
                }
                if (!failed.failed() && !first_.failed()) {
                    if (gather) {
                        auto complete = gather->finish();
                        if (!complete)
                            failed.observe(
                              detail::path_error(errc::resource_exhausted));
                        else
                            data = std::move(*complete);
                    }
                    if (!failed.failed()) {
                        ++statistics_.write_calls;
                        statistics_.gathered_groups += count - 1;
                        auto written = latched(
                          latch_,
                          co_await (synchronous ? *slot.sync : *slot.file)
                            .write(position, std::move(data)));
                        failed.observe(written);
                        if (written && *written != logical)
                            failed.observe(
                              detail::path_error(errc::io_failure));
                        if (!failed.failed()) {
                            if (synchronous)
                                ++statistics_.synchronized_writes;
                            else
                                ++slot.plain_writes;
                        }
                    }
                } else if (!failed.failed())
                    failed = first_;
            } catch (...) {
                failed.observe(std::current_exception());
            }
            remember(failed);
            // Every native operation above is joined, including its exceptional
            // result, before any gather member is settled or released.
            for (std::size_t i = 0; i < count; ++i) {
                if (failed.exception())
                    selected[i]->fail(failed.exception());
                else if (failed.error())
                    selected[i]->fail(*failed.error());
                else
                    selected[i]->complete(selected[i]->extent().size());
            }
            co_await dispatch_work_.drain_inline(
              dispatch_work_.byte_quantum(), dispatch_work_.item_quantum());
            data = bytes::fragmented_buffer{};
            gather.reset();
        }
    }
    seastar::future<wal_barrier_outcome> flush_cut(wal_captured_boundary cut) {
        wal_barrier_outcome result;
        try {
            while (!first_.failed()
                   && positions_->write_complete.position()
                        < cut.cursor_.position())
                co_await changed_.when();
            if (!first_.failed()) check_selected_head();
            if (
              !first_.failed()
              && positions_->durable.position() < cut.cursor_.position()) {
                auto& slot = current_file();
                // Synchronized writes were durable when they completed. A
                // flush covers every ordinary write completed before it began,
                // so a zero-written file flushes only if one completed since.
                const auto covered = slot.plain_writes;
                if (!slot.sync || covered != slot.flushed_plain_writes) {
                    ++statistics_.flush_calls;
                    first_.observe(latched(
                      latch_,
                      co_await slot.file->flush(slot.completion->metadata())));
                    if (!first_.failed())
                        slot.flushed_plain_writes = std::max(
                          slot.flushed_plain_writes, covered);
                }
                if (!first_.failed()) check_selected_head();
                take_device_failure();
                if (!first_.failed()) positions_->durable = cut.cursor_;
            }
            // Synchronized writes give their receipt here too, with no
            // flush: so does a device's failure withhold it.
            take_device_failure();
            if (!first_.failed())
                result.receipt = wal_durable_receipt{std::move(cut)};
        } catch (...) {
            first_.observe(std::current_exception());
        }
        result.failure = first_;
        changed_.broadcast();
        co_return result;
    }
    seastar::future<wal_barrier_outcome>
    barrier_owned(wal_captured_boundary cut, seastar::gate::holder holder) {
        barrier_busy_ = true;
        auto idle = seastar::defer([this] noexcept { barrier_busy_ = false; });
        static_cast<void>(holder);
        try {
            co_return co_await flush_cut(std::move(cut));
        } catch (...) {
            first_.observe(std::current_exception());
        }
        changed_.broadcast();
        co_return wal_barrier_outcome{first_, {}};
    }
    wal_writer(
      control_type& control,
      allocator_type& ids,
      workload_budget& budget,
      wal_writer_config config,
      byte_count write_allocation,
      workload_reservation held,
      seastar::lw_shared_ptr<wal_captured_boundary::lifetime> lifetime)
      : held_(std::move(held))
      , control_(control)
      , ids_(ids)
      , budget_(budget)
      , config_(std::move(config))
      , spares_(
          control.files_,
          control.spec_,
          control.shard_,
          config_.retained_files - 1,
          config_.capacity_bytes)
      , write_allocation_(write_allocation)
      , lifetime_(std::move(lifetime))
      , inflight_(config_.maximum_descriptors, config_.maximum_pending_bytes) {}
    static seastar::future<runtime::result<void>> reject(errc code) {
        return seastar::make_ready_future<runtime::result<void>>(
          runtime::failure(detail::path_error(code)));
    }
    // What the runtime may stage to write `bytes` of groups to the head,
    // through either of its handles, which share one geometry: the staging
    // of a write of twice as many bytes, at a boundary or not, whichever
    // stages more. A gathered write stages no more than its groups'
    // charges together. `slot` is the file written, the head by default.
    runtime::result<byte_count>
    write_staging(std::uint64_t bytes, const file_slot* slot = nullptr) const {
        const auto& file = slot ? *slot : current_file();
        if (!file.file)
            return runtime::failure(detail::path_error(errc::closed));
        const auto geometry = file.file->geometry();
        if (!geometry) return runtime::failure(geometry.error());
        const byte_count length{2 * bytes};
        std::uint64_t most = 0;
        for (const auto position : {std::uint64_t{0}, std::uint64_t{1}}) {
            const auto layout = geometry->write_buffers(
              runtime::file_position{position}, length);
            if (!layout.allocations) continue;
            const auto charge = budget_.allocation_charge(
              layout.allocation_bytes);
            if (!charge) return runtime::failure(charge.error());
            most = std::max(most, charge->value() * layout.allocations);
        }
        return byte_count{most};
    }
    // What a zero write of `slot` may stage: see detail::zero_fill.
    runtime::result<workload_reservation>
    reserve_zero_staging(const file_slot& slot) {
        auto staging = write_staging(
          detail::zero_write_chunks * write_allocation_.value() / 2, &slot);
        if (!staging) return runtime::failure(staging.error());
        return budget_.try_reserve(*staging);
    }
    static runtime::file_name leaf_of(const runtime::file_path& path) {
        return runtime::file_name::make(
                 path.value().substr(path.value().rfind('/') + 1))
          .value();
    }
    bool published(const local_publication_outcome& outcome) {
        if (outcome.failure.exception())
            first_.observe(outcome.failure.exception());
        if (outcome.failure.error()) first_.observe(*outcome.failure.error());
        // A publication is durable or failed: one kept neither way is no
        // fact of the device.
        if (outcome.disposition != local_publication_disposition::durable)
            first_.observe(detail::path_error(errc::invariant_violation));
        return !first_.failed();
    }
    file_slot& current_file() noexcept { return slots_[active_slot_]; }
    const file_slot& current_file() const noexcept {
        return slots_[active_slot_];
    }
    file_slot& successor_file() noexcept { return slots_[1 - active_slot_]; }
    const file_slot& successor_file() const noexcept {
        return slots_[1 - active_slot_];
    }
    seastar::future<> close_file() { return close_slot(current_file()); }
    // What a slot's closes answer is the WAL's failure, unless the slot is
    // `let_go`: a body no rotation will take is no file of the WAL's, and a
    // close answers the first failed write of its making as well as its own.
    // An unrecognized exception is the WAL's either way.
    seastar::future<> close_slot(file_slot& slot, bool let_go = false) {
        if (slot.publisher) {
            try {
                auto closed = co_await slot.publisher->close();
                first_.observe(closed);
                if (closed) slot.publisher.reset();
            } catch (...) {
                first_.observe(std::current_exception());
            }
        }
        if (slot.completion) slot.completion->release_metadata();
        if (slot.sync) {
            try {
                auto closed = co_await slot.sync->close();
                if (!let_go) first_.observe(closed);
            } catch (...) {
                first_.observe(std::current_exception());
            }
            if (slot.sync->state() == runtime::file_state::closed)
                slot.sync.reset();
        }
        if (slot.file) {
            try {
                auto closed = co_await slot.file->close();
                if (!let_go) first_.observe(closed);
            } catch (...) {
                first_.observe(std::current_exception());
            }
            if (slot.file->state() == runtime::file_state::closed)
                slot.file.reset();
        }
        if (!slot.file) slot.completion.reset();
        if (!slot.file && !slot.sync && !slot.publisher)
            slot.preparation.reset();
    }
    static bool admission_pressure(runtime::operation_error error) noexcept {
        return detail::publication_admission_pressure(error);
    }
    static bool
    untouched_pressure(const local_publication_outcome& result) noexcept {
        return result.admission_rejected
               && result.disposition == local_publication_disposition::untouched
               && result.stage == local_publication_stage::none
               && !result.temporary_may_exist && !result.failure.exception()
               && result.failure.error()
               && admission_pressure(*result.failure.error());
    }
    // A publication refused for want of space that changed nothing: see
    // local_publication_outcome::space_refused.
    static bool
    space_refused(const local_publication_outcome& result) noexcept {
        return result.space_refused
               && result.disposition == local_publication_disposition::untouched
               && !result.failure.exception() && result.failure.error();
    }
    static runtime::result<void>
    publication_result(const local_publication_outcome& result) {
        auto status = result.failure.outcome();
        if (!status) return status;
        if (result.disposition != local_publication_disposition::durable)
            return runtime::failure(
              detail::path_error(errc::invariant_violation));
        return {};
    }
    // Reused by initial creation and the single frozen successor. Each retry
    // resumes at a proved completed step; immutable bytes and served IDs are
    // never rewritten/reissued. Publication admission remains independently
    // fallible, even while the predecessor holds its completion reserve.
    bool stop_preparation(file_slot& slot) noexcept {
        if (!admission_stopped_) return false;
        slot.abandoned = true;
        return true;
    }
    seastar::future<runtime::result<void>> prepare_file(
      file_slot& slot,
      std::optional<local_wal_cursor> predecessor,
      codec::cooperative_work& work) {
        slot.retryable = false;
        slot.abandoned = false;
        if (stop_preparation(slot))
            co_return runtime::failure(detail::path_error(errc::closed));
        if (slot.ready) co_return runtime::result<void>{};
        const auto& spec = control_.spec_;
        const auto owner = spec.shard_owner(control_.shard_).value();
        const auto io = control_.limits_;
        auto& files = control_.files_;
        if (!slot.preparation) {
            auto held = budget_.try_reserve(
              byte_count{
                io.operation_bytes.value() + io.execution_bytes.value()});
            if (!held) {
                slot.retryable = admission_pressure(held.error());
                co_return runtime::failure(held.error());
            }
            auto handles = held->try_acquire_handles(
              config_.preallocation_bytes.value() != 0 ? 2U : 1U);
            if (!handles) {
                slot.retryable = admission_pressure(handles.error());
                co_return runtime::failure(handles.error());
            }
            slot.preparation.emplace(std::move(*held));
        }
        auto checked = co_await control_.owner_.validate(spec);
        if (!checked) co_return checked;
        if (stop_preparation(slot))
            co_return runtime::failure(detail::path_error(errc::closed));
        if (!slot.descriptor) {
            const auto layout = local_metadata_layout(
              local_metadata_kind::wal_descriptor,
              byte_count{predecessor ? 68U : 44U},
              byte_count{codec::envelope_prefix_bytes},
              config_.alignment,
              work.policy());
            if (!layout || layout->encoded_bytes() >= config_.capacity_bytes)
                co_return runtime::failure(
                  detail::path_error(errc::invalid_argument));
            const auto before = control_.snapshot();
            if (!before) co_return runtime::failure(before.error());
            if (ids_.busy_ || (ids_.wal_.remaining == 0 && control_.busy_)) {
                slot.retryable = true;
                co_return runtime::failure(
                  runtime::make_file_error(
                    errc::queue_full,
                    runtime::file_failure_detail::admission_not_dispatched));
            }
            auto id = co_await ids_.allocate_wal(work);
            if (!id) {
                const auto after = control_.snapshot();
                // Only an unchanged, unfenced control plus an explicit
                // admission failure permits another reservation attempt.
                slot.retryable = admission_pressure(id.error()) && after
                                 && before->generation == after->generation;
                co_return runtime::failure(id.error());
            }
            slot.descriptor.emplace(
              *id,
              predecessor,
              config_.alignment,
              config_.profile,
              runtime::file_position{layout->encoded_bytes().value()},
              config_.capacity_bytes);
            auto path = local_paths::make(spec.root).value().wal(
              control_.shard_, *id);
            if (!path) co_return runtime::failure(path.error());
            slot.path = std::move(*path);
        }
        if (stop_preparation(slot))
            co_return runtime::failure(detail::path_error(errc::closed));
        const auto parent = local_parent_path(*slot.path);
        if (!slot.ancestors_ready) {
            checked = co_await detail::ensure_local_directory(
              files,
              spec,
              local_parent_path(parent),
              leaf_of(parent),
              work,
              latch_);
            if (!checked) co_return checked;
            slot.ancestors_ready = true;
        }
        if (stop_preparation(slot))
            co_return runtime::failure(detail::path_error(errc::closed));
        const auto header = local_metadata_header::make(
                              local_metadata_kind::wal_descriptor,
                              owner,
                              local_publication_generation::make(1).value())
                              .value();
        if (
          slot.header_publication.disposition
          != local_publication_disposition::durable) {
            // A prior safe rejection has no namespace debt. Release its
            // diagnostic reservation before attempting nested admission again.
            slot.header_publication = local_publication_outcome{};
            const local_metadata_payload payload{*slot.descriptor};
            auto encoded = co_await encode_local_metadata(
              {header, config_.alignment},
              payload,
              work,
              io.operation_bytes,
              io.charge);
            if (!encoded)
                co_return runtime::failure(
                  detail::path_error(encoded.error().code()));
            slot.head.emplace(slot.descriptor->incarnation, encoded->digest);
            if (stop_preparation(slot))
                co_return runtime::failure(detail::path_error(errc::closed));
            checked = co_await control_.owner_.validate(spec);
            if (!checked) co_return checked;
            if (stop_preparation(slot))
                co_return runtime::failure(detail::path_error(errc::closed));
            slot.publisher.emplace(
              files,
              budget_,
              local_publication_target{
                owner,
                spec.root,
                parent,
                leaf_of(*slot.path),
                runtime::file_rename_policy::no_replace,
                {}});
            slot.publisher->share_device_latch(latch_);
            slot.header_publication = co_await slot.publisher->publish(
              {owner, header.generation(), {}},
              std::move(encoded->bytes),
              work);
            runtime::first_failure failed = slot.header_publication.failure;
            const auto closed = co_await slot.publisher->close();
            failed.observe(closed);
            if (closed) slot.publisher.reset();
            slot.retryable = closed
                             && untouched_pressure(slot.header_publication);
            if (failed.failed()) co_return failed.outcome();
            checked = publication_result(slot.header_publication);
            if (!checked) co_return checked;
            slot.named = true;
        }
        if (stop_preparation(slot))
            co_return runtime::failure(detail::path_error(errc::closed));
        if (!slot.file) {
            auto opened = co_await files.open(
              *slot.path, {.access = runtime::file_access::read_write});
            if (!opened) {
                slot.retryable = admission_pressure(opened.error());
                co_return runtime::failure(opened.error());
            }
            slot.file.emplace(std::move(*opened));
            auto limited = slot.file->limit_write_allocation(write_allocation_);
            if (!limited) co_return runtime::failure(limited.error());
            auto geometry = slot.file->geometry();
            if (
              !geometry
              || !geometry->supports_disk_alignment(config_.alignment.bytes()))
                co_return runtime::failure(
                  detail::path_error(errc::invalid_argument));
        }
        if (stop_preparation(slot))
            co_return runtime::failure(detail::path_error(errc::closed));
        if (!slot.verified) {
            checked = co_await verify_open_file(slot, header, work);
            if (!checked) {
                slot.retryable = admission_pressure(checked.error());
                co_return checked;
            }
            slot.verified = true;
        }
        if (stop_preparation(slot))
            co_return runtime::failure(detail::path_error(errc::closed));
        if (!slot.completion) {
            auto completion = completion_resources::make(
              budget_, *slot.file, config_.completion);
            if (!completion) {
                slot.retryable = admission_pressure(completion.error());
                co_return runtime::failure(completion.error());
            }
            slot.completion.emplace(std::move(*completion));
        }
        if (stop_preparation(slot))
            co_return runtime::failure(detail::path_error(errc::closed));
        if (config_.preallocation_bytes.value() != 0 && !slot.sync) {
            checked = co_await preallocate(slot, work);
            if (!checked) {
                slot.retryable = admission_pressure(checked.error())
                                 && slot.zeroed_end == 0;
                co_return checked;
            }
        }
        slot.preparation.reset();
        slot.ready = true;
        co_return runtime::result<void>{};
    }
    static void clear_slot(file_slot& slot) {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-WAL-SLOT-CLOSED"},
          !slot.file && !slot.sync && !slot.completion && !slot.publisher,
          "reusing WAL slot before joined close");
        slot.preparation.reset();
        slot.path.reset();
        slot.descriptor.reset();
        slot.head.reset();
        slot.header_publication = local_publication_outcome{};
        slot.head_publication = local_publication_outcome{};
        slot.zero_begin = slot.zeroed_end = slot.issued_end = 0;
        slot.plain_writes = slot.flushed_plain_writes = 0;
        slot.incarnation.reset();
        slot.data_start = {};
        slot.temporary.reset();
        slot.body = slot.ahead = slot.named = false;
        slot.ancestors_ready = slot.verified = slot.ready = slot.retryable
          = slot.abandoned = false;
    }
    // See hold_files(): the spares made or removed beside `chain` files.
    seastar::future<runtime::result<void>>
    hold(std::uint32_t chain, codec::cooperative_work& work) {
        if (!holds_files()) co_return runtime::result<void>{};
        runtime::result<void> held{};
        {
            const auto turn = co_await spares_.turn();
            const auto keep = chain >= config_.retained_files
                                ? 0U
                                : config_.retained_files - chain;
            if (spares_.size() > keep) {
                held = co_await spares_.trim(keep, work);
            } else {
                // The spares' bound is all but the head, so they take every
                // one.
                while (spares_.size() < keep && !spares_.full()) {
                    if (auto made = co_await make_spare(work); !made) {
                        if (!unmade(made.error())) co_return made;
                        statistics_.spares_unmade += keep - spares_.size();
                        break;
                    }
                    ++statistics_.spares_made;
                }
                held = co_await spares_.settle(work);
            }
        }
        if (!held) co_return held;
        co_return co_await hold_reserve(work);
    }
    // Beside the spares: the control reserve (see
    // wal_writer_config::control_reserve_bytes), taken in when a start
    // finds it whole, and made otherwise as a spare is: a fresh file of its
    // bytes, its whole range allocated, then zero-written and flushed, so
    // that its blocks are written extents inside its size, then its
    // directory synced. One of another size, as a crash during its making
    // leaves, is unlinked and made again. A refusal that comes back by
    // itself (unmade()) is counted (statistics().reserve_unmade), what its
    // making took unlinked, and none is held until the next start makes it;
    // any other failure fails this, as a spare's does.
    seastar::future<runtime::result<void>>
    hold_reserve(codec::cooperative_work& work) {
        const auto bytes = config_.control_reserve_bytes;
        if (bytes.value() == 0 || control_.reserve_)
            co_return runtime::result<void>{};
        auto& files = control_.files_;
        auto path = control_.reserve_path();
        if (!path) co_return runtime::failure(path.error());
        const auto counted =
          [this](const runtime::operation_error& why) -> runtime::result<void> {
            if (!unmade(why)) return runtime::failure(why);
            ++statistics_.reserve_unmade;
            return {};
        };
        auto found = co_await files.stat(*path);
        if (
          found && found->kind == runtime::file_kind::regular
          && found->size == bytes) {
            control_.reserve_ = bytes;
            co_return runtime::result<void>{};
        }
        if (found) {
            auto removed = latched(latch_, co_await files.remove_file(*path));
            if (!removed) co_return counted(removed.error());
        } else if (found.error().code() != errc::not_found) {
            co_return runtime::failure(found.error());
        }
        const auto io = control_.limits_;
        auto held = budget_.try_reserve(
          byte_count{io.operation_bytes.value() + io.execution_bytes.value()});
        if (!held) co_return counted(held.error());
        if (auto handles = held->try_acquire_handles(1U); !handles)
            co_return counted(handles.error());
        bool left = false;
        if (auto made = co_await make_zeroed(*path, bytes, work, left); !made)
            co_return counted(made.error());
        // Its name durable, so that a start after a crash finds it.
        runtime::first_failure failed;
        try {
            auto parent = co_await files.open_directory(
              local_parent_path(*path));
            if (!parent) {
                failed.observe(parent.error());
            } else {
                try {
                    failed.observe(latched(latch_, co_await parent->sync()));
                } catch (...) {
                    failed.observe(std::current_exception());
                }
                // Closed whatever the sync did.
                try {
                    failed.observe(co_await parent->close());
                } catch (...) {
                    failed.observe(std::current_exception());
                }
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (failed.failed()) {
            static_cast<void>(co_await unmake(*path));
            const auto why = detail::settled(failed);
            co_return counted(why.error());
        }
        control_.reserve_ = bytes;
        co_return runtime::result<void>{};
    }
    // Whether `why`, from making one of the WAL's spares or its control
    // reserve, is a refusal that comes back by itself: space or quota that
    // ran out on its device (refuses_space()), or admission refused before
    // anything reached it. Such a file is counted unmade, and the start goes
    // on without it. Anything else is no shortfall the next attempt can
    // outwait: a failure of its device (fails_device()), descriptors
    // exhausted, or a code no step of the making expects.
    static bool unmade(const runtime::operation_error& why) noexcept {
        return refuses_space(why) || admission_pressure(why);
    }
    // Inside the spares' turn: one spare made in place, a fresh file of the
    // capacity made under a new incarnation's name (make_zeroed()). One
    // whose making failed is unlinked, with no directory sync, so that what
    // it took of the device is given back, and counted when its unlink fails
    // (spares_left); one a crash or a failed unlink leaves is taken in by a
    // start when it is whole, and removed otherwise.
    seastar::future<runtime::result<void>>
    make_spare(codec::cooperative_work& work) {
        const auto io = control_.limits_;
        auto held = budget_.try_reserve(
          byte_count{io.operation_bytes.value() + io.execution_bytes.value()});
        if (!held) co_return runtime::failure(held.error());
        if (auto handles = held->try_acquire_handles(1U); !handles)
            co_return runtime::failure(handles.error());
        if (ids_.busy_ || (ids_.wal_.remaining == 0 && control_.busy_))
            co_return runtime::failure(detail::path_error(errc::queue_full));
        const auto id = co_await ids_.allocate_wal(work);
        if (!id) co_return runtime::failure(id.error());
        const auto at = co_await spares_.place(*id, work);
        if (!at) co_return runtime::failure(at.error());
        bool left = false;
        auto made = co_await make_zeroed(
          *at, config_.capacity_bytes, work, left);
        if (!made) {
            if (left) ++statistics_.spares_left;
            co_return made;
        }
        // Its caller makes one only inside the spares' turn and while they
        // are not full, and nothing else takes a spare in during a turn.
        const bool kept = spares_.kept(*id, config_.capacity_bytes);
        KWAQUE_INVARIANT(
          invariant_id{"KQ-WAL-SPARE-KEPT"},
          kept,
          "a spare made inside the spares' turn found them full");
        co_return runtime::result<void>{};
    }
    // A fresh file at `path` of `bytes`, made as the WAL makes every file it
    // keeps whole ahead of its use: created exclusively, its whole range
    // allocated, then zero-written and flushed (detail::zero_range()), so
    // that its blocks are written extents inside its size, and closed on
    // every path. One whose making failed once it was created is unlinked
    // (unmake()), with no directory sync, so that what it took of the device
    // is given back; `left` is set when that unlink failed too. What a step
    // meets that fails the device is kept in the latch (latched()).
    seastar::future<runtime::result<void>> make_zeroed(
      const runtime::file_path& path,
      byte_count bytes,
      codec::cooperative_work& work,
      bool& left) {
        file_slot made;
        auto opened = latched(
          latch_,
          co_await control_.files_.open(
            path,
            {.access = runtime::file_access::read_write,
             .create = true,
             .exclusive = true}));
        if (!opened) co_return runtime::failure(opened.error());
        made.file.emplace(std::move(*opened));
        runtime::first_failure failed;
        try {
            do {
                if (
                  auto limited = made.file->limit_write_allocation(
                    write_allocation_);
                  !limited) {
                    failed.observe(limited);
                    break;
                }
                if (zero_.empty())
                    zero_ = detail::make_zero_chunk(write_allocation_);
                auto staged = reserve_zero_staging(made);
                if (!staged) {
                    failed.observe(staged);
                    break;
                }
                auto unit = made.file->try_reserve_metadata();
                if (!unit) {
                    failed.observe(unit);
                    break;
                }
                failed.observe(latched(
                  latch_,
                  co_await detail::zero_range(
                    *made.file, zero_, 0, bytes.value(), *unit, work)));
            } while (false);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            failed.observe(co_await made.file->close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        made.file.reset();
        if (!failed.failed()) co_return runtime::result<void>{};
        left = !co_await unmake(path);
        co_return detail::settled(failed);
    }
    // Unlinks a file the WAL made and let go, with no directory sync
    // (detail::unlink_file()), its failure kept in the latch: whether it is
    // gone.
    seastar::future<bool> unmake(const runtime::file_path& path) {
        co_return bool(
          latched(latch_, co_await detail::unlink_file(control_.files_, path)));
    }
    // Makes `slot` the successor of `predecessor`, unless one is made
    // already: of a spare while one is kept, moved out of the spares and its
    // header written, and otherwise a fresh file. What fails of a spare is
    // let go (abandon_body()), unless its device failed (fails_device()):
    // that is the WAL's failure, as a fresh file's would be. A WAL that holds
    // its files has a spare for every rotation its limit allows, so it makes a
    // fresh file only for one a failure lost, which restores their number. A
    // spare that failed and went back among the spares whole is not lost: a
    // fresh file then would hold one file more than the limit allows, so the
    // refusal stands, and is retried as pressure, which takes a spare again.
    seastar::future<runtime::result<void>> make_successor(
      file_slot& slot,
      local_wal_cursor predecessor,
      codec::cooperative_work& work) {
        if (
          !slot.body && !slot.ready && !slot.file && !slot.preparation
          && !slot.descriptor && spares_.size() != 0) {
            const auto kept = spares_.size();
            runtime::result<void> made{};
            try {
                made = co_await prepare_body(slot, work);
            } catch (...) {
                made = runtime::failure(detail::recognized_or_rethrown());
            }
            if (!made) {
                if (fails_device(made.error())) first_.observe(made.error());
                co_await abandon_body(slot);
            }
            if (first_.failed())
                co_return runtime::failure(detail::path_error(errc::closed));
            if (!made && spares_.size() == kept) {
                slot.retryable = true;
                co_return made;
            }
        }
        if (slot.body) co_return co_await name_body(slot, predecessor, work);
        co_return co_await prepare_file(slot, predecessor, work);
    }
    seastar::future<runtime::result<void>> rotate_owned(
      wal_captured_boundary cut,
      byte_count required_bytes,
      codec::limits policy,
      seastar::gate::holder holder) {
        static_cast<void>(holder);
        rotation_busy_ = true;
        auto idle = seastar::defer([this] noexcept { rotation_busy_ = false; });
        if (!rotation_)
            rotation_.emplace(
              std::move(cut), *current_file().head, required_bytes, policy);
        seastar::abort_source abort;
        codec::cooperative_work work{rotation_->policy, abort};
        try {
            do {
                auto& next = successor_file();
                // A successor being made ahead is finished first: one file
                // is made at a time, and the one made ahead is taken.
                co_await join_ahead();
                auto prepared = co_await make_successor(
                  next, rotation_->cut.cursor_, work);
                // Only its device's failure in making the body, or what
                // letting a spare go could not recognize, failed the WAL.
                if (first_.failed()) break;
                if (!prepared) {
                    if ((next.retryable || next.abandoned) && !first_.failed())
                        co_return prepared;
                    first_.observe(prepared);
                    break;
                }
                if (first_.failed()) break;
                if (admission_stopped_)
                    co_return runtime::failure(
                      detail::path_error(errc::closed));
                if (!rotation_->barrier) {
                    auto durable = co_await flush_cut(rotation_->cut);
                    remember(durable.failure);
                    if (first_.failed()) break;
                    if (
                      !durable.receipt
                      || durable.receipt->boundary().token_ != lifetime_
                      || durable.receipt->boundary().cursor_
                           != rotation_->cut.cursor_
                      || durable.receipt->boundary().members_
                           != rotation_->cut.members_
                      || !inflight_.empty()) {
                        first_.observe(detail::path_error(errc::wrong_context));
                        break;
                    }
                    rotation_->barrier.emplace(std::move(*durable.receipt));
                }
                if (!rotation_->old_closed) {
                    // No extension starts while a rotation is pending.
                    while (extending_)
                        co_await changed_.when();
                    co_await close_file();
                    if (first_.failed()) break;
                    rotation_->old_closed = true;
                }
                if (admission_stopped_)
                    co_return runtime::failure(
                      detail::path_error(errc::closed));
                next.head_publication = local_publication_outcome{};
                next.head_publication = co_await control_.update(
                  [old = rotation_->old_head, head = *next.head](
                    local_shard_control& fields) -> runtime::result<void> {
                      if (fields.wal_head != old)
                          return runtime::failure(
                            detail::path_error(errc::wrong_context));
                      fields.wal_head = head;
                      return {};
                  },
                  [this](
                    this auto,
                    const local_control_snapshot& before,
                    const local_shard_control& after,
                    codec::cooperative_work&)
                    -> seastar::future<runtime::result<void>> {
                      const auto& next = successor_file();
                      if (
                        !rotation_ || !rotation_->barrier
                        || !rotation_->old_closed || current_file().file
                        || !next.ready || !next.completion || !next.named
                        || before.fields.wal_head != rotation_->old_head
                        || after.wal_head != next.head
                        || rotation_->barrier->boundary().cursor_
                             != rotation_->cut.cursor_)
                          co_return runtime::failure(
                            detail::path_error(errc::wrong_context));
                      co_return runtime::result<void>{};
                  },
                  work);
                // Refused for want of space before anything of it was
                // visible, with the reserve given up for it already (see
                // local_control_owner::release_reserve()): no WAL position
                // moved and the control record is as it was, so the rotation
                // stays pending and its caller asks again once there may be
                // room, as for pressure. Nothing fails.
                if (
                  (untouched_pressure(next.head_publication)
                   || space_refused(next.head_publication))
                  && !control_.fenced() && !first_.failed())
                    co_return next.head_publication.failure.outcome();
                if (!published(next.head_publication)) break;
                const auto selected = control_.snapshot();
                if (!selected || selected->fields.wal_head != next.head) {
                    first_.observe(detail::path_error(errc::wrong_context));
                    break;
                }
                if (admission_stopped_)
                    co_return runtime::failure(
                      detail::path_error(errc::closed));
                // All publication and close effects succeeded. Install the
                // empty successor facts and switch only the stable slot index.
                const auto cursor = local_wal_cursor::make(
                                      next.descriptor->incarnation,
                                      next.descriptor->data_start)
                                      .value();
                positions_ = wal_writer_positions{
                  positions_->owner, cursor, cursor, cursor};
                reserved_members_ = 0;
                active_slot_ = 1 - active_slot_;
                rotation_.reset();
                clear_slot(successor_file());
                ++statistics_.rotations;
                if (next.ahead) ++statistics_.ahead_rotations;
                // The limit left room for it, and its incarnation is newer.
                if (
                  auto named = retained_.extend(cursor.incarnation()); !named) {
                    first_.observe(named.error());
                    co_return runtime::failure(named.error());
                }
                prepare_successor();
                co_return runtime::result<void>{};
            } while (false);
        } catch (...) {
            first_.observe(std::current_exception());
        }
        changed_.broadcast();
        co_return first_.outcome();
    }
    seastar::future<runtime::result<void>>
    bootstrap_owned(codec::limits policy, seastar::gate::holder holder) {
        started_ = true;
        static_cast<void>(holder);
        seastar::abort_source execution_abort;
        codec::cooperative_work work{policy, execution_abort};
        const auto& spec = control_.spec_;
        const auto owner = spec.shard_owner(control_.shard_).value();
        bool stopped = false;
        try {
            do {
                auto current = control_.snapshot();
                if (
                  !current || current->fields.wal_head
                  || current->fields.checkpoint) {
                    first_.observe(detail::path_error(errc::wrong_context));
                    break;
                }
                if (admission_stopped_) {
                    stopped = true;
                    break;
                }
                auto prepared = co_await prepare_file(
                  current_file(), std::nullopt, work);
                if (!prepared) {
                    if (
                      current_file().abandoned
                      || (admission_stopped_ && current_file().retryable))
                        stopped = true;
                    else
                        first_.observe(prepared);
                    break;
                }
                if (admission_stopped_) {
                    stopped = true;
                    break;
                }
                // The dependency validator owns this gate-protected readiness
                // capture through publication. Only this completed sequence can
                // reach it; a read of an existing header cannot create it.
                current_file().head_publication = co_await control_.update(
                  [head = *current_file().head](
                    local_shard_control& fields) -> runtime::result<void> {
                      if (fields.wal_head || fields.checkpoint)
                          return runtime::failure(
                            detail::path_error(errc::wrong_context));
                      fields.wal_head = head;
                      return {};
                  },
                  [this](
                    this auto,
                    const local_control_snapshot& before,
                    const local_shard_control& after,
                    codec::cooperative_work&)
                    -> seastar::future<runtime::result<void>> {
                      if (
                        before.fields.wal_head || before.fields.checkpoint
                        || !current_file().completion || !current_file().named
                        || after.wal_head != current_file().head)
                          co_return runtime::failure(
                            detail::path_error(errc::wrong_context));
                      co_return runtime::result<void>{};
                  },
                  work);
                if (!published(current_file().head_publication)) break;
                current = control_.snapshot();
                if (
                  !current || current->fields.wal_head != current_file().head) {
                    first_.observe(detail::path_error(errc::wrong_context));
                    break;
                }
                if (admission_stopped_) {
                    stopped = true;
                    break;
                }
                // The WAL holds its files from its first start: beside the
                // head, each of the others it keeps.
                if (auto held = co_await hold(1, work); !held) {
                    first_.observe(held);
                    break;
                }
                if (!co_await start_current(owner)) {
                    stopped = admission_stopped_;
                    break;
                }
            } while (false);
        } catch (...) {
            first_.observe(std::current_exception());
        }
        if (first_.failed() || stopped) {
            active_ = false;
            try {
                co_await close_file();
            } catch (...) {
                first_.observe(std::current_exception());
            }
        }
        if (first_.failed()) co_return first_.outcome();
        if (stopped)
            co_return runtime::failure(detail::path_error(errc::closed));
        co_return runtime::result<void>{};
    }
    // Installs the current file's empty positions and starts its dispatcher;
    // false when a failure or a stop came first.
    seastar::future<bool> start_current(local_store_context owner) {
        const auto cursor = local_wal_cursor::make(
                              current_file().descriptor->incarnation,
                              current_file().descriptor->data_start)
                              .value();
        // The file that is now the head joins the files the shard holds.
        if (auto named = retained_.extend(cursor.incarnation()); !named) {
            first_.observe(named.error());
            co_return false;
        }
        positions_.emplace(owner, cursor, cursor, cursor);
        dispatcher_.emplace(
          seastar::with_scheduling_group(
            budget_.scheduling_group(), [this]() noexcept -> seastar::future<> {
                try {
                    return dispatch();
                } catch (...) {
                    first_.observe(std::current_exception());
                    dispatcher_started_.set_value();
                    return seastar::make_ready_future<>();
                }
            }));
        co_await dispatcher_started_.get_future();
        if (first_.failed() || admission_stopped_) {
            dispatcher_stopping_ = true;
            changed_.broadcast();
            co_return false;
        }
        active_ = true;
        // A restart's successor waits for the restart to take in what the
        // WAL's directories hold: see prepare_successor().
        if (intent_ == wal_start_intent::known_unactivated) prepare_successor();
        co_return true;
    }
    // One new flush of the recovered head through a read-only handle: the
    // head is never written again.
    seastar::future<runtime::result<void>> flush_recovered(
      model::wal_incarnation_id head,
      runtime::file_position content_end,
      codec::cooperative_work& work) {
        const auto& spec = control_.spec_;
        auto& files = control_.files_;
        auto held = budget_.try_reserve(control_.limits_.execution_bytes);
        if (!held) co_return runtime::failure(held.error());
        if (auto handles = held->try_acquire_handles(1); !handles)
            co_return runtime::failure(handles.error());
        auto path = local_paths::make(spec.root).value().wal(
          control_.shard_, head);
        if (!path) co_return runtime::failure(path.error());
        if (
          auto inspected = co_await inspect_local_path(
            files, spec.root, *path, runtime::file_kind::regular, work);
          !inspected)
            co_return inspected;
        auto opened = co_await files.open(
          *path, {.access = runtime::file_access::read_only});
        if (!opened) co_return runtime::failure(opened.error());
        auto file = std::move(*opened);
        runtime::first_failure failed;
        try {
            do {
                auto size = co_await file.size();
                if (!size) {
                    failed.observe(size);
                    break;
                }
                // The classified content must still be there.
                if (*size < content_end.value()) {
                    failed.observe(detail::path_error(errc::truncated_data));
                    break;
                }
                auto unit = file.try_reserve_metadata();
                if (!unit) {
                    failed.observe(unit);
                    break;
                }
                failed.observe(latched(latch_, co_await file.flush(*unit)));
            } while (false);
        } catch (...) {
            failed.observe(std::current_exception());
        }
        try {
            failed.observe(co_await file.close());
        } catch (...) {
            failed.observe(std::current_exception());
        }
        co_return failed.outcome();
    }
    seastar::future<runtime::result<void>> activate_owned(
      local_wal_cursor content_end,
      codec::limits policy,
      seastar::gate::holder holder) {
        started_ = true;
        static_cast<void>(holder);
        seastar::abort_source execution_abort;
        codec::cooperative_work work{policy, execution_abort};
        const auto& spec = control_.spec_;
        const auto owner = spec.shard_owner(control_.shard_).value();
        bool stopped = false;
        try {
            do {
                auto current = control_.snapshot();
                if (
                  !current || !current->fields.wal_head
                  || current->fields.wal_head->incarnation
                       != content_end.incarnation()) {
                    first_.observe(detail::path_error(errc::wrong_context));
                    break;
                }
                const auto old = *current->fields.wal_head;
                if (admission_stopped_) {
                    stopped = true;
                    break;
                }
                // The head's own descriptor bounds the cursor.
                auto loaded = co_await load_local_wal_head(
                  control_.files_,
                  spec,
                  control_.shard_,
                  old,
                  budget_,
                  control_.limits_,
                  work);
                if (!loaded) {
                    first_.observe(loaded);
                    break;
                }
                const auto& head = std::get<local_wal_descriptor>(
                  loaded->value.payload());
                const auto at = content_end.position();
                if (
                  at < head.data_start || !head.alignment.aligned(at)
                  || at.value() > head.capacity_bytes.value()
                  || at.value() > loaded->file_bytes) {
                    first_.observe(detail::path_error(errc::wrong_context));
                    break;
                }
                // The successor is prepared while the head's fresh barrier
                // runs: nothing names it until the control update below,
                // after both succeeded. A failed barrier leaves a prepared
                // successor unnamed, as a failed rotation does.
                codec::cooperative_work barrier_work{policy, execution_abort};
                auto [fresh, successor] = co_await seastar::when_all(
                  flush_recovered(old.incarnation, at, barrier_work),
                  make_successor(current_file(), content_end, work));
                std::exception_ptr thrown;
                runtime::result<void> flushed{}, prepared{};
                try {
                    flushed = fresh.get();
                } catch (...) {
                    thrown = std::current_exception();
                }
                try {
                    prepared = successor.get();
                } catch (...) {
                    if (!thrown) thrown = std::current_exception();
                }
                if (thrown) std::rethrow_exception(thrown);
                if (!flushed) {
                    first_.observe(flushed);
                    break;
                }
                recovered_flushed_ = true;
                // A preparation refused admission while the barrier held its
                // share changed nothing; it runs once more, alone, as an
                // untouched rotation preparation may.
                if (
                  !prepared && current_file().retryable
                  && !current_file().abandoned && !admission_stopped_)
                    prepared = co_await make_successor(
                      current_file(), content_end, work);
                if (!prepared) {
                    if (
                      current_file().abandoned
                      || (admission_stopped_ && current_file().retryable))
                        stopped = true;
                    else
                        first_.observe(prepared);
                    break;
                }
                if (admission_stopped_) {
                    stopped = true;
                    break;
                }
                current_file().head_publication = co_await control_.update(
                  [old, head = *current_file().head](
                    local_shard_control& fields) -> runtime::result<void> {
                      if (fields.wal_head != old)
                          return runtime::failure(
                            detail::path_error(errc::wrong_context));
                      fields.wal_head = head;
                      return {};
                  },
                  [this, old](
                    this auto,
                    const local_control_snapshot& before,
                    const local_shard_control& after,
                    codec::cooperative_work&)
                    -> seastar::future<runtime::result<void>> {
                      if (
                        !recovered_flushed_ || before.fields.wal_head != old
                        || !current_file().completion || !current_file().named
                        || after.wal_head != current_file().head)
                          co_return runtime::failure(
                            detail::path_error(errc::wrong_context));
                      co_return runtime::result<void>{};
                  },
                  work);
                if (!published(current_file().head_publication)) break;
                current = control_.snapshot();
                if (
                  !current || current->fields.wal_head != current_file().head) {
                    first_.observe(detail::path_error(errc::wrong_context));
                    break;
                }
                if (admission_stopped_) {
                    stopped = true;
                    break;
                }
                if (!co_await start_current(owner)) {
                    stopped = admission_stopped_;
                    break;
                }
            } while (false);
        } catch (...) {
            first_.observe(std::current_exception());
        }
        if (first_.failed() || stopped) {
            active_ = false;
            try {
                co_await close_file();
            } catch (...) {
                first_.observe(std::current_exception());
            }
        }
        if (first_.failed()) co_return first_.outcome();
        if (stopped)
            co_return runtime::failure(detail::path_error(errc::closed));
        co_return runtime::result<void>{};
    }
    seastar::future<runtime::result<void>> verify_open_file(
      file_slot& slot,
      local_metadata_header header,
      codec::cooperative_work& work) {
        const auto io = control_.limits_;
        auto size = co_await slot.file->size();
        if (!size) co_return runtime::failure(size.error());
        if (*size != slot.descriptor->data_start.value())
            co_return runtime::failure(detail::path_error(errc::wrong_context));
        auto raw = co_await slot.file->read(
          runtime::file_position{}, byte_count{*size});
        if (!raw) co_return runtime::failure(raw.error());
        bytes::fragmented_buffer_parser input{std::move(*raw).take_data()};
        auto memory = detail::metadata_file_budget(input, io, work);
        if (!memory)
            co_return runtime::failure(
              detail::path_error(memory.error().code()));
        local_metadata_expectation expected{header, config_.alignment};
        expected.wal_incarnation = slot.descriptor->incarnation;
        expected.digest = slot.head->header_digest;
        expected.encoded_bytes = byte_count{*size};
        auto decoded = co_await decode_local_metadata(
          input, expected, *memory, work, {}, codec::input_boundary::complete);
        if (!decoded)
            co_return runtime::failure(
              detail::path_error(decoded.error().code()));
        if (
          !input.at_end()
          || std::get<local_wal_descriptor>(decoded->value.payload())
               != *slot.descriptor)
            co_return runtime::failure(detail::path_error(errc::wrong_context));
        auto after = co_await slot.file->size();
        if (!after) co_return runtime::failure(after.error());
        if (*after != *size)
            co_return runtime::failure(detail::path_error(errc::wrong_context));
        co_return runtime::result<void>{};
    }

    // Zero-writes [data start, window end) of a prepared file through its
    // ordinary handle and makes it durable once, then opens its
    // synchronized-write handle. A retry resumes after completed zeroing.
    seastar::future<runtime::result<void>>
    preallocate(file_slot& slot, codec::cooperative_work& work) {
        const auto alignment = config_.alignment.bytes().value();
        const auto start = slot.descriptor->data_start.value();
        const auto limit = config_.capacity_bytes.value();
        if (slot.zeroed_end == 0) {
            if (start >= limit) co_return runtime::result<void>{};
            const auto window
              = std::min(config_.preallocation_bytes.value(), limit - start)
                / alignment * alignment;
            if (window == 0) co_return runtime::result<void>{};
            if (zero_.empty())
                zero_ = detail::make_zero_chunk(write_allocation_);
            auto staged = reserve_zero_staging(slot);
            if (!staged) co_return runtime::failure(staged.error());
            auto zeroed = latched(
              latch_,
              co_await detail::zero_range(
                *slot.file,
                zero_,
                start,
                start + window,
                slot.completion->metadata(),
                work));
            if (!zeroed) co_return zeroed;
            slot.zero_begin = start;
            slot.zeroed_end = start + window;
        }
        auto opened = co_await control_.files_.open(
          *slot.path,
          {.access = runtime::file_access::read_write, .synchronous = true});
        if (!opened) co_return runtime::failure(opened.error());
        slot.sync.emplace(std::move(*opened));
        if (
          auto limited = slot.sync->limit_write_allocation(write_allocation_);
          !limited)
            co_return runtime::failure(limited.error());
        co_return runtime::result<void>{};
    }

    // Joins the successor being made ahead, if one is. One caller joins
    // it, a rotation's or close's; one that comes meanwhile waits for that
    // one to have joined it.
    seastar::future<> join_ahead() {
        while (joining_ahead_)
            co_await changed_.when();
        if (!ahead_) co_return;
        joining_ahead_ = true;
        try {
            co_await std::move(*ahead_);
        } catch (...) {
            first_.observe(std::current_exception());
        }
        ahead_.reset();
        joining_ahead_ = false;
        changed_.broadcast();
    }
    // The task that makes the successor ahead. What it fails with for want
    // of space, quota or admission is no failure of the WAL: what it made is
    // let go, and the rotation that comes makes its successor itself, where
    // the same cause, if it stays, is the WAL's. Its device's failure
    // (fails_device()) is the WAL's at once, as a fresh successor's is, and
    // so is an exception of no family an operation expects, kept as itself.
    seastar::future<> make_ahead() {
        codec::cooperative_work work{codec::limits::defaults(), ahead_abort_};
        auto& next = successor_file();
        runtime::result<void> made{};
        try {
            made = co_await prepare_body(next, work);
        } catch (...) {
            const auto code = detail::recognized(std::current_exception());
            if (!code) first_.observe(std::current_exception());
            made = runtime::failure(
              code.value_or(detail::path_error(errc::invariant_violation)));
        }
        if (made) {
            next.ahead = true;
        } else {
            if (fails_device(made.error())) first_.observe(made.error());
            co_await abandon_body(next);
        }
        co_await work.drain_inline(work.byte_quantum(), work.item_quantum());
        changed_.broadcast();
    }
    // Makes a file's body ahead of its header: its incarnation, and a spare
    // or a fresh file zero-written to its window, under a temporary name
    // beside the name it will take, with both its handles. Nothing names it
    // and no scan reads it until name_body() writes its header at the
    // rotation that takes it. A fresh file is written zeros from its start,
    // so that its header too is written over allocated blocks; a spare keeps
    // what it holds, of its old life, and is zero-written only where it is
    // shorter than the window. Allocated incarnations are burned if unused.
    seastar::future<runtime::result<void>>
    prepare_body(file_slot& slot, codec::cooperative_work& work) {
        const auto& spec = control_.spec_;
        const auto io = control_.limits_;
        auto& files = control_.files_;
        if (!slot.preparation) {
            auto held = budget_.try_reserve(
              byte_count{
                io.operation_bytes.value() + io.execution_bytes.value()});
            if (!held) co_return runtime::failure(held.error());
            if (auto handles = held->try_acquire_handles(2U); !handles)
                co_return runtime::failure(handles.error());
            slot.preparation.emplace(std::move(*held));
        }
        auto checked = co_await control_.owner_.validate(spec);
        if (!checked) co_return checked;
        if (!slot.incarnation) {
            // Its header names a predecessor, as every successor's does.
            const auto layout = local_metadata_layout(
              local_metadata_kind::wal_descriptor,
              byte_count{68},
              byte_count{codec::envelope_prefix_bytes},
              config_.alignment,
              work.policy());
            if (!layout || layout->encoded_bytes() >= config_.capacity_bytes)
                co_return runtime::failure(
                  detail::path_error(errc::invalid_argument));
            if (ids_.busy_ || (ids_.wal_.remaining == 0 && control_.busy_))
                co_return runtime::failure(
                  detail::path_error(errc::queue_full));
            auto id = co_await ids_.allocate_wal(work);
            if (!id) co_return runtime::failure(id.error());
            auto path = local_paths::make(spec.root).value().wal(
              control_.shard_, *id);
            if (!path) co_return runtime::failure(path.error());
            const auto name = local_temporary_name(
              leaf_of(*path), local_publication_generation::make(1).value(), 0);
            if (!name) co_return runtime::failure(name.error());
            auto temporary = local_child_path(local_parent_path(*path), *name);
            if (!temporary) co_return runtime::failure(temporary.error());
            slot.incarnation = *id;
            slot.data_start = runtime::file_position{
              layout->encoded_bytes().value()};
            slot.path = std::move(*path);
            slot.temporary = std::move(*temporary);
        }
        if (admission_stopped_)
            co_return runtime::failure(detail::path_error(errc::closed));
        const auto parent = local_parent_path(*slot.path);
        if (!slot.ancestors_ready) {
            checked = co_await detail::ensure_local_directory(
              files,
              spec,
              local_parent_path(parent),
              leaf_of(parent),
              work,
              latch_);
            if (!checked) co_return checked;
            slot.ancestors_ready = true;
        }
        if (admission_stopped_)
            co_return runtime::failure(detail::path_error(errc::closed));
        std::uint64_t existing = 0;
        if (!slot.file) {
            std::optional<byte_count> taken;
            {
                const auto turn = co_await spares_.turn();
                auto moved = co_await spares_.take(*slot.temporary, work);
                if (!moved) co_return runtime::failure(moved.error());
                taken = *moved;
                if (taken) ++statistics_.spares_taken;
            }
            auto opened = latched(
              latch_,
              co_await files.open(
                *slot.temporary,
                {.access = runtime::file_access::read_write,
                 .create = !taken,
                 .exclusive = !taken}));
            if (!opened) co_return runtime::failure(opened.error());
            slot.file.emplace(std::move(*opened));
            if (
              auto limited = slot.file->limit_write_allocation(
                write_allocation_);
              !limited)
                co_return limited;
            auto geometry = slot.file->geometry();
            if (
              !geometry
              || !geometry->supports_disk_alignment(config_.alignment.bytes()))
                co_return runtime::failure(
                  detail::path_error(errc::invalid_argument));
            // A spare is what its blocks are written to, never past the
            // capacity: whatever a start took in was no larger.
            if (taken)
                existing = std::min(
                             taken->value(), config_.capacity_bytes.value())
                           / config_.alignment.bytes().value()
                           * config_.alignment.bytes().value();
            slot.zeroed_end = existing;
        }
        if (!slot.completion) {
            auto completion = completion_resources::make(
              budget_, *slot.file, config_.completion);
            if (!completion) co_return runtime::failure(completion.error());
            slot.completion.emplace(std::move(*completion));
        }
        if (admission_stopped_)
            co_return runtime::failure(detail::path_error(errc::closed));
        if (!slot.sync) {
            const auto alignment = config_.alignment.bytes().value();
            const auto limit = config_.capacity_bytes.value();
            const auto start = slot.data_start.value();
            const auto window = std::min(
              config_.preallocation_bytes.value(), limit - start);
            const auto end = config_.preallocation_bytes.value() == 0
                               ? 0
                               : (start + window) / alignment * alignment;
            if (end > slot.zeroed_end) {
                if (zero_.empty())
                    zero_ = detail::make_zero_chunk(write_allocation_);
                auto staged = reserve_zero_staging(slot);
                if (!staged) co_return runtime::failure(staged.error());
                auto zeroed = latched(
                  latch_,
                  co_await detail::zero_range(
                    *slot.file,
                    zero_,
                    slot.zeroed_end,
                    end,
                    slot.completion->metadata(),
                    work));
                if (!zeroed) co_return zeroed;
                slot.zeroed_end = end;
            }
            slot.zero_begin = start;
            if (slot.zeroed_end > start) {
                auto opened = co_await files.open(
                  *slot.temporary,
                  {.access = runtime::file_access::read_write,
                   .synchronous = true});
                if (!opened) co_return runtime::failure(opened.error());
                slot.sync.emplace(std::move(*opened));
                if (
                  auto limited = slot.sync->limit_write_allocation(
                    write_allocation_);
                  !limited)
                    co_return limited;
            }
        }
        slot.preparation.reset();
        slot.body = true;
        co_return runtime::result<void>{};
    }
    // What a successor made ahead left once its making failed or stopped:
    // its handles close and its body goes back among the spares when it is
    // whole and they have room, and is unlinked otherwise, with no
    // directory sync; neither is the WAL's failure, which is its caller's
    // to keep (fails_device()). A body that comes back after a crash
    // is a temporary a start takes in as a spare or removes.
    seastar::future<> abandon_body(file_slot& slot) {
        co_await close_slot(slot, true);
        if (slot.file || slot.sync) co_return;
        if (slot.temporary) {
            bool kept = false;
            try {
                if (slot.incarnation) {
                    seastar::abort_source abort;
                    codec::cooperative_work work{
                      codec::limits::defaults(), abort};
                    const auto turn = co_await spares_.turn();
                    const auto moved = co_await spares_.move_in(
                      *slot.temporary, *slot.incarnation, work);
                    kept = moved && *moved;
                    if (kept) static_cast<void>(co_await spares_.settle(work));
                }
                if (!kept)
                    static_cast<void>(latched(
                      latch_,
                      co_await control_.files_.remove_file(*slot.temporary)));
            } catch (...) {
                // Kept, unlinked or not, nothing names it.
                static_cast<void>(detail::recognized_or_rethrown());
            }
        }
        clear_slot(slot);
    }
    // At the rotation that takes a body made ahead: its descriptor, naming
    // `predecessor`, is encoded and written as its header at its start
    // through the synchronized handle, so that the write is durable when it
    // completes; then the body takes its own name and its directory is
    // synced. Only then may the control record pin it. A failed step leaves
    // it unnamed, or named and unpinned, as an inline preparation's failure
    // does; nothing is retried here but a refusal for admission, which
    // changed nothing.
    seastar::future<runtime::result<void>> name_body(
      file_slot& slot,
      local_wal_cursor predecessor,
      codec::cooperative_work& work) {
        slot.retryable = false;
        if (slot.ready) co_return runtime::result<void>{};
        const auto& spec = control_.spec_;
        const auto owner = spec.shard_owner(control_.shard_).value();
        const auto io = control_.limits_;
        auto& files = control_.files_;
        if (!slot.named) {
            auto held = budget_.try_reserve(
              byte_count{
                io.operation_bytes.value() + io.execution_bytes.value()});
            if (!held) {
                slot.retryable = admission_pressure(held.error());
                co_return runtime::failure(held.error());
            }
            if (!slot.descriptor)
                slot.descriptor.emplace(
                  *slot.incarnation,
                  predecessor,
                  config_.alignment,
                  config_.profile,
                  slot.data_start,
                  config_.capacity_bytes);
            const auto header = local_metadata_header::make(
                                  local_metadata_kind::wal_descriptor,
                                  owner,
                                  local_publication_generation::make(1).value())
                                  .value();
            const local_metadata_payload payload{*slot.descriptor};
            auto encoded = co_await encode_local_metadata(
              {header, config_.alignment},
              payload,
              work,
              io.operation_bytes,
              io.charge);
            if (!encoded)
                co_return runtime::failure(
                  detail::path_error(encoded.error().code()));
            if (encoded->bytes.size().value() != slot.data_start.value())
                co_return runtime::failure(
                  detail::path_error(errc::invariant_violation));
            slot.head.emplace(*slot.incarnation, encoded->digest);
            auto& through = slot.sync ? *slot.sync : *slot.file;
            auto written = latched(
              latch_,
              co_await through.write(
                runtime::file_position{}, std::move(encoded->bytes)));
            if (!written) co_return runtime::failure(written.error());
            if (written->value() != slot.data_start.value())
                co_return runtime::failure(
                  detail::path_error(errc::io_failure));
            if (!slot.sync) {
                auto synced = latched(
                  latch_,
                  co_await slot.file->flush(slot.completion->metadata()));
                if (!synced) co_return synced;
            }
            if (slot.temporary) {
                auto renamed = latched(
                  latch_,
                  co_await files.rename(
                    *slot.temporary,
                    *slot.path,
                    runtime::file_rename_policy::no_replace));
                if (!renamed) co_return renamed;
                slot.temporary.reset();
            }
            const auto parent = local_parent_path(*slot.path);
            if (
              auto inspected = co_await inspect_local_path(
                files, spec.root, parent, runtime::file_kind::directory, work);
              !inspected)
                co_return inspected;
            auto opened = co_await files.open_directory(parent);
            if (!opened) co_return runtime::failure(opened.error());
            auto directory = std::move(*opened);
            runtime::first_failure failed;
            try {
                failed.observe(latched(latch_, co_await directory.sync()));
            } catch (...) {
                failed.observe(std::current_exception());
            }
            try {
                failed.observe(co_await directory.close());
            } catch (...) {
                failed.observe(std::current_exception());
            }
            if (auto done = detail::settled(failed); !done) co_return done;
            slot.named = true;
        }
        slot.verified = true;
        slot.body = false;
        slot.ready = true;
        co_return runtime::result<void>{};
    }

    // Starts zero-writing the next extension of the current file when its
    // zero-written range no longer reaches far enough past the reservations.
    // It begins after every write already issued, so it never overwrites
    // frames; ordinary writes wait for it.
    void maybe_extend() noexcept {
        const auto step = config_.preallocation_extension_bytes.value();
        if (
          step == 0 || extension_ || extending_ || plain_waiting_ || rotation_
          || !positions_ || dispatcher_stopping_ || admission_stopped_
          || first_.failed())
            return;
        auto& slot = current_file();
        if (!slot.sync || !slot.file) return;
        const auto alignment = config_.alignment.bytes().value();
        const auto limit = config_.capacity_bytes.value();
        const auto reserved = positions_->reserved.position().value();
        if (slot.zeroed_end > reserved && slot.zeroed_end - reserved >= step)
            return;
        const auto begin = std::max(slot.zeroed_end, slot.issued_end);
        if (begin >= limit) return;
        const auto length = std::max(step / alignment, std::uint64_t{1})
                            * alignment;
        const auto end = std::min(limit, begin + std::min(length, limit));
        extending_ = true;
        try {
            extension_.emplace(extend_window(slot, begin, end));
        } catch (...) {
            // Only speed depends on the extension; try again later.
            extending_ = false;
        }
    }

    // Zero-writes [begin, end), makes it durable and only then admits
    // synchronized writes there. Durability of the zeros is only for speed:
    // a synchronized write makes its own blocks durable either way.
    seastar::future<>
    extend_window(file_slot& slot, std::uint64_t begin, std::uint64_t end) {
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        runtime::first_failure failed;
        // Only speed depends on an extension: one the budget cannot stage
        // now is tried again later.
        auto staged = reserve_zero_staging(slot);
        if (!staged) {
            extending_ = false;
            changed_.broadcast();
            co_return;
        }
        try {
            failed.observe(latched(
              latch_,
              co_await detail::zero_fill(*slot.file, zero_, begin, end, work)));
            // Each handle sizes the file once, when opened, and resizes it
            // to the end of any write it believes extends the file. Set the
            // synchronized handle's size to the new end first, while no
            // write is past it, so it never cuts what this handle wrote.
            if (!failed.failed())
                failed.observe(
                  latched(latch_, co_await slot.sync->truncate(end)));
            if (!failed.failed()) {
                auto synced = latched(latch_, co_await slot.file->flush());
                if (!synced && synced.error().code() != errc::queue_full)
                    failed.observe(synced);
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        if (failed.exception())
            first_.observe(failed.exception());
        else if (failed.error())
            first_.observe(*failed.error());
        else {
            if (begin > slot.zeroed_end) slot.zero_begin = begin;
            slot.zeroed_end = end;
            ++statistics_.extensions;
        }
        extending_ = false;
        changed_.broadcast();
    }

    workload_reservation held_;
    control_type& control_;
    allocator_type& ids_;
    workload_budget& budget_;
    wal_writer_config config_;
    local_spares<Backend, model::wal_incarnation_id> spares_;
    byte_count write_allocation_;
    seastar::lw_shared_ptr<wal_captured_boundary::lifetime> lifetime_;
    detail::wal_descriptor_queue inflight_;
    std::array<file_slot, 2> slots_;
    std::size_t active_slot_{0};
    std::optional<rotation_state> rotation_;
    std::optional<wal_writer_positions> positions_;
    runtime::first_failure first_;
    // See share_device_latch().
    device_latch_ptr latch_;
    wal_writer_statistics statistics_;
    std::uint64_t reserved_members_{0};
    seastar::abort_source dispatch_abort_;
    codec::cooperative_work dispatch_work_{
      codec::limits::defaults(), dispatch_abort_};
    seastar::condition_variable changed_;
    seastar::promise<> dispatcher_started_;
    std::optional<seastar::future<>> dispatcher_;
    // The successor being made ahead, joined by the rotation that takes it
    // and by close, which aborts its work.
    std::optional<seastar::future<>> ahead_;
    bool joining_ahead_{false};
    seastar::abort_source ahead_abort_;
    // Background extension of the current file's zero-written range, joined
    // by the dispatcher; it holds the ordinary-write slot while running.
    std::optional<seastar::future<>> extension_;
    bool extending_{false}, plain_waiting_{false};
    bytes::fragmented_buffer zero_;
    seastar::gate operations_;
    bool started_{false}, active_{false}, preflight_busy_{false};
    bool closing_{false}, closed_{false}, operations_closed_{false};
    bool rotation_busy_{false};
    seastar::optimized_optional<seastar::abort_source::subscription>
      shutdown_subscription_;
    bool shutdown_bound_{false}, admission_stopped_{false};
    bool dispatcher_stopping_{false}, barrier_busy_{false},
      prefix_failed_{false};
    wal_start_intent intent_{wal_start_intent::known_unactivated};
    // Chain files the shard holds; see retention().
    retained_wal retained_;
    // The recovered head's fresh barrier completed.
    bool recovered_flushed_{false};
};
} // namespace kwaque::storage
