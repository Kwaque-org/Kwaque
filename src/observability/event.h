#ifndef KWAQUE_SRC_OBSERVABILITY_EVENT_H_
#define KWAQUE_SRC_OBSERVABILITY_EVENT_H_

#include "src/base/names.h"
#include "src/resource/workload_class.h"
#include "src/runtime/error.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"

#include <array>
#include <bit>
#include <compare>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <utility>

namespace kwaque::observability {

inline constexpr std::uint32_t event_schema_version{1};
inline constexpr std::size_t event_fields_max{8};
inline constexpr std::size_t event_name_bytes_max{48};
inline constexpr std::size_t event_field_name_bytes_max{32};
inline constexpr std::size_t event_text_bytes_max{96};
inline constexpr std::size_t event_encoded_bytes_max{1'024};
inline constexpr std::size_t canonical_event_fixed_encoded_size{38};
inline constexpr std::size_t canonical_event_field_fixed_encoded_size{6};

enum class event_kind : std::uint16_t {
    runtime_state_changed = 1,
    resource_group_state_changed = 2,
    queue_admission = 3,
    timer_completion = 4,
    file_completion = 5,
    network_delivery = 6,
    dns_completion = 7,
    fault_decision = 8,
    // State changes: never dropped.
    readiness_changed = 9,
    // Samples of one request each: at most one a second of each kind on a
    // shard, the next one admitted carrying how many were dropped.
    append_refused = 10,
    // A state change, never dropped: a storage device's broker-wide state.
    device_state_changed = 11,
    // The metadata took something away, or ended what could have gone on: never
    // dropped.
    metadata_decision = 12,
    // A client changed a topic, or the broker took a step of what that asked
    // for: never dropped.
    metadata_command = 13,
};

[[nodiscard]] constexpr bool
event_kind_is_rate_bounded(event_kind kind) noexcept {
    return kind == event_kind::append_refused;
}

// The highest event kind; kinds are numbered from 1 with no gap.
inline constexpr std::uint16_t event_kind_count{13};

// Each rate-bounded kind's place among them, in kind order.
[[nodiscard]] constexpr std::size_t
event_rate_bound_slot(event_kind kind) noexcept {
    std::size_t slot = 0;
    for (std::uint16_t value = 1; value < static_cast<std::uint16_t>(kind);
         ++value) {
        slot += event_kind_is_rate_bounded(static_cast<event_kind>(value)) ? 1U
                                                                           : 0U;
    }
    return slot;
}

inline constexpr std::size_t event_rate_bounded_kinds{
  event_rate_bound_slot(static_cast<event_kind>(event_kind_count + 1U))};

enum class event_severity : std::uint8_t {
    trace = 1,
    debug = 2,
    info = 3,
    warning = 4,
    error = 5,
};

enum class event_field_type : std::uint8_t {
    signed_integer = 1,
    unsigned_integer = 2,
    boolean = 3,
    bounded_string = 4,
    stable_id = 5,
    // A 16-octet object identity, printed in the RFC 9562 text form.
    object_id = 6,
};

enum class event_field_key : std::uint16_t {
    state = 1,
    outcome = 2,
    operation = 3,
    reason = 4,
    bytes = 5,
    items = 6,
    duration_ns = 7,
    stable_id = 8,
    occurrence = 9,
    limit = 10,
    expected = 11,
    actual = 12,
    delta = 13,
    enabled = 14,
    // How many events of this kind the shard dropped since the last one it
    // emitted. Only the event sequence adds it.
    suppressed = 15,
    topic_id = 16,
    range_id = 17,
    // A set of readiness reasons, one bit each.
    reasons = 18,
    // A storage device, by its index in the configured device list.
    device = 19,
    // A metadata group, by the vnode's number.
    vnode = 20,
};

[[nodiscard]] constexpr std::optional<event_field_type>
event_field_type_for(event_field_key key) noexcept {
    switch (key) {
    case event_field_key::state:
    case event_field_key::outcome:
    case event_field_key::operation:
    case event_field_key::reason:
        return event_field_type::bounded_string;
    case event_field_key::bytes:
    case event_field_key::items:
    case event_field_key::duration_ns:
    case event_field_key::occurrence:
    case event_field_key::limit:
    case event_field_key::expected:
    case event_field_key::actual:
    case event_field_key::suppressed:
    case event_field_key::reasons:
    case event_field_key::device:
    case event_field_key::vnode:
        return event_field_type::unsigned_integer;
    case event_field_key::stable_id:
        return event_field_type::stable_id;
    case event_field_key::topic_id:
    case event_field_key::range_id:
        return event_field_type::object_id;
    case event_field_key::delta:
        return event_field_type::signed_integer;
    case event_field_key::enabled:
        return event_field_type::boolean;
    }
    return std::nullopt;
}

// The mask is never encoded: an event names each field by its key.
using event_field_mask = std::uint32_t;

[[nodiscard]] constexpr event_field_mask
event_field_bit(event_field_key key) noexcept {
    const auto value = static_cast<std::uint16_t>(key);
    return value == 0 || value > 32U ? event_field_mask{0}
                                     : static_cast<event_field_mask>(
                                         event_field_mask{1} << (value - 1U));
}

template<typename... Keys>
[[nodiscard]] consteval event_field_mask event_field_mask_of(Keys... keys) {
    return static_cast<event_field_mask>(
      (event_field_mask{0} | ... | event_field_bit(keys)));
}

[[nodiscard]] constexpr event_field_mask
allowed_event_fields(event_kind kind) noexcept {
    switch (kind) {
    case event_kind::runtime_state_changed:
        return event_field_mask_of(
          event_field_key::state,
          event_field_key::operation,
          event_field_key::reason);
    case event_kind::resource_group_state_changed:
        return event_field_mask_of(
          event_field_key::state,
          event_field_key::operation,
          event_field_key::reason,
          event_field_key::items,
          event_field_key::limit);
    case event_kind::queue_admission:
        return event_field_mask_of(
          event_field_key::outcome,
          event_field_key::operation,
          event_field_key::reason,
          event_field_key::bytes,
          event_field_key::items,
          event_field_key::duration_ns,
          event_field_key::limit);
    case event_kind::timer_completion:
        return event_field_mask_of(
          event_field_key::outcome,
          event_field_key::operation,
          event_field_key::reason,
          event_field_key::duration_ns,
          event_field_key::stable_id);
    case event_kind::file_completion:
    case event_kind::network_delivery:
        return event_field_mask_of(
          event_field_key::outcome,
          event_field_key::operation,
          event_field_key::reason,
          event_field_key::bytes,
          event_field_key::duration_ns,
          event_field_key::stable_id);
    case event_kind::dns_completion:
        return event_field_mask_of(
          event_field_key::outcome,
          event_field_key::operation,
          event_field_key::reason,
          event_field_key::items,
          event_field_key::duration_ns,
          event_field_key::stable_id);
    case event_kind::fault_decision:
        return event_field_mask_of(
          event_field_key::outcome,
          event_field_key::operation,
          event_field_key::reason,
          event_field_key::duration_ns,
          event_field_key::stable_id,
          event_field_key::occurrence,
          event_field_key::limit,
          event_field_key::expected,
          event_field_key::actual,
          event_field_key::delta,
          event_field_key::enabled);
    case event_kind::readiness_changed:
        return event_field_mask_of(
          event_field_key::state, event_field_key::reasons);
    case event_kind::append_refused:
        return event_field_mask_of(
          event_field_key::outcome,
          event_field_key::operation,
          event_field_key::bytes,
          event_field_key::items,
          event_field_key::suppressed,
          event_field_key::topic_id,
          event_field_key::range_id);
    case event_kind::device_state_changed:
        return event_field_mask_of(
          event_field_key::state,
          event_field_key::reason,
          event_field_key::device);
    case event_kind::metadata_decision:
        // The offsets that it was about are from `expected` to `actual`: for
        // what raises a range's start, that start before it and after it. The
        // occurrence is its command's place in its group's log.
        return event_field_mask_of(
          event_field_key::operation,
          event_field_key::reason,
          event_field_key::range_id,
          event_field_key::items,
          event_field_key::bytes,
          event_field_key::expected,
          event_field_key::actual,
          event_field_key::occurrence);
    case event_kind::metadata_command:
        // The occurrence is the command's place in its group's log. One that
        // compared something that had changed says what it expected and what
        // was there.
        return event_field_mask_of(
          event_field_key::operation,
          event_field_key::outcome,
          event_field_key::topic_id,
          event_field_key::range_id,
          event_field_key::vnode,
          event_field_key::occurrence,
          event_field_key::expected,
          event_field_key::actual);
    }
    return 0;
}

[[nodiscard]] constexpr bool
event_field_is_allowed(event_kind kind, event_field_key key) noexcept {
    const auto bit = event_field_bit(key);
    return bit != 0 && (allowed_event_fields(kind) & bit) != 0;
}

enum class event_public_text : std::uint16_t {
    state_starting = 1,
    state_ready = 2,
    state_stopping = 3,
    state_stopped = 4,
    state_failed = 5,
    outcome_accepted = 6,
    outcome_completed = 7,
    outcome_rejected = 8,
    outcome_failed = 9,
    outcome_aborted = 10,
    outcome_dropped = 11,
    outcome_delayed = 12,
    outcome_applied = 13,
    outcome_skipped = 14,
    operation_environment_start = 15,
    operation_environment_stop = 16,
    operation_resource_group_create = 17,
    operation_queue_admission = 18,
    operation_timer_wait = 19,
    operation_file_open = 20,
    operation_file_read = 21,
    operation_file_write = 22,
    operation_file_flush = 23,
    operation_file_truncate = 24,
    operation_file_close = 25,
    operation_network_bind = 26,
    operation_network_connect = 27,
    operation_network_accept = 28,
    operation_network_read = 29,
    operation_network_write = 30,
    operation_network_close = 31,
    operation_network_delivery = 32,
    operation_dns_resolve = 33,
    operation_fault_evaluate = 34,
    reason_invalid_argument = 35,
    reason_out_of_range = 36,
    reason_malformed_data = 37,
    reason_unavailable = 38,
    reason_aborted = 39,
    reason_closed = 40,
    reason_timed_out = 41,
    reason_resource_exhausted = 42,
    reason_queue_full = 43,
    reason_wrong_shard = 44,
    reason_io_failure = 45,
    reason_network_failure = 46,
    reason_dns_failure = 47,
    reason_fault_injected = 48,
    reason_replay_divergence = 49,
    reason_invariant_violation = 50,
    reason_truncated_data = 51,
    reason_not_found = 52,
    reason_already_exists = 53,
    reason_permission_denied = 54,
    reason_directory_not_empty = 55,
    reason_is_a_directory = 56,
    reason_not_a_directory = 57,
    reason_corrupt_data = 58,
    reason_wrong_context = 59,
    reason_unsupported_format = 60,
    state_not_ready = 61,
    // The steps of the append admission chain, in chain order.
    operation_envelope_size = 62,
    operation_ingress_memory = 63,
    operation_stream_window = 64,
    operation_range_queue = 65,
    operation_shard_capacity = 66,
    operation_forwarded_traffic = 67,
    operation_storage_pressure = 68,
    // The definite append refusals, in code order (203 to 223).
    outcome_batch_id_conflict = 69,
    outcome_stale = 70,
    outcome_sequence_gap = 71,
    outcome_window_exceeded = 72,
    outcome_unknown_stream = 73,
    outcome_stream_sealed = 74,
    outcome_stream_failed = 75,
    outcome_producer_fenced = 76,
    outcome_invalid_ack_floor = 77,
    outcome_stream_limit = 78,
    outcome_topic_sealed = 79,
    outcome_not_found = 80,
    outcome_misrouted_key = 81,
    outcome_stale_route = 82,
    outcome_no_space = 83,
    outcome_too_large = 84,
    outcome_invalid_batch = 85,
    outcome_timed_out_before_acceptance = 86,
    outcome_aborted_before_acceptance = 87,
    outcome_closed = 88,
    outcome_unknown_producer = 89,
    // A storage device's states, and what caused each.
    state_in_service = 90,
    state_low = 91,
    state_full = 92,
    state_stale = 93,
    state_set_aside = 94,
    reason_space = 95,
    reason_quota = 96,
    reason_inodes = 97,
    reason_unsampled = 98,
    reason_io_error = 99,
    reason_read_only = 100,
    reason_gone = 101,
    reason_permission = 102,
    // What the metadata decided, and why.
    operation_expire_segments = 103,
    operation_trim_range = 104,
    operation_declare_lost = 105,
    operation_expire_producers = 106,
    operation_begin_roll = 107,
    reason_retention_time = 108,
    reason_retention_bytes = 109,
    reason_retention_time_and_bytes = 110,
    reason_operator_request = 111,
    reason_idle = 112,
    reason_memory = 113,
    reason_idle_age = 114,
    reason_admin = 115,
    reason_policy = 116,
    reason_device_low = 117,
    reason_device_stalled = 118,
    // What a command did to a topic, or was answered.
    operation_create_topic = 119,
    operation_seal_topic = 120,
    operation_topic_sealed = 121,
    operation_delete_topic = 122,
    operation_purge_topic = 123,
    operation_alter_topic_policy = 124,
    operation_seal_range = 125,
    operation_delete_range = 126,
    operation_update_range_policy = 127,
    outcome_stale_epoch = 128,
    outcome_illegal_transition = 129,
    outcome_name_taken = 130,
    outcome_outcome_unknown = 131,
};

struct event_text_descriptor final {
    event_public_text id;
    event_field_key role;
    std::string_view value;

    bool operator==(const event_text_descriptor&) const = default;
};

struct event_descriptor final {
    event_kind kind;
    std::string_view name;
    event_field_mask allowed_fields;

    bool operator==(const event_descriptor&) const = default;
};

struct event_field_descriptor final {
    event_field_key key;
    std::string_view name;
    event_field_type type;

    bool operator==(const event_field_descriptor&) const = default;
};

[[nodiscard]] constexpr bool
event_name_is_valid(std::string_view name, std::size_t maximum_bytes) noexcept {
    return is_lowercase_name(name, maximum_bytes);
}

[[nodiscard]] const event_descriptor* descriptor_for(event_kind kind) noexcept;
[[nodiscard]] const event_field_descriptor*
descriptor_for(event_field_key key) noexcept;
[[nodiscard]] std::span<const event_descriptor> event_descriptors() noexcept;
[[nodiscard]] std::span<const event_field_descriptor>
event_field_descriptors() noexcept;
[[nodiscard]] const event_text_descriptor*
descriptor_for(event_public_text text) noexcept;
[[nodiscard]] std::span<const event_text_descriptor>
event_text_descriptors() noexcept;
[[nodiscard]] std::optional<event_public_text>
event_reason_for(errc reason) noexcept;

struct event_codec_access;

class event_text final {
public:
    constexpr event_text() noexcept = default;

    [[nodiscard]] static runtime::result<event_text>
    make(event_public_text value) noexcept;

    [[nodiscard]] constexpr std::string_view value() const noexcept {
        return {storage_.data(), size_};
    }
    [[nodiscard]] constexpr bool valid() const noexcept { return size_ != 0; }

    bool operator==(const event_text&) const = default;

private:
    friend class event_field_value;
    friend struct event_codec_access;

    [[nodiscard]] static runtime::result<event_text>
    decode(event_field_key role, std::string_view value) noexcept;

    std::array<char, event_text_bytes_max> storage_{};
    event_field_key role_{static_cast<event_field_key>(0)};
    std::uint8_t size_{0};
};

class event_stable_id final {
public:
    [[nodiscard]] static runtime::result<event_stable_id>
    make(std::uint64_t value) noexcept;

    [[nodiscard]] constexpr std::uint64_t value() const noexcept {
        return value_;
    }

    auto operator<=>(const event_stable_id&) const = default;

private:
    friend class event_field_value;

    constexpr explicit event_stable_id(std::uint64_t value) noexcept
      : value_(value) {}

    std::uint64_t value_;
};

inline constexpr std::size_t event_object_id_bytes{16};

// An object identity as its 16 octets in canonical order. The nil identity is
// never an object's.
class event_object_id final {
public:
    using octets_type = std::array<std::uint8_t, event_object_id_bytes>;

    [[nodiscard]] static runtime::result<event_object_id>
    make(std::span<const std::uint8_t, event_object_id_bytes> octets) noexcept;

    [[nodiscard]] constexpr const octets_type& octets() const noexcept {
        return octets_;
    }

    auto operator<=>(const event_object_id&) const = default;

private:
    friend class event_field_value;

    constexpr explicit event_object_id(const octets_type& octets) noexcept
      : octets_(octets) {}

    octets_type octets_;
};

class event_field_value final {
public:
    constexpr event_field_value() noexcept = default;

    [[nodiscard]] static constexpr event_field_value
    from_signed(std::int64_t value) noexcept {
        return event_field_value{
          event_field_type::signed_integer,
          std::bit_cast<std::uint64_t>(value)};
    }
    [[nodiscard]] static constexpr event_field_value
    from_unsigned(std::uint64_t value) noexcept {
        return event_field_value{event_field_type::unsigned_integer, value};
    }
    [[nodiscard]] static constexpr event_field_value
    from_boolean(bool value) noexcept {
        return event_field_value{
          event_field_type::boolean, static_cast<std::uint64_t>(value)};
    }
    [[nodiscard]] static constexpr event_field_value
    from_text(event_text value) noexcept {
        return event_field_value{std::move(value)};
    }
    [[nodiscard]] static constexpr event_field_value
    from_stable_id(event_stable_id value) noexcept {
        return event_field_value{event_field_type::stable_id, value.value()};
    }
    // The octets live in the text storage, so no field grows.
    [[nodiscard]] static constexpr event_field_value
    from_object_id(const event_object_id& value) noexcept {
        event_field_value result{event_field_type::object_id, 0};
        for (std::size_t index = 0; index < event_object_id_bytes; ++index) {
            result.text_.storage_[index] = static_cast<char>(
              value.octets()[index]);
        }
        return result;
    }

    [[nodiscard]] constexpr event_field_type type() const noexcept {
        return type_;
    }
    [[nodiscard]] constexpr std::size_t encoded_payload_size() const noexcept {
        switch (type_) {
        case event_field_type::boolean:
            return 1;
        case event_field_type::bounded_string:
            return text_.value().size();
        case event_field_type::signed_integer:
        case event_field_type::unsigned_integer:
        case event_field_type::stable_id:
            return sizeof(std::uint64_t);
        case event_field_type::object_id:
            return event_object_id_bytes;
        }
        return 0;
    }
    [[nodiscard]] constexpr std::optional<std::int64_t>
    as_signed() const noexcept {
        return type_ == event_field_type::signed_integer
                 ? std::optional{std::bit_cast<std::int64_t>(numeric_)}
                 : std::nullopt;
    }
    [[nodiscard]] constexpr std::optional<std::uint64_t>
    as_unsigned() const noexcept {
        return type_ == event_field_type::unsigned_integer
                 ? std::optional{numeric_}
                 : std::nullopt;
    }
    [[nodiscard]] constexpr std::optional<bool> as_boolean() const noexcept {
        return type_ == event_field_type::boolean ? std::optional{numeric_ != 0}
                                                  : std::nullopt;
    }
    [[nodiscard]] constexpr std::optional<std::string_view>
    as_text() const noexcept {
        return type_ == event_field_type::bounded_string
                 ? std::optional{text_.value()}
                 : std::nullopt;
    }
    [[nodiscard]] constexpr std::optional<event_field_key>
    text_role() const noexcept {
        return type_ == event_field_type::bounded_string
                 ? std::optional{text_.role_}
                 : std::nullopt;
    }
    [[nodiscard]] constexpr std::optional<event_stable_id>
    as_stable_id() const noexcept {
        return type_ == event_field_type::stable_id
                 ? std::optional{event_stable_id{numeric_}}
                 : std::nullopt;
    }
    [[nodiscard]] constexpr std::optional<event_object_id>
    as_object_id() const noexcept {
        if (type_ != event_field_type::object_id) {
            return std::nullopt;
        }
        event_object_id::octets_type octets{};
        for (std::size_t index = 0; index < event_object_id_bytes; ++index) {
            octets[index] = static_cast<std::uint8_t>(text_.storage_[index]);
        }
        return event_object_id{octets};
    }

    bool operator==(const event_field_value&) const = default;

private:
    constexpr event_field_value(
      event_field_type type, std::uint64_t numeric) noexcept
      : type_(type)
      , numeric_(numeric) {}
    constexpr explicit event_field_value(event_text text) noexcept
      : type_(event_field_type::bounded_string)
      , text_(std::move(text)) {}

    event_field_type type_{event_field_type::signed_integer};
    std::uint64_t numeric_{0};
    event_text text_{};
};

struct event_field final {
    event_field_key key{static_cast<event_field_key>(0)};
    event_field_value value{};

    bool operator==(const event_field&) const = default;
};

template<event_kind Kind, event_field_key Key>
requires(
  event_field_is_allowed(Kind, Key)
  && event_field_type_for(Key) == event_field_type::signed_integer)
[[nodiscard]] constexpr event_field
make_event_field(std::int64_t value) noexcept {
    return event_field{
      .key = Key, .value = event_field_value::from_signed(value)};
}

// The sequence alone writes `suppressed`, so an emitter cannot.
template<event_kind Kind, event_field_key Key>
requires(
  event_field_is_allowed(Kind, Key) && Key != event_field_key::suppressed
  && event_field_type_for(Key) == event_field_type::unsigned_integer)
[[nodiscard]] constexpr event_field
make_event_field(std::uint64_t value) noexcept {
    return event_field{
      .key = Key, .value = event_field_value::from_unsigned(value)};
}

template<event_kind Kind, event_field_key Key>
requires(
  event_field_is_allowed(Kind, Key)
  && event_field_type_for(Key) == event_field_type::boolean)
[[nodiscard]] constexpr event_field make_event_field(bool value) noexcept {
    return event_field{
      .key = Key, .value = event_field_value::from_boolean(value)};
}

template<event_kind Kind, event_field_key Key>
requires(
  event_field_is_allowed(Kind, Key)
  && event_field_type_for(Key) == event_field_type::stable_id)
[[nodiscard]] constexpr event_field
make_event_field(event_stable_id value) noexcept {
    return event_field{
      .key = Key, .value = event_field_value::from_stable_id(value)};
}

template<event_kind Kind, event_field_key Key>
requires(
  event_field_is_allowed(Kind, Key)
  && event_field_type_for(Key) == event_field_type::object_id)
[[nodiscard]] constexpr event_field
make_event_field(const event_object_id& value) noexcept {
    return event_field{
      .key = Key, .value = event_field_value::from_object_id(value)};
}

template<event_kind Kind, event_field_key Key>
requires(
  event_field_is_allowed(Kind, Key)
  && event_field_type_for(Key) == event_field_type::bounded_string)
[[nodiscard]] runtime::result<event_field>
make_event_field(event_public_text value) noexcept {
    const auto* descriptor = descriptor_for(value);
    if (descriptor == nullptr || descriptor->role != Key) {
        return runtime::failure(
          runtime::operation_error{
            errc::invalid_argument, runtime::operation_kind::observability});
    }
    auto text = event_text::make(value);
    if (!text) {
        return runtime::failure(text.error());
    }
    return event_field{
      .key = Key, .value = event_field_value::from_text(std::move(*text))};
}

class event_shard final {
public:
    [[nodiscard]] constexpr std::uint32_t value() const noexcept {
        return value_;
    }

    auto operator<=>(const event_shard&) const = default;

private:
    friend struct event_codec_access;
    friend class event_sequence;

    constexpr explicit event_shard(std::uint32_t value) noexcept
      : value_(value) {}
    [[nodiscard]] static constexpr event_shard
    from_owner(runtime::owner_shard owner) noexcept {
        return event_shard{static_cast<std::uint32_t>(owner.value())};
    }

    std::uint32_t value_;
};

struct event_request_context final {
    event_kind kind;
    event_severity severity;
    runtime::monotonic_time monotonic;
    runtime::wall_time wall;
    resource::workload_class workload;

    bool operator==(const event_request_context&) const = default;
};

[[nodiscard]] runtime::result<void>
validate_event_encoded_size(std::size_t bytes) noexcept;

class event_request;
class event_sequence;

class event final {
public:
    event(const event&) = default;
    event& operator=(const event&) = default;
    event(event&&) noexcept = default;
    event& operator=(event&&) noexcept = default;

    [[nodiscard]] constexpr std::uint32_t schema_version() const noexcept {
        return event_schema_version;
    }
    [[nodiscard]] constexpr event_kind kind() const noexcept { return kind_; }
    [[nodiscard]] std::string_view name() const noexcept;
    [[nodiscard]] constexpr event_severity severity() const noexcept {
        return severity_;
    }
    [[nodiscard]] constexpr runtime::monotonic_time monotonic() const noexcept {
        return monotonic_;
    }
    [[nodiscard]] constexpr runtime::wall_time wall() const noexcept {
        return wall_;
    }
    [[nodiscard]] constexpr event_shard shard() const noexcept {
        return shard_;
    }
    [[nodiscard]] constexpr resource::workload_class workload() const noexcept {
        return workload_;
    }
    [[nodiscard]] constexpr std::uint64_t sequence() const noexcept {
        return sequence_;
    }
    [[nodiscard]] constexpr std::span<const event_field>
    fields() const noexcept {
        return {fields_.data(), field_count_};
    }
    [[nodiscard]] constexpr std::size_t encoded_size() const noexcept {
        return encoded_size_;
    }

    bool operator==(const event&) const = default;

private:
    friend struct event_codec_access;
    friend class event_sequence;

    [[nodiscard]] static runtime::result<event> make(
      const event_request_context& context,
      event_shard shard,
      std::uint64_t sequence,
      std::span<const event_field> fields) noexcept;
    [[nodiscard]] static event from_request(
      const event_request& request,
      event_shard shard,
      std::uint64_t sequence,
      std::uint64_t suppressed = 0) noexcept;

    event(
      const event_request_context& context,
      event_shard shard,
      std::uint64_t sequence) noexcept;

    event_kind kind_;
    event_severity severity_;
    runtime::monotonic_time monotonic_;
    runtime::wall_time wall_;
    event_shard shard_;
    resource::workload_class workload_;
    std::uint64_t sequence_;
    std::array<event_field, event_fields_max> fields_{};
    std::uint16_t encoded_size_{0};
    std::uint8_t field_count_{0};
};

class event_request final {
public:
    [[nodiscard]] static runtime::result<event_request> make(
      const event_request_context& context,
      std::span<const event_field> fields) noexcept;

    event_request(const event_request&) = default;
    event_request& operator=(const event_request&) = default;
    event_request(event_request&&) noexcept = default;
    event_request& operator=(event_request&&) noexcept = default;

    [[nodiscard]] constexpr std::uint32_t schema_version() const noexcept {
        return event_schema_version;
    }
    [[nodiscard]] constexpr event_kind kind() const noexcept {
        return context_.kind;
    }
    [[nodiscard]] std::string_view name() const noexcept;
    [[nodiscard]] constexpr event_severity severity() const noexcept {
        return context_.severity;
    }
    [[nodiscard]] constexpr runtime::monotonic_time monotonic() const noexcept {
        return context_.monotonic;
    }
    [[nodiscard]] constexpr runtime::wall_time wall() const noexcept {
        return context_.wall;
    }
    [[nodiscard]] constexpr resource::workload_class workload() const noexcept {
        return context_.workload;
    }
    [[nodiscard]] constexpr std::span<const event_field>
    fields() const noexcept {
        return {fields_.data(), field_count_};
    }
    // The event's size before its sequence adds a suppressed count: the
    // event of a rate-bounded kind may be that field's size larger.
    [[nodiscard]] constexpr std::size_t encoded_size() const noexcept {
        return encoded_size_;
    }

    bool operator==(const event_request&) const = default;

private:
    friend class event;

    explicit event_request(const event_request_context& context) noexcept
      : context_(context) {}

    // An emitter's request leaves room for a suppressed count and may not
    // carry one; a decoded event carries what its sequence added.
    [[nodiscard]] static runtime::result<event_request> build(
      const event_request_context& context,
      std::span<const event_field> fields,
      bool decoded) noexcept;

    event_request_context context_;
    std::array<event_field, event_fields_max> fields_{};
    std::uint16_t encoded_size_{0};
    std::uint8_t field_count_{0};
};

} // namespace kwaque::observability

#endif // KWAQUE_SRC_OBSERVABILITY_EVENT_H_
