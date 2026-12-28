#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/envelope_decode.h"
#include "src/codec/error.h"
#include "src/codec/limits.h"
#include "src/raft/journal_internal.h"
#include "src/runtime/file_position.h"
#include "src/storage/format_internal.h"
#include "src/storage/page_internal.h"

#include <seastar/core/byteorder.hh>
#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::raft {
namespace {
using detail::common_bytes;
using detail::entries_head_bytes;
using detail::entry_head_bytes;
using detail::holds;
using detail::journal_context;
using detail::journal_error;
using detail::padded;
using detail::voter_bytes;
using detail::wire_reader;
using kind = journal_record_kind;

wire_reader reader(
  std::span<const char> bytes,
  codec::field_context c,
  journal_field field) noexcept {
    return wire_reader{bytes, c, static_cast<std::uint16_t>(field)};
}

// The common header as it lies there, whatever it says.
struct raw_common final {
    std::uint16_t kind, flags;
    std::uint32_t shard;
    std::optional<journal_incarnation_id> file;
    std::uint64_t position, certified_end;
    std::uint32_t payload, padding;
};
raw_common common_head(wire_reader& in) noexcept {
    raw_common of{};
    of.kind = in.number<std::uint16_t>();
    of.flags = in.number<std::uint16_t>();
    of.shard = in.number<std::uint32_t>();
    of.file = in.maybe<journal_incarnation_id>();
    of.position = in.number<std::uint64_t>();
    of.certified_end = in.number<std::uint64_t>();
    of.payload = in.number<std::uint32_t>();
    of.padding = in.number<std::uint32_t>();
    return of;
}

codec::result<detail::common_fields> read_common(
  std::span<const char> bytes,
  storage::storage_alignment alignment,
  codec::field_context c) noexcept {
    auto in = reader(bytes, c, journal_field::common);
    detail::common_fields of{};
    of.kind = static_cast<kind>(
      in.code(static_cast<std::uint16_t>(kind::footer)));
    const auto flags = in.number<std::uint16_t>();
    in.require(flags <= 1, sizeof(flags));
    of.ends_write = flags != 0;
    of.shard = in.number<std::uint32_t>();
    of.file = in.maybe<journal_incarnation_id>();
    of.position = runtime::file_position{in.number<std::uint64_t>()};
    of.certified_end = runtime::file_position{in.number<std::uint64_t>()};
    of.payload = in.number<std::uint32_t>();
    in.require(of.payload <= journal_payload_bytes_max.value(), 4);
    of.padding = in.number<std::uint32_t>();
    of.chain = in.digest<entry_chain>();
    in.require(holds(of, alignment), common_bytes);
    if (auto sound = in.outcome(); !sound) return codec::failure(sound.error());
    return of;
}
// The envelope's body is the record it states, padded as its place asks.
codec::result<model::file_byte_span> read_extent(
  const detail::common_fields& of,
  byte_count body,
  storage::storage_alignment alignment,
  const codec::limits& policy,
  codec::field_context c) noexcept {
    const auto layout = detail::record_layout(
      of.payload, alignment, of.position, of.ends_write, policy);
    if (
      !layout || layout->body_bytes() != body
      || layout->padding_bytes().value() != of.padding)
        return codec::failure(journal_error(
          !layout && layout.error() == errc::resource_exhausted
            ? errc::resource_exhausted
            : errc::malformed_data,
          c,
          journal_field::padding));
    // record_layout() placed it.
    return layout->at(of.position).value();
}

} // namespace

std::optional<journal_record_claim> claim_of(
  const bytes::fragmented_buffer& record,
  storage::storage_alignment alignment) noexcept {
    std::array<char, journal_record_overhead.value()> raw{};
    if (record.copy_prefix_to(raw) != raw.size()) return std::nullopt;
    auto in = reader(
      std::span<const char>{raw}.subspan(codec::envelope_prefix_bytes),
      journal_context(),
      journal_field::common);
    const auto claimed = common_head(in);
    const std::uint64_t data = raw.size() + claimed.payload;
    if (
      claimed.flags > 1 || claimed.padding >= alignment.bytes().value()
      || data + claimed.padding != record.size().value()
      || (claimed.flags == 0 && claimed.padding != 0))
        return std::nullopt;
    return journal_record_claim{
      claimed.kind, byte_count{data}, claimed.flags == 1};
}

namespace {
std::optional<snapshot_reference> read_snapshot(wire_reader& in) noexcept {
    constexpr std::size_t width = 72;
    const auto before = in.size();
    snapshot_reference of{
      .last_index = log_index{in.number<std::uint64_t>()},
      .last_term = log_term{in.number<std::uint64_t>()},
      .file_count = in.number<std::uint32_t>(),
      .root_bytes = byte_count{in.number<std::uint32_t>()},
      .root_position = in.number<std::uint64_t>(),
      .root_digest = in.digest<codec::immutable_object_digest>(),
      .state_bytes = byte_count{in.number<std::uint64_t>()}};
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-REFERENCE-SIZE"},
      in.size() - before == width,
      "a snapshot reference has another size");
    if (
      of
      == snapshot_reference{
        .last_index = {},
        .last_term = {},
        .file_count = 0,
        .root_bytes = {},
        .root_position = 0,
        .root_digest = codec::immutable_object_digest{codec::content_digest{}},
        .state_bytes = {}})
        return std::nullopt;
    return of;
}
std::optional<voter_key> read_vote(wire_reader& in) noexcept {
    const auto broker = in.maybe<model::broker_id>();
    const auto replica = in.maybe<replica_incarnation_id>();
    in.require(broker.has_value() == replica.has_value(), voter_bytes);
    if (!broker || !replica) return std::nullopt;
    return voter_key{*broker, *replica};
}

hard_state read_state(wire_reader& in) noexcept {
    hard_state state{};
    state.term = log_term{in.number<std::uint64_t>()};
    state.vote = read_vote(in);
    state.commit = log_index{in.number<std::uint64_t>()};
    state.replica = in.id<replica_incarnation_id>();
    return state;
}

struct owner_fields final {
    model::cluster_id cluster;
    model::broker_id broker;
    storage::device_store_id device;
};
owner_fields read_owner(wire_reader& in) noexcept {
    owner_fields of;
    of.cluster = in.id<model::cluster_id>();
    of.broker = in.id<model::broker_id>();
    of.device = in.id<storage::device_store_id>();
    return of;
}
bool same_store(
  const owner_fields& of, const storage::local_store_context& owner) noexcept {
    return of.cluster == owner.cluster() && of.broker == owner.broker()
           && of.device == owner.device();
}
// The group a record is of. A catalog is its own shard's.
group_id read_group_of(wire_reader& in, std::uint32_t shard) noexcept {
    const auto group = detail::read_group(in);
    in.require(
      group.kind != group_kind::shard_catalog || group.number == shard, 4);
    return group;
}

struct fixed_payload final {
    journal_fixed_record record;
    // Of the members it owns.
    byte_count metadata;
};
// The payload of a record of any kind but entries, whole in `bytes`.
codec::result<fixed_payload> read_payload(
  const detail::common_fields& common,
  std::span<const char> bytes,
  const journal_expectation& expected,
  codec::decode_budget memory,
  const codec::limits& policy,
  codec::field_context c) {
    auto in = reader(bytes, c, journal_field::payload);
    std::optional<journal_fixed_record> record;
    byte_count metadata;
    bool here = true;
    const auto finish = [&]() -> codec::result<fixed_payload> {
        if (record)
            in.require(holds(*record, expected.alignment), bytes.size());
        if (auto sound = in.outcome(); !sound)
            return codec::failure(sound.error());
        if (!here)
            return codec::failure(
              journal_error(errc::wrong_context, c, journal_field::payload));
        return fixed_payload{std::move(*record), metadata};
    };

    if (common.kind == kind::file_header) {
        here = same_store(read_owner(in), expected.owner);
        journal_file_header header{};
        header.sequence = in.number<std::uint64_t>();
        const auto alignment = storage::storage_alignment::make(
          byte_count{in.number<std::uint32_t>()});
        in.require(alignment.has_value(), 4);
        here = here && alignment.has_value()
               && *alignment == expected.alignment;
        in.zeros(4);
        header.capacity = byte_count{in.number<std::uint64_t>()};
        const auto file = in.maybe<journal_incarnation_id>();
        const runtime::file_position end{in.number<std::uint64_t>()};
        header.start_number = in.number<std::uint64_t>();
        const auto digest = in.digest<codec::immutable_object_digest>();
        if (file)
            header.predecessor = journal_predecessor{*file, end, digest};
        else
            in.require(
              end.value() == 0
                && digest
                     == codec::immutable_object_digest{codec::content_digest{}},
              codec::digest_slot_bytes);
        record.emplace(header);
        return finish();
    }
    if (common.kind == kind::sealed) {
        const auto sequence = in.number<std::uint64_t>();
        record.emplace(
          journal_seal{sequence, in.digest<codec::immutable_object_digest>()});
        return finish();
    }
    if (common.kind == kind::footer) {
        record.emplace(journal_footer{in.number<std::uint64_t>()});
        return finish();
    }

    const auto group = read_group_of(in, common.shard);
    here = !expected.group || *expected.group == group;
    // Admits the members the head states, and reads them where they lie: after
    // every fixed field.
    const auto configuration = [&](detail::configuration_head head)
      -> codec::result<std::optional<group_configuration>> {
        in.require(
          bytes.size() - in.size() == head.members() * voter_bytes,
          detail::configuration_head_bytes);
        if (auto sound = in.outcome(); !sound)
            return codec::failure(sound.error());
        std::vector<voter_key> members;
        const auto left = storage::detail::reserve_entries(
          members,
          static_cast<std::uint32_t>(head.members()),
          memory,
          policy,
          c);
        if (!left) return codec::failure(left.error());
        metadata = memory.charge(
          byte_count{head.members() * sizeof(voter_key)});
        return detail::read_members(in, head, std::move(members));
    };
    if (common.kind == kind::hard_state) {
        record.emplace(hard_state_record{group, read_state(in)});
    } else if (common.kind == kind::compact) {
        const log_index index{in.number<std::uint64_t>()};
        const log_term term{in.number<std::uint64_t>()};
        record.emplace(group_compaction{group, index, term, common.chain});
    } else if (common.kind == kind::clean) {
        // The one reason a group leaves: it was removed.
        static_cast<void>(in.code(1));
        in.zeros(6);
        record.emplace(group_clean{group});
    } else if (common.kind == kind::snapshot_marker) {
        const auto snapshot = read_snapshot(in);
        in.require(snapshot.has_value(), 8);
        const auto marker = static_cast<snapshot_marker_kind>(in.code(2));
        in.zeros(6);
        const auto head = detail::read_configuration_head(in);
        auto members = configuration(head);
        if (!members) return codec::failure(members.error());
        if (snapshot && *members)
            record.emplace(
              snapshot_marker{
                group, marker, *snapshot, common.chain, std::move(**members)});
    } else {
        group_summary summary{
          .group = group,
          .state = {},
          .first_index = {},
          .last_index = {},
          .last_term = {},
          .last_chain = common.chain,
          .prior_term = {},
          .prior_chain = empty_chain,
          .snapshot = std::nullopt,
          .configuration = std::nullopt};
        summary.state = read_state(in);
        summary.first_index = log_index{in.number<std::uint64_t>()};
        summary.last_index = log_index{in.number<std::uint64_t>()};
        summary.last_term = log_term{in.number<std::uint64_t>()};
        summary.prior_term = log_term{in.number<std::uint64_t>()};
        summary.prior_chain = in.digest<entry_chain>();
        summary.snapshot = read_snapshot(in);
        const auto head = detail::read_configuration_head(in);
        if (head.members() != 0) {
            auto members = configuration(head);
            if (!members) return codec::failure(members.error());
            summary.configuration = std::move(*members);
        } else {
            in.require(
              !head.auto_leave && in.size() == bytes.size(),
              detail::configuration_head_bytes);
        }
        record.emplace(std::move(summary));
    }
    return finish();
}

// Of the entry's data that `input` stands before, and is left before.
codec::result<void> check_configuration(
  const bytes::fragmented_buffer_parser& input,
  std::size_t bytes,
  codec::field_context c) {
    std::array<char, detail::configuration_entry_bytes_max> raw;
    const auto data = std::span<char>{raw}.first(bytes);
    const auto read = input.peek_to(data);
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-ENTRY-READ"},
      read.has_value(),
      "a counted configuration could not be read");
    return detail::check_configuration_entry(data, c);
}

struct record_reader final {
    journal_expectation expected;
    std::uint64_t start;
    codec::decode_budget original;

    seastar::future<codec::result<decoded_journal_record>> operator()(
      bytes::fragmented_buffer_parser& input,
      codec::field_context c,
      codec::input_boundary,
      codec::decode_budget memory,
      codec::cooperative_work& work) const {
        const auto anchor = journal_error(errc::success, c);
        // One value has one encoding: nothing stands between the envelope's own
        // head and the record.
        if (c.origin - start != codec::envelope_prefix_bytes)
            co_return codec::failure(
              journal_error(errc::unsupported_format, c));
        std::array<char, common_bytes> head{};
        if (
          auto read = co_await storage::detail::read_fixed(
            input, head, work, c);
          !read)
            co_return codec::failure(read.error());
        if (
          auto ready = co_await work.admit(
            byte_count{1_KiB}, item_count{64}, anchor);
          !ready)
            co_return codec::failure(ready.error());
        if (auto ready = work.poll(anchor); !ready)
            co_return codec::failure(ready.error());
        const auto common = read_common(head, expected.alignment, c);
        if (!common) co_return codec::failure(common.error());
        const auto extent = read_extent(
          *common, input.total_bytes(), expected.alignment, work.policy(), c);
        if (!extent) co_return codec::failure(extent.error());
        // No file of a request's kind has a shard.
        if (
          common->shard != expected.owner.shard()
          || common->position != expected.position
          || (expected.file && common->file != expected.file))
            co_return codec::failure(journal_error(errc::wrong_context, c));

        auto payload_context = c;
        payload_context.origin += common_bytes;
        auto decoded
          = common->kind == kind::entries
              ? co_await entries(input, *common, payload_context, memory, work)
              : co_await fixed(input, *common, payload_context, memory, work);
        if (!decoded) co_return codec::failure(decoded.error());
        auto padding_context = c;
        padding_context.field = static_cast<std::uint16_t>(
          journal_field::padding);
        if (
          auto zeros = co_await storage::detail::read_padding(
            input, byte_count{common->padding}, work, padding_context);
          !zeros)
            co_return codec::failure(zeros.error());
        co_return decoded_journal_record{
          *common->file,
          {common->ends_write, common->certified_end},
          *extent,
          std::move(decoded->value),
          decoded->remaining};
    }

    struct payload final {
        journal_record value;
        codec::decode_budget remaining;
    };
    // The caller's budget less what outlives the envelope decoder, which was
    // admitted against less than that.
    [[nodiscard]] codec::decode_budget retained(
      byte_count metadata,
      const codec::limits& policy,
      codec::field_context c) const {
        const auto left = codec::detail::consume_decode_budget(
          policy, original, {}, metadata, c, c.origin);
        KWAQUE_INVARIANT(
          invariant_id{"KQ-JOURNAL-RETAINED"},
          left.has_value(),
          "a record exceeds its admitted metadata");
        return *left;
    }
    seastar::future<codec::result<payload>> fixed(
      bytes::fragmented_buffer_parser& input,
      const detail::common_fields& common,
      codec::field_context c,
      codec::decode_budget memory,
      codec::cooperative_work& work) const {
        const auto anchor = journal_error(
          errc::success, c, journal_field::payload);
        const auto least = detail::fixed_payload_bytes(common.kind);
        const bool members = common.kind == kind::group_summary
                             || common.kind == kind::snapshot_marker;
        if (
          common.payload < least
          || common.payload
               > least
                   + (members ? detail::configuration_members_max * voter_bytes : 0))
            co_return codec::failure(
              journal_error(errc::malformed_data, c, journal_field::payload));
        std::array<char, detail::payload_bytes_max> raw{};
        const auto bytes = std::span<char>{raw}.first(common.payload);
        if (
          auto read = co_await storage::detail::read_fixed(
            input, bytes, work, c);
          !read)
            co_return codec::failure(read.error());
        if (
          auto ready = co_await detail::admit_fields(
            work, bytes.size(), anchor);
          !ready)
            co_return codec::failure(ready.error());
        auto read = read_payload(
          common, bytes, expected, memory, work.policy(), c);
        if (!read) co_return codec::failure(read.error());
        const auto remaining = retained(read->metadata, work.policy(), c);
        co_return payload{
          std::visit(
            [](auto of) { return journal_record{std::move(of)}; },
            std::move(read->record)),
          remaining};
    }
    seastar::future<codec::result<payload>> entries(
      bytes::fragmented_buffer_parser& input,
      const detail::common_fields& common,
      codec::field_context c,
      codec::decode_budget memory,
      codec::cooperative_work& work) const {
        const auto anchor = journal_error(
          errc::success, c, journal_field::entry_head);
        std::array<char, entries_head_bytes> raw{};
        if (common.payload < raw.size())
            co_return codec::failure(
              journal_error(errc::malformed_data, c, journal_field::payload));
        if (
          auto read = co_await storage::detail::read_fixed(input, raw, work, c);
          !read)
            co_return codec::failure(read.error());
        auto in = reader(raw, c, journal_field::payload);
        const auto group = read_group_of(in, common.shard);
        const log_index first{in.number<std::uint64_t>()};
        in.require(first.value() != 0, 8);
        const auto count = in.number<std::uint32_t>();
        in.require(
          count != 0 && count <= journal_record_entries_max
            && count * entry_head_bytes <= common.payload - raw.size(),
          4);
        in.require(
          count == 0
            || count - 1
                 <= std::numeric_limits<std::uint64_t>::max() - first.value(),
          4);
        in.zeros(4);
        if (auto sound = in.outcome(); !sound)
            co_return codec::failure(sound.error());
        if (expected.group && *expected.group != group)
            co_return codec::failure(
              journal_error(errc::wrong_context, c, journal_field::payload));

        const byte_count length{common.payload - raw.size()};
        const auto shared = codec::detail::admit_envelope_child(
          input, length, length, memory, work.policy(), c);
        if (!shared) co_return codec::failure(shared.error());
        std::vector<journal_entry_place> places;
        if (
          auto room = storage::detail::reserve_entries(
            places, count, *shared, work.policy(), c);
          !room)
            co_return codec::failure(room.error());
        auto encoded = input.peek_buffer(length);
        if (!encoded)
            co_return codec::failure(
              codec::detail::allocation_cost_error(
                encoded.error(), c, c.origin));

        log_term before;
        std::uint64_t offset = 0;
        for (std::uint32_t i = 0; i != count; ++i) {
            if (
              auto ready = co_await work.admit(
                byte_count{64}, item_count{4}, anchor);
              !ready)
                co_return codec::failure(ready.error());
            if (auto ready = work.poll(anchor); !ready)
                co_return codec::failure(ready.error());
            auto here = c;
            here.origin += raw.size() + offset;
            const auto refused = [&here] {
                return codec::failure(journal_error(
                  errc::malformed_data, here, journal_field::entry_head));
            };
            if (length.value() - offset < entry_head_bytes) co_return refused();
            std::array<char, entry_head_bytes> fields{};
            const auto read = input.read_to(fields);
            KWAQUE_INVARIANT(
              invariant_id{"KQ-JOURNAL-ENTRY-READ"},
              read.has_value(),
              "a counted entry head could not be read");
            auto entry = reader(fields, here, journal_field::entry_head);
            const log_term term{entry.number<std::uint64_t>()};
            const auto of = static_cast<entry_kind>(entry.code(3));
            entry.zeros(2);
            const journal_entry_head head{
              term, of, entry.number<std::uint32_t>()};
            entry.require(term >= before && holds(head), entry_head_bytes);
            if (auto sound = entry.outcome(); !sound)
                co_return codec::failure(sound.error());
            offset += entry_head_bytes;
            const auto whole = padded(head.bytes);
            if (length.value() - offset < whole) co_return refused();
            std::array<char, 8> pad{};
            const auto zeros = std::span<char>{pad}.first(whole - head.bytes);
            if (head.kind == entry_kind::configuration) {
                if (
                  auto ready = co_await detail::admit_fields(
                    work, head.bytes, anchor);
                  !ready)
                    co_return codec::failure(ready.error());
                auto data = here;
                data.origin += entry_head_bytes;
                if (
                  auto sound = check_configuration(input, head.bytes, data);
                  !sound)
                    co_return codec::failure(sound.error());
            }
            const auto passed = input.skip(byte_count{head.bytes});
            const auto end = input.read_to(zeros);
            KWAQUE_INVARIANT(
              invariant_id{"KQ-JOURNAL-ENTRY-READ"},
              passed.has_value() && end.has_value(),
              "a counted entry could not be passed");
            here.origin += entry_head_bytes + head.bytes;
            auto after = reader(zeros, here, journal_field::entry_data);
            after.zeros(zeros.size());
            if (auto sound = after.outcome(); !sound)
                co_return codec::failure(sound.error());
            places.push_back({head, static_cast<std::uint32_t>(offset)});
            offset += whole;
            before = term;
        }
        if (offset != length.value())
            co_return codec::failure(
              journal_error(errc::malformed_data, c, journal_field::payload));

        const auto cost = encoded->allocation_cost(original.charge);
        KWAQUE_INVARIANT(
          invariant_id{"KQ-JOURNAL-RETAINED"},
          cost.has_value(),
          "admitted entries have no allocation cost");
        const auto table = original.charge(
          byte_count{count * sizeof(journal_entry_place)});
        const auto remaining = retained(
          byte_count{cost->descriptors.value() + table.value()},
          work.policy(),
          c);
        co_return payload{
          detail::journal_entries_access::make(
            group, first, common.chain, std::move(places), std::move(*encoded)),
          remaining};
    }
};

struct request_reader final {
    storage::local_store_context owner;
    std::uint64_t start;
    codec::decode_budget original;

    seastar::future<codec::result<decoded_operator_request>> operator()(
      bytes::fragmented_buffer_parser& input,
      codec::field_context c,
      codec::input_boundary,
      codec::decode_budget,
      codec::cooperative_work& work) const {
        const auto anchor = journal_error(errc::success, c);
        // One value has one encoding: nothing stands between the envelope's own
        // head and the record.
        if (c.origin - start != codec::envelope_prefix_bytes)
            co_return codec::failure(
              journal_error(errc::unsupported_format, c));
        std::array<char, common_bytes> head{};
        if (
          auto read = co_await storage::detail::read_fixed(
            input, head, work, c);
          !read)
            co_return codec::failure(read.error());
        const auto alignment = storage::storage_alignment::make(
          byte_count{storage::minimum_storage_alignment_bytes});
        const auto common = read_common(head, alignment.value(), c);
        if (!common) co_return codec::failure(common.error());
        if (common->kind != kind::operator_request)
            co_return codec::failure(journal_error(errc::wrong_context, c));

        auto payload_context = c;
        payload_context.origin += common_bytes;
        std::array<
          char,
          detail::request_fixed_bytes + detail::request_reason_bytes_max>
          raw{};
        if (
          common->padding != 0
          || common->payload != input.bytes_remaining().value()
          || common->payload
               < detail::request_fixed_bytes + sizeof(std::uint16_t)
          || common->payload > raw.size())
            co_return codec::failure(journal_error(
              errc::malformed_data, payload_context, journal_field::payload));
        const auto bytes = std::span<char>{raw}.first(common->payload);
        if (
          auto read = co_await storage::detail::read_fixed(
            input, bytes, work, payload_context);
          !read)
            co_return codec::failure(read.error());
        if (
          auto ready = co_await work.admit(
            byte_count{1_KiB}, item_count{64}, anchor);
          !ready)
            co_return codec::failure(ready.error());
        if (auto ready = work.poll(anchor); !ready)
            co_return codec::failure(ready.error());
        auto in = reader(bytes, payload_context, journal_field::payload);
        const auto store = read_owner(in);
        const auto request = in.id<operator_request_id>();
        const auto action = static_cast<operator_action>(in.code(3));
        in.zeros(6);
        operator_request value{
          .request = request,
          .action = action,
          .target = model::segment_id{},
          .created_at = {},
          .reason = {}};
        if (action == operator_action::quarantine_device)
            value.target = in.id<storage::device_store_id>();
        else
            value.target = in.id<model::segment_id>();
        value.created_at = runtime::wall_time{in.number<std::int64_t>()};
        const auto length = in.number<std::uint16_t>();
        in.require(
          common->payload
            == detail::request_fixed_bytes + padded(sizeof(length) + length),
          sizeof(length));
        if (auto sound = in.outcome(); !sound)
            co_return codec::failure(sound.error());
        const auto metadata = original.charge(
          byte_count{std::uint64_t{length} + 1});
        const auto remaining = codec::detail::consume_decode_budget(
          work.policy(), original, {}, metadata, c, c.origin);
        if (!remaining) co_return codec::failure(remaining.error());
        value.reason = std::string{in.text(length)};
        in.zeros(common->payload - in.size());
        in.require(holds(value), length);
        if (auto sound = in.outcome(); !sound)
            co_return codec::failure(sound.error());
        if (!same_store(store, owner))
            co_return codec::failure(
              journal_error(errc::wrong_context, c, journal_field::payload));
        co_return decoded_operator_request{std::move(value), *remaining};
    }
};
} // namespace

seastar::future<codec::result<decoded_journal_record>> decode_journal_record(
  bytes::fragmented_buffer_parser& input,
  journal_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    context = journal_context(context);
    const auto fail = [](codec::error error) {
        return seastar::make_ready_future<
          codec::result<decoded_journal_record>>(codec::failure(error));
    };
    const auto start = codec::detail::integer_read_start(
      input, context, boundary);
    if (!start) return fail(start.error());
    if (
      expected.owner.store_wide() || (expected.file && expected.file->is_nil())
      || (!expected.file && expected.position.value() != 0))
        return fail(journal_error(errc::invalid_argument, context));
    return codec::decode_envelope<decoded_journal_record>(
      input,
      detail::journal_family,
      detail::record_limits,
      memory,
      work,
      record_reader{std::move(expected), *start, memory},
      context,
      boundary);
}

seastar::future<codec::result<decoded_operator_request>>
decode_operator_request(
  bytes::fragmented_buffer_parser& input,
  storage::local_store_context owner,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    context = journal_context(context);
    const auto fail = [](codec::error error) {
        return seastar::make_ready_future<
          codec::result<decoded_operator_request>>(codec::failure(error));
    };
    const auto start = codec::detail::integer_read_start(
      input, context, boundary);
    if (!start) return fail(start.error());
    if (!owner.store_wide())
        return fail(journal_error(errc::invalid_argument, context));
    return codec::decode_envelope<decoded_operator_request>(
      input,
      detail::journal_family,
      detail::record_limits,
      memory,
      work,
      request_reader{owner, *start, memory},
      context,
      boundary);
}

} // namespace kwaque::raft
